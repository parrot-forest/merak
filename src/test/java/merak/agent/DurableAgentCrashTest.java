package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.io.*;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

/** 子JVM在供应商提交后、本地完成前被强杀；供应商独立数据库保留按键效果与epoch围栏。 */
@Timeout(45)
public class DurableAgentCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            MerakConfigurator.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .maxInFlightAsyncOperations(1)
                    .build();
    private static final TaskReference TOOL = new TaskReference("provider.write", "1");
    private static final ModelResponse.Usage USAGE = new ModelResponse.Usage(2, 3, 1);

    private record Fixture(
            AgentDefinition definition, GraphRegistry graphs, MerakJob job, Provider provider) {}

    private static JdbcDataSource source(String url) {
        var data = new JdbcDataSource();
        data.setURL(url);
        return data;
    }

    // 每个引擎生命周期另持一条连接，避免每笔事务关闭文件库时触发H2压缩。
    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static Fixture fixture(
            Path directory, String kind, AgentOperationResolution.Status resolution, boolean child)
            throws SQLException {
        var provider =
                new Provider(
                        url(directory, "provider"),
                        directory,
                        resolution,
                        child && !kind.equals("approval"));
        var tools = new ToolRegistry();
        if (!kind.equals("model"))
            tools.register(
                    new ToolDescriptor(
                            TOOL,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.WRITE,
                            TaskDescriptor.Recovery.RECONCILE,
                            Duration.ofSeconds(40),
                            "write",
                            1,
                            2,
                            Set.of("write"),
                            kind.equals("approval")),
                    new ReconcilingToolClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("provider.query", "1");
                        }

                        @Override
                        public CompletionStage<Values> invoke(
                                ToolCall call, AgentCallContext context) throws Exception {
                            provider.invoke(context);
                            return CompletableFuture.completedStage(Values.of("answer", 42));
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<Values>> reconcile(
                                ToolCall call, AgentCallContext context) throws Exception {
                            return CompletableFuture.completedStage(
                                    provider.query(context, Values.of("answer", 42)));
                        }
                    });
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("model.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        if (kind.equals("model")) provider.invoke(context);
                        else provider.count("model");
                        AgentAction action =
                                !kind.equals("model") && request.usage().modelCalls() == 1
                                        ? new AgentAction.CallTools(
                                                List.of(
                                                        new ToolCall(
                                                                "one",
                                                                TOOL,
                                                                Values.of("value", 42))))
                                        : new AgentAction.Finish(Values.of("answer", 42));
                        return CompletableFuture.completedStage(new ModelResponse(action, USAGE));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        if (!kind.equals("model"))
                            throw new AssertionError(
                                    "Completed model must not be invoked or queried again");
                        return CompletableFuture.completedStage(
                                provider.query(
                                        context,
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("answer", 42)),
                                                USAGE)));
                    }
                };
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxTurns(5)
                        .maxTokens(1000)
                        .maxEstimatedCostMicros(1000)
                        .modelTokenReservation(20)
                        .modelCostReservationMicros(5)
                        .deadline(Duration.ofSeconds(90))
                        .modelTimeout(Duration.ofSeconds(40))
                        .build();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        model,
                        Values.empty(),
                        "rules",
                        tools,
                        tools.descriptors().stream()
                                .map(ToolDescriptor::reference)
                                .collect(java.util.stream.Collectors.toSet()),
                        Set.of("write"),
                        ConfigurationSchema.anyObject(),
                        limits);
        var graphs = new GraphRegistry();
        var published =
                graphs.publish("agent", "1", "handlers.1", AgentJobs.graph(definition), null);
        return new Fixture(
                definition,
                graphs,
                AgentJobs.job("crash", published, AgentInput.goal("answer")),
                provider);
    }

    private static MerakEngine engine(RunStore store, Fixture fixture) {
        return MerakEngine.createAndStart(
                CONFIG, new ExtensionRegistry(), DurabilityOptions.using(store, fixture.graphs()));
    }

    private static final class Provider {
        final String url;
        final Path directory;
        final AgentOperationResolution.Status resolution;
        final boolean child;

        Provider(
                String url,
                Path directory,
                AgentOperationResolution.Status resolution,
                boolean child)
                throws SQLException {
            this.url = url;
            this.directory = directory;
            this.resolution = resolution;
            this.child = child;
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE IF NOT EXISTS operations (op_key VARCHAR(512) PRIMARY KEY, epoch BIGINT NOT NULL, applied BOOLEAN NOT NULL)");
                statement.execute(
                        "CREATE TABLE IF NOT EXISTS counters (name VARCHAR(32) PRIMARY KEY, amount INT NOT NULL)");
                for (String name : List.of("invokes", "queries", "effects", "model")) {
                    try (var insert =
                            connection.prepareStatement(
                                    "INSERT INTO counters SELECT ?, 0 WHERE NOT EXISTS (SELECT 1 FROM counters WHERE name=?)")) {
                        insert.setString(1, name);
                        insert.setString(2, name);
                        insert.executeUpdate();
                    }
                }
            }
        }

        void count(String name) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                increment(connection, name);
            }
        }

        static void increment(Connection connection, String name) throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "UPDATE counters SET amount=amount+1 WHERE name=?")) {
                statement.setString(1, name);
                assertEquals(1, statement.executeUpdate());
            }
        }

        int countOf(String name) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT amount FROM counters WHERE name=?")) {
                statement.setString(1, name);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    return rows.getInt(1);
                }
            }
        }

        void invoke(AgentCallContext context) throws Exception {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                increment(connection, "invokes");
                boolean applied = false, exists;
                try (var statement =
                        connection.prepareStatement(
                                "SELECT epoch, applied FROM operations WHERE op_key=? FOR UPDATE")) {
                    statement.setString(1, context.operationKey());
                    try (var rows = statement.executeQuery()) {
                        exists = rows.next();
                        if (exists) {
                            if (rows.getLong(1) > context.attempt().ownerEpoch())
                                throw new IllegalStateException("Stale provider owner");
                            applied = rows.getBoolean(2);
                        }
                    }
                }
                boolean apply = !child || resolution != AgentOperationResolution.Status.NOT_STARTED;
                try (var statement =
                        connection.prepareStatement(
                                exists
                                        ? "UPDATE operations SET epoch=?, applied=? WHERE op_key=?"
                                        : "INSERT INTO operations(epoch, applied, op_key) VALUES (?, ?, ?)")) {
                    statement.setLong(1, context.attempt().ownerEpoch());
                    statement.setBoolean(2, applied || apply);
                    statement.setString(3, context.operationKey());
                    statement.executeUpdate();
                }
                if (apply && !applied) increment(connection, "effects");
                connection.commit();
            }
            if (child) {
                Files.writeString(
                        directory.resolve("boundary.tmp"),
                        context.attempt().node().runId().toString());
                Files.move(
                        directory.resolve("boundary.tmp"),
                        directory.resolve("boundary"),
                        StandardCopyOption.ATOMIC_MOVE);
                new CountDownLatch(1).await();
            }
        }

        <T> AgentOperationResolution<T> query(AgentCallContext context, T result)
                throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                increment(connection, "queries");
                boolean applied;
                try (var statement =
                        connection.prepareStatement(
                                "SELECT epoch, applied FROM operations WHERE op_key=? FOR UPDATE")) {
                    statement.setString(1, context.operationKey());
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next(), "Recovery must use the persisted operation key");
                        assertTrue(context.attempt().ownerEpoch() > rows.getLong(1));
                        applied = rows.getBoolean(2);
                    }
                }
                try (var statement =
                        connection.prepareStatement(
                                "UPDATE operations SET epoch=? WHERE op_key=?")) {
                    statement.setLong(1, context.attempt().ownerEpoch());
                    statement.setString(2, context.operationKey());
                    statement.executeUpdate();
                }
                connection.commit();
                if (resolution == AgentOperationResolution.Status.UNKNOWN)
                    return AgentOperationResolution.unknown();
                return applied
                        ? AgentOperationResolution.completed(result)
                        : AgentOperationResolution.notStarted();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "model,COMPLETED",
        "model,NOT_STARTED",
        "model,UNKNOWN",
        "tool,COMPLETED",
        "tool,NOT_STARTED",
        "tool,UNKNOWN"
    })
    void killedSdkResumesFromExternalFactsWithOneEffectAndOneReservation(
            String kind, AgentOperationResolution.Status resolution) throws Exception {
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                kind,
                                resolution.name())
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            var boundary = directory.resolve("boundary");
            while (!Files.exists(boundary) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(boundary),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var id = UUID.fromString(Files.readString(boundary).strip());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            var fixture = fixture(directory, kind, resolution, false);
            var provider = fixture.provider();
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var store = new JdbcRunStore(source(url(directory, "run")));
                    var engine = engine(store, fixture)) {
                validateBeforeClaim(engine, store.load(id).orElseThrow(), fixture);
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                boolean unknown = resolution == AgentOperationResolution.Status.UNKNOWN;
                assertEquals(
                        unknown ? MerakJobResult.Status.FAILED : MerakJobResult.Status.SUCCEEDED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                if (unknown) assertEquals("UNKNOWN_EFFECT", result.cause().getMessage());
                else
                    assertEquals(
                            42,
                            AgentResult.from(result.result())
                                    .output()
                                    .require("answer", Integer.class));
                assertEquals(1, provider.countOf("queries"));
                assertEquals(
                        resolution == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1,
                        provider.countOf("invokes"));
                assertEquals(1, provider.countOf("effects"));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            while (!AgentEvent.latestUsage(handle)
                                    .map(AgentUsage::sealed)
                                    .orElse(false)) Thread.sleep(1);
                        });
                var saved =
                        engine.terminalTaskState(id, 2)
                                .read(AgentSessionAccess.KEY)
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .data();
                var state =
                        AgentSessionState.restore(
                                saved.require("contract", String.class),
                                fixture.definition().limits(),
                                fixture.definition().tools().descriptors(),
                                saved);
                var usage = state.usage();
                assertTrue(usage.sealed());
                assertEquals(unknown ? 1 : 0, usage.uncertainRequests());
                assertEquals(kind.equals("tool") && !unknown ? 2 : 1, usage.modelCalls());
                assertEquals(kind.equals("tool") ? 1 : 0, usage.toolCalls());
                if (kind.equals("tool")) assertEquals(unknown ? 1 : 2, provider.countOf("model"));
                assertEquals(
                        unknown
                                ? kind.equals("model") ? BigInteger.ZERO : BigInteger.valueOf(5)
                                : kind.equals("model") ? BigInteger.valueOf(5) : BigInteger.TEN,
                        usage.spentTokens());
                assertEquals(
                        unknown && kind.equals("model") ? BigInteger.valueOf(20) : BigInteger.ZERO,
                        usage.reservedTokens());
                assertEquals(
                        unknown
                                ? kind.equals("model")
                                        ? BigInteger.valueOf(5)
                                        : BigInteger.valueOf(2)
                                : BigInteger.ZERO,
                        usage.reservedEstimatedCostMicros());
                assertEquals(
                        unknown ? RunState.FAILED : RunState.SUCCEEDED,
                        store.load(id).orElseThrow().state());
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    private static void validateBeforeClaim(MerakEngine engine, StoredRun stored, Fixture fixture)
            throws Exception {
        var runtimeField = MerakEngine.class.getDeclaredField("runtime");
        runtimeField.setAccessible(true);
        var runtime = runtimeField.get(engine);
        var method =
                runtime.getClass()
                        .getDeclaredMethod(
                                "durableSubmission",
                                UUID.class,
                                MerakJob.class,
                                long.class,
                                java.time.Instant.class,
                                Optional.class,
                                StoredRun.class,
                                Values.class);
        method.setAccessible(true);
        var expected =
                new StoredRun(
                        stored.runId(),
                        stored.revision() + 1,
                        stored.ownerEpoch() + 1,
                        stored.graph(),
                        stored.codec(),
                        stored.createdAt(),
                        stored.deadline(),
                        stored.state(),
                        stored.suspended(),
                        stored.checkpoint());
        Object prepared = null;
        try {
            prepared =
                    method.invoke(
                            runtime,
                            stored.runId(),
                            fixture.job(),
                            System.nanoTime(),
                            stored.createdAt(),
                            stored.deadline(),
                            expected,
                            AgentDocuments.object(stored.checkpoint().get("owner").orElseThrow()));
        } catch (InvocationTargetException failure) {
            throw new AssertionError("Internal checkpoint validation", failure.getCause());
        } finally {
            if (prepared != null) {
                var resources = prepared.getClass().getDeclaredMethod("resources");
                resources.setAccessible(true);
                ((AutoCloseable) resources.invoke(prepared)).close();
            }
        }
    }

    private static WaitSnapshot waiting(JobHandle handle) throws Exception {
        var completion = handle.completion().toCompletableFuture();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < until) {
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst();
            if (wait.isPresent()) return wait.get();
            if (completion.isDone())
                throw new IllegalStateException("Agent stopped before approval");
            Thread.sleep(2);
        }
        throw new TimeoutException("Agent approval not committed");
    }

    private static Values approved(WaitSnapshot wait) {
        return Values.copyOf(
                Map.of(
                        "approved",
                        true,
                        "contentHash",
                        wait.request().metadata().require("contentHash", String.class)));
    }

    @ParameterizedTest
    @CsvSource({"waiting,before", "waiting,after", "event,before", "event,after"})
    void approvalStateAndConsumptionSurviveProcessKillWithoutRepeatingModelOrTool(
            String phase, String boundary) throws Exception {
        var eventId = UUID.randomUUID();
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                "approval",
                                "COMPLETED",
                                phase,
                                boundary,
                                eventId.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            var marker = directory.resolve("boundary");
            while (!Files.exists(marker) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var id = UUID.fromString(Files.readString(marker).strip());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            var fixture =
                    fixture(
                            directory,
                            "approval",
                            AgentOperationResolution.Status.COMPLETED,
                            false);
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var store = new JdbcRunStore(source(url(directory, "run")));
                    var engine = engine(store, fixture)) {
                boolean consumed = phase.equals("event") && boundary.equals("after");
                assertEquals(consumed, store.hasReceived(id, eventId));
                assertEquals(0, fixture.provider().countOf("invokes"));
                assertEquals(1, fixture.provider().countOf("model"));
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                if (!consumed) {
                    var wait = waiting(handle);
                    assertEquals(0, fixture.provider().countOf("invokes"));
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            handle.signal(wait.event(eventId, approved(wait)))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .status());
                }
                var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
                assertTrue(store.hasReceived(id, eventId));
                assertEquals(2, fixture.provider().countOf("model"));
                assertEquals(1, fixture.provider().countOf("invokes"));
                assertEquals(1, fixture.provider().countOf("effects"));
                assertEquals(0, fixture.provider().countOf("queries"));
                var saved =
                        engine.terminalTaskState(id, 2)
                                .read(AgentSessionAccess.KEY)
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .data();
                var usage =
                        AgentSessionState.restore(
                                        saved.require("contract", String.class),
                                        fixture.definition().limits(),
                                        fixture.definition().tools().descriptors(),
                                        saved)
                                .usage();
                assertTrue(usage.sealed());
                assertEquals(2, usage.modelCalls());
                assertEquals(1, usage.toolCalls());
                assertEquals(0, usage.uncertainRequests());
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    private static RunStore approvalGate(
            JdbcRunStore store, Path directory, String phase, String boundary, UUID eventId) {
        return (RunStore)
                Proxy.newProxyInstance(
                        RunStore.class.getClassLoader(),
                        new Class<?>[] {RunStore.class},
                        (proxy, method, arguments) -> {
                            boolean gate = false;
                            if (method.getName().equals("commit")) {
                                var commit = (StoreCommit) arguments[0];
                                var owner =
                                        AgentDocuments.object(
                                                commit.next()
                                                        .checkpoint()
                                                        .get("owner")
                                                        .orElseThrow());
                                gate =
                                        phase.equals("cancel")
                                                ? commit.next().state().terminal()
                                                : phase.equals("event")
                                                        ? commit.receivedEventIds()
                                                                .contains(eventId)
                                                        : !owner.require("waits", List.class)
                                                                .isEmpty();
                                if (gate && boundary.equals("before"))
                                    boundary(directory, commit.next().runId());
                            }
                            try {
                                var result = method.invoke(store, arguments);
                                if (gate && boundary.equals("after"))
                                    boundary(
                                            directory, ((StoreCommit) arguments[0]).next().runId());
                                return result;
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static void boundary(Path directory, UUID id) throws Exception {
        Files.writeString(directory.resolve("boundary.tmp"), id.toString());
        Files.move(
                directory.resolve("boundary.tmp"),
                directory.resolve("boundary"),
                StandardCopyOption.ATOMIC_MOVE);
        new CountDownLatch(1).await();
    }

    @ParameterizedTest
    @CsvSource({"before", "after"})
    void recoveredApprovalCancellationSealsBudgetInTheTerminalTransaction(String boundary)
            throws Exception {
        var fixture =
                fixture(directory, "approval", AgentOperationResolution.Status.COMPLETED, false);
        UUID id;
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var store = new JdbcRunStore(source(url(directory, "run")));
                var engine = engine(store, fixture)) {
            var handle =
                    engine.submitDurable(fixture.job())
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            waiting(handle);
            id = handle.id();
            engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
        }
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                "approval",
                                "COMPLETED",
                                "cancel",
                                boundary,
                                UUID.randomUUID().toString(),
                                id.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            var marker = directory.resolve("boundary");
            while (!Files.exists(marker) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            assertEquals(id.toString(), Files.readString(marker).strip());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var store = new JdbcRunStore(source(url(directory, "run")));
                    var engine = engine(store, fixture)) {
                var saved = store.load(id).orElseThrow();
                assertEquals(2, saved.ownerEpoch());
                var owner = AgentDocuments.object(saved.checkpoint().get("owner").orElseThrow());
                var states = AgentDocuments.object(owner.get("taskStates").orElseThrow());
                var row = AgentDocuments.object(states.get(AgentSessionAccess.KEY).orElseThrow());
                var data = AgentDocuments.object(row.get("data").orElseThrow());
                var session =
                        AgentSessionState.restore(
                                data.require("contract", String.class),
                                fixture.definition().limits(),
                                fixture.definition().tools().descriptors(),
                                data);
                assertEquals(boundary.equals("after"), saved.state().terminal());
                assertEquals(boundary.equals("after"), session.usage().sealed());
                var outbox = store.pendingEvents(id, 0, 128);
                var journal = AgentDocuments.object(owner.get("journal").orElseThrow());
                assertEquals(
                        ((Number) journal.get("sequence").orElseThrow()).longValue(),
                        outbox.get(outbox.size() - 1).sequence());
                if (boundary.equals("before")) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    waiting(handle);
                    handle.cancel();
                    assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                    var terminal =
                            engine.terminalTaskState(id, 3)
                                    .read(AgentSessionAccess.KEY)
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .data();
                    assertTrue(
                            AgentSessionState.restore(
                                            terminal.require("contract", String.class),
                                            fixture.definition().limits(),
                                            fixture.definition().tools().descriptors(),
                                            terminal)
                                    .usage()
                                    .sealed());
                }
                assertEquals(1, fixture.provider().countOf("model"));
                assertEquals(0, fixture.provider().countOf("invokes"));
                assertEquals(0, fixture.provider().countOf("effects"));
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var fixture =
                fixture(directory, args[1], AgentOperationResolution.Status.valueOf(args[2]), true);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var store = new JdbcRunStore(source(url(directory, "run")));
                var engine =
                        engine(
                                args[1].equals("approval")
                                        ? approvalGate(
                                                store,
                                                directory,
                                                args[3],
                                                args[4],
                                                UUID.fromString(args[5]))
                                        : store,
                                fixture)) {
            var handle =
                    args.length > 6
                            ? engine.resume(UUID.fromString(args[6]))
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS)
                            : engine.submitDurable(fixture.job())
                                    .toCompletableFuture()
                                    .get(10, TimeUnit.SECONDS);
            if (args[1].equals("approval") && args[3].equals("event")) {
                var wait = waiting(handle);
                handle.signal(wait.event(UUID.fromString(args[5]), approved(wait)))
                        .toCompletableFuture()
                        .get(20, TimeUnit.SECONDS);
            }
            if (args[1].equals("approval") && args[3].equals("cancel")) {
                waiting(handle);
                handle.cancel();
            }
            new CountDownLatch(1).await();
        }
    }
}
