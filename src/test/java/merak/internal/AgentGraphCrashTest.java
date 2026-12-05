package merak.internal;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.io.*;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 模型计划、原图事务、after.plan与独立供应商响应分别保存，真实子JVM强杀。 */
@Timeout(45)
public class AgentGraphCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            MerakConfigurator.builder().workerThreads(1).queueCapacity(32).build();
    private static final String SESSION = "merak.agent.session.v1";
    private static final TaskReference LEAF = new TaskReference("agent.crash.leaf", "1");
    private static final ModelResponse.Usage USAGE = new ModelResponse.Usage(2, 3, 0);

    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path directory) {
        var source = new JdbcDataSource();
        source.setURL(url(directory, "run"));
        return source;
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static Optional<Values> session(StoredRun run) {
        return owner(run)
                .get("taskStates")
                .map(CheckpointValues::object)
                .flatMap(states -> states.get(SESSION))
                .map(CheckpointValues::object)
                .map(row -> CheckpointValues.object(CheckpointValues.get(row, "data")));
    }

    private static boolean responseSaved(StoredRun run) {
        return session(run)
                .map(
                        data ->
                                CheckpointValues.list(data, "operations").stream()
                                        .map(CheckpointValues::object)
                                        .anyMatch(
                                                operation ->
                                                        CheckpointValues.text(operation, "phase")
                                                                .equals("SUCCEEDED")))
                .orElse(false);
    }

    private static boolean feedbackSaved(StoredRun run) {
        return session(run)
                .flatMap(data -> data.get("planFeedback"))
                .map(CheckpointValues::object)
                .map(data -> data.size() == 1)
                .orElse(false);
    }

    private static boolean event(StoreCommit commit, String phase) {
        return commit.outbox().stream()
                .flatMap(row -> CheckpointValues.list(row.metadata(), "taskEvent").stream())
                .map(CheckpointValues::object)
                .filter(
                        row ->
                                CheckpointValues.text(row, "namespace").equals("merak.graph")
                                        && CheckpointValues.text(row, "type").equals("EVOLUTION"))
                .anyMatch(
                        row ->
                                CheckpointValues.text(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(row, "metadata")),
                                                "phase")
                                        .equals(phase));
    }

    private static boolean afterPlan(StoreCommit commit) {
        return commit.outbox().stream()
                .map(StoredEvent::metadata)
                .filter(
                        row ->
                                CheckpointValues.text(row, "kind").equals("NODE_STATE")
                                        && CheckpointValues.text(row, "state").equals("SUCCEEDED"))
                .flatMap(row -> CheckpointValues.list(row, "node").stream())
                .map(CheckpointValues::node)
                .anyMatch(node -> node.nodeId().equals("after.plan"));
    }

    private static final class Window {
        final Path directory;
        final String phase, boundary;
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();

        Window(Path directory, String phase, String boundary) {
            this.directory = directory;
            this.phase = phase;
            this.boundary = boundary;
        }

        void pause(StoreCommit commit) throws Exception {
            var process = ProcessHandle.current();
            Files.write(
                    directory.resolve("boundary.tmp"),
                    List.of(
                            commit.next().runId().toString(),
                            Long.toString(commit.next().revision()),
                            Long.toString(process.pid()),
                            process.info().startInstant().orElseThrow().toString()));
            Files.move(
                    directory.resolve("boundary.tmp"),
                    directory.resolve("boundary"),
                    StandardCopyOption.ATOMIC_MOVE);
            new CountDownLatch(1).await();
        }

        RunStore wrap(JdbcRunStore store) {
            return (RunStore)
                    Proxy.newProxyInstance(
                            RunStore.class.getClassLoader(),
                            new Class<?>[] {RunStore.class},
                            (proxy, method, arguments) -> {
                                if (!method.getName().equals("commit"))
                                    try {
                                        return method.invoke(store, arguments);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                var commit = (StoreCommit) arguments[0];
                                boolean selected =
                                        switch (phase) {
                                            case "response" -> responseSaved(commit.next());
                                            case "frozen" -> event(commit, "PROPOSED");
                                            case "applied" -> event(commit, "APPLIED");
                                            case "merged" ->
                                                    event(commit, "COMPLETED")
                                                            && !event(commit, "APPLIED");
                                            case "feedback" -> feedbackSaved(commit.next());
                                            case "after_plan" -> afterPlan(commit);
                                            default ->
                                                    throw new IllegalArgumentException(
                                                            "Unknown Agent crash phase");
                                        };
                                boolean stop = selected && candidate.compareAndSet(null, commit);
                                if (stop && boundary.equals("before")) pause(commit);
                                var result = store.commit(commit);
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                if (stop && boundary.equals("after")) pause(commit);
                                return result;
                            });
        }
    }

    private static final class Provider {
        final String url;

        Provider(Path directory) {
            url = url(directory, "provider");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE operations (op_key VARCHAR(512) PRIMARY KEY, epoch BIGINT NOT NULL, response CLOB NOT NULL)");
                statement.execute(
                        "CREATE TABLE calls (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind VARCHAR(32) NOT NULL, epoch BIGINT NOT NULL)");
            }
        }

        private static void record(Connection connection, String kind, long epoch)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement("INSERT INTO calls(kind, epoch) VALUES (?, ?)")) {
                statement.setString(1, kind);
                statement.setLong(2, epoch);
                statement.executeUpdate();
            }
        }

        void record(String kind, long epoch) {
            try (var connection = DriverManager.getConnection(url)) {
                record(connection, kind, epoch);
            } catch (SQLException failure) {
                throw new IllegalStateException(failure);
            }
        }

        void save(AgentCallContext context, ModelResponse response) throws Exception {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "INSERT INTO operations(op_key, epoch, response) VALUES (?, ?, ?)")) {
                    statement.setString(1, context.operationKey());
                    statement.setLong(2, context.attempt().ownerEpoch());
                    statement.setString(
                            3,
                            new com.fasterxml.jackson.databind.ObjectMapper()
                                    .writeValueAsString(
                                            AgentActionCodec.toValues(response.action()).asMap()));
                    assertEquals(1, statement.executeUpdate());
                }
                record(connection, "MODEL", context.attempt().ownerEpoch());
                connection.commit();
            }
        }

        ModelResponse query(AgentCallContext context) throws Exception {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                String response;
                try (var statement =
                        connection.prepareStatement(
                                "SELECT epoch, response FROM operations WHERE op_key=? FOR UPDATE")) {
                    statement.setString(1, context.operationKey());
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next());
                        assertTrue(context.attempt().ownerEpoch() > rows.getLong(1));
                        response = rows.getString(2);
                    }
                }
                try (var statement =
                        connection.prepareStatement(
                                "UPDATE operations SET epoch=? WHERE op_key=?")) {
                    statement.setLong(1, context.attempt().ownerEpoch());
                    statement.setString(2, context.operationKey());
                    assertEquals(1, statement.executeUpdate());
                }
                record(connection, "QUERY", context.attempt().ownerEpoch());
                connection.commit();
                return new ModelResponse(
                        AgentActionCodec.fromValues(
                                Values.copyOf(
                                        new com.fasterxml.jackson.databind.ObjectMapper()
                                                .readValue(response, Map.class))),
                        USAGE);
            }
        }

        List<Long> calls(String kind) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT epoch FROM calls WHERE kind=? ORDER BY id")) {
                statement.setString(1, kind);
                try (var rows = statement.executeQuery()) {
                    var calls = new ArrayList<Long>();
                    while (rows.next()) calls.add(rows.getLong(1));
                    return calls;
                }
            }
        }
    }

    private record Fixture(GraphRegistry graphs, MerakJob job, Provider provider) {}

    private static Fixture fixture(Path directory, GraphEvolutionMode mode) {
        var provider = new Provider(directory);
        var tasks = new TaskRegistry();
        ResumableTaskFactory leafFactory =
                ignored ->
                        context -> {
                            provider.record(
                                    "LEAF", context.attemptIdentity().orElseThrow().ownerEpoch());
                            context.setOutput("answer", 42);
                            context.setResult("answer", 42);
                        };
        tasks.registerVersion(
                new TaskDescriptor(
                        LEAF,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE),
                leafFactory);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(mode))
                        .build();
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("agent.crash.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        return CompletableFuture.completedFuture(
                                AgentOperationResolution.completed(provider.query(context)));
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        AgentAction action;
                        if (request.usage().modelCalls() == 1) {
                            var node =
                                    Values.copyOf(
                                            Map.of(
                                                    "id",
                                                    "fresh",
                                                    "dependsOn",
                                                    mode == GraphEvolutionMode.PATCH_SCOPE
                                                            ? List.of("execute")
                                                            : List.of(),
                                                    "tasks",
                                                    List.of(
                                                            Map.of(
                                                                    "type",
                                                                    LEAF.type(),
                                                                    "version",
                                                                    "1"))));
                            var plan =
                                    mode == GraphEvolutionMode.PATCH_SCOPE
                                            ? GraphEvolutionRequest.patch(
                                                    "agent.crash.plan",
                                                    0,
                                                    GraphPatch.builder().addNode(node).build())
                                            : new GraphEvolutionRequest(
                                                    "agent.crash.plan",
                                                    mode,
                                                    0,
                                                    GraphDocument.of(
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "schemaVersion",
                                                                            1,
                                                                            "nodes",
                                                                            List.of(
                                                                                    node
                                                                                            .asMap())))),
                                                    Values.empty());
                            action = new AgentAction.EvolveGraph(plan);
                        } else {
                            assertEquals(2, request.usage().modelCalls());
                            var feedback =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("kind")
                                                                            .filter(
                                                                                    "graphPlan"
                                                                                            ::equals)
                                                                            .isPresent())
                                            .findFirst()
                                            .orElseThrow()
                                            .content();
                            assertEquals("COMPLETED", feedback.require("status", String.class));
                            assertEquals(mode.name(), feedback.require("mode", String.class));
                            assertTrue(feedback.get("outputs").isPresent());
                            provider.record("FEEDBACK_MODEL", context.attempt().ownerEpoch());
                            action = new AgentAction.Finish(Values.of("answer", 42));
                        }
                        var response = new ModelResponse(action, USAGE);
                        provider.save(context, response);
                        return CompletableFuture.completedFuture(response);
                    }
                };
        var definition =
                new AgentDefinition(
                                new TaskReference("agent.crash.model", "1"),
                                model,
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .deadline(Duration.ofSeconds(90))
                                        .build())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        var graphs = new GraphRegistry();
        var published =
                graphs.publish("agent.crash", "1", "handlers.1", AgentJobs.graph(definition), null);
        return new Fixture(
                graphs,
                AgentJobs.job(
                                "agent.crash",
                                published,
                                AgentInput.goal("generate a graph then inspect its results"))
                        .withTimeout(Duration.ofSeconds(90)),
                provider);
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(
                                                "response",
                                                "frozen",
                                                "applied",
                                                "merged",
                                                "feedback",
                                                "after_plan")
                                        .filter(
                                                phase ->
                                                        !phase.equals("merged")
                                                                || mode
                                                                        != GraphEvolutionMode
                                                                                .PATCH_SCOPE)
                                        .flatMap(
                                                phase ->
                                                        Stream.of("before", "after")
                                                                .map(
                                                                        boundary ->
                                                                                Arguments.of(
                                                                                        mode, phase,
                                                                                        boundary))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void modelPlanAndResultSessionSurviveRealProcessDeath(
            GraphEvolutionMode mode, String phase, String boundary) throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                mode.name(),
                                phase,
                                boundary)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var marker = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(marker) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return mode
                                    + "/"
                                    + phase
                                    + "/"
                                    + boundary
                                    + ": "
                                    + Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(marker);
            var id = UUID.fromString(mark.get(0));
            assertEquals(child.pid(), Long.parseLong(mark.get(2)));
            assertEquals(child.info().startInstant().orElseThrow().toString(), mark.get(3));
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertFalse(child.isAlive());
            assertEquals(List.of(1L), provider.calls("MODEL"));
            assertEquals(List.of(), provider.calls("FEEDBACK_MODEL"));
            if (Set.of("response", "frozen", "applied").contains(phase))
                assertEquals(List.of(), provider.calls("LEAF"));
            var fixture = fixture(directory, mode);
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var providerDatabase = DriverManager.getConnection(url(directory, "provider"));
                    var store = new JdbcRunStore(source(directory));
                    var engine =
                            MerakEngine.createAndStart(
                                    CONFIG,
                                    new ExtensionRegistry(),
                                    DurabilityOptions.using(store, fixture.graphs()))) {
                var saved = store.load(id).orElseThrow();
                assertEquals(
                        Long.parseLong(mark.get(1)) - (boundary.equals("before") ? 1 : 0),
                        saved.revision());
                assertEquals(
                        !(phase.equals("response") && boundary.equals("before")),
                        responseSaved(saved));
                assertEquals(
                        (phase.equals("feedback") && boundary.equals("after"))
                                || phase.equals("after_plan"),
                        feedbackSaved(saved));
                validateBeforeClaim(engine, saved, fixture);
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var result = handle.completion().toCompletableFuture().get(12, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                var agent = AgentResult.from(result.result());
                assertEquals(42, agent.output().require("answer", Integer.class));
                assertEquals(2, agent.usage().modelCalls());
                assertEquals(BigInteger.TEN, agent.usage().spentTokens());
                assertEquals(BigInteger.ZERO, agent.usage().reservedTokens());
                assertTrue(agent.usage().sealed());
                assertEquals(List.of(1L, 2L), provider.calls("MODEL"));
                assertEquals(List.of(2L), provider.calls("FEEDBACK_MODEL"));
                assertEquals(
                        phase.equals("response") && boundary.equals("before")
                                ? List.of(2L)
                                : List.of(),
                        provider.calls("QUERY"));
                assertEquals(
                        phase.equals("merged")
                                        && boundary.equals("before")
                                        && mode != GraphEvolutionMode.PATCH_SCOPE
                                ? 2
                                : 1,
                        provider.calls("LEAF").size());
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, usage.proposedOperations());
                assertEquals(1, usage.appliedOperations());
                assertEquals(1, handle.graphEvolutions(8, 65536).operations().size());
                assertEquals(
                        GraphEvolutionSnapshot.Phase.COMPLETED,
                        handle.graphEvolutions(8, 65536).operations().get(0).phase());
                var terminal = store.load(id).orElseThrow();
                assertEquals(RunState.SUCCEEDED, terminal.state());
                assertEquals(saved.deadline(), terminal.deadline());
                assertTrue(feedbackSaved(terminal));
                long sequence = 0;
                List<StoredEvent> events;
                do {
                    events = store.pendingEvents(id, sequence, 128);
                    for (var event : events) {
                        assertEquals(sequence + 1, event.sequence());
                        sequence = event.sequence();
                    }
                } while (events.size() == 128);
                assertEquals(
                        CheckpointValues.number(
                                CheckpointValues.object(
                                        CheckpointValues.get(owner(terminal), "journal")),
                                "sequence"),
                        sequence);
                System.out.println(
                        "AGENT_GRAPH_CRASH mode="
                                + mode
                                + " phase="
                                + phase
                                + "/"
                                + boundary
                                + " run="
                                + id
                                + " pid="
                                + mark.get(2)
                                + " started="
                                + mark.get(3)
                                + " models="
                                + provider.calls("MODEL")
                                + " queries="
                                + provider.calls("QUERY")
                                + " leaves="
                                + provider.calls("LEAF"));
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    private static void validateBeforeClaim(MerakEngine engine, StoredRun saved, Fixture fixture)
            throws Exception {
        var field = MerakEngine.class.getDeclaredField("runtime");
        field.setAccessible(true);
        var runtime = field.get(engine);
        var method =
                runtime.getClass()
                        .getDeclaredMethod(
                                "durableSubmission",
                                UUID.class,
                                MerakJob.class,
                                long.class,
                                Instant.class,
                                Optional.class,
                                StoredRun.class,
                                Values.class);
        method.setAccessible(true);
        var expected =
                new StoredRun(
                        saved.runId(),
                        saved.revision() + 1,
                        saved.ownerEpoch() + 1,
                        saved.graph(),
                        saved.codec(),
                        saved.createdAt(),
                        saved.deadline(),
                        saved.state(),
                        saved.suspended(),
                        saved.checkpoint());
        Object prepared = null;
        try {
            prepared =
                    method.invoke(
                            runtime,
                            saved.runId(),
                            fixture.job(),
                            System.nanoTime(),
                            saved.createdAt(),
                            saved.deadline(),
                            expected,
                            owner(saved));
        } catch (InvocationTargetException failure) {
            throw new AssertionError("Agent graph checkpoint validation", failure.getCause());
        } finally {
            if (prepared != null) {
                var resources = prepared.getClass().getDeclaredMethod("resources");
                resources.setAccessible(true);
                ((AutoCloseable) resources.invoke(prepared)).close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var fixture = fixture(directory, GraphEvolutionMode.valueOf(args[1]));
        var window = new Window(directory, args[2], args[3]);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var providerDatabase = DriverManager.getConnection(url(directory, "provider"));
                var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG,
                                new ExtensionRegistry(),
                                DurabilityOptions.using(window.wrap(store), fixture.graphs()))) {
            engine.submitDurable(fixture.job()).toCompletableFuture().get(15, TimeUnit.SECONDS);
            new CountDownLatch(1).await();
        }
    }
}
