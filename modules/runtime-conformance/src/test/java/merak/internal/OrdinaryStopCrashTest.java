package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

/** 真实原执行进程、停止查询进程及第三owner；SDK与运行状态不共享事务。 */
@Timeout(60)
public class OrdinaryStopCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();
    private static final String INTENT = "ordinary.crash.intent";

    private record Instance(long pid, String started, String nonce) {
        static Instance current() {
            var process = ProcessHandle.current();
            return new Instance(
                    process.pid(),
                    process.info().startInstant().orElseThrow().toString(),
                    UUID.randomUUID().toString());
        }

        List<String> lines() {
            return List.of(Long.toString(pid), started, nonce);
        }

        Values intent(AttemptIdentity attempt) {
            return Values.copyOf(
                    Map.of(
                            "pid",
                            pid,
                            "started",
                            started,
                            "nonce",
                            nonce,
                            "run",
                            attempt.node().runId().toString(),
                            "attempt",
                            attempt.id().toString(),
                            "epoch",
                            attempt.ownerEpoch()));
        }

        static Instance from(Values data) {
            return new Instance(
                    CheckpointValues.number(data, "pid"),
                    data.require("started", String.class),
                    data.require("nonce", String.class));
        }
    }

    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path directory) {
        var data = new JdbcDataSource();
        data.setURL(url(directory, "run"));
        return data;
    }

    private static void forever() {
        var never = new CountDownLatch(1);
        while (true)
            try {
                never.await();
            } catch (InterruptedException ignored) {
            }
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static long validations(StoredRun run) {
        var resources = CheckpointValues.object(CheckpointValues.get(owner(run), "resources"));
        return resources
                .get("evolution")
                .map(
                        value ->
                                EvolutionBudget.restore(CheckpointValues.object(value))
                                        .snapshot(run.runId(), 0, 0, 0, false)
                                        .validationAttempts())
                .orElse(0L);
    }

    private static Optional<Values> hold(StoredRun run) {
        var evolution = owner(run).get("evolution");
        if (evolution.isEmpty()) return Optional.empty();
        var raw = CheckpointValues.object(evolution.orElseThrow()).get("holds");
        if (raw.isEmpty()) return Optional.empty();
        var data = CheckpointValues.object(raw.orElseThrow());
        if (CheckpointValues.number(data, "formatVersion") == 1) return Optional.empty();
        return CheckpointValues.list(data, "active").stream()
                .map(CheckpointValues::object)
                .findFirst();
    }

    private static boolean phase(StoredRun run, String phase) {
        return hold(run)
                .map(data -> CheckpointValues.text(data, "stopPhase").equals(phase))
                .orElse(false);
    }

    private static void journalMatchesOutbox(RunStore store, StoredRun saved) {
        var events = store.pendingEvents(saved.runId(), 0, 128);
        assertFalse(events.isEmpty());
        assertEquals(
                CheckpointValues.number(
                        CheckpointValues.object(CheckpointValues.get(owner(saved), "journal")),
                        "sequence"),
                events.get(events.size() - 1).sequence());
    }

    private static final class Provider {
        final Path directory;
        final String url;

        Provider(Path directory) {
            this.directory = directory;
            url = url(directory, "provider");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE operations (attempt VARCHAR(40) PRIMARY KEY, owner_epoch BIGINT NOT NULL, pid BIGINT NOT NULL, started VARCHAR(80) NOT NULL, nonce VARCHAR(40) NOT NULL, effects INTEGER NOT NULL)");
                statement.execute(
                        "CREATE TABLE calls (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind VARCHAR(30) NOT NULL, owner_epoch BIGINT NOT NULL)");
            }
        }

        private static void record(Connection connection, String kind, long epoch)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "INSERT INTO calls(kind, owner_epoch) VALUES (?, ?)")) {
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

        void start(AttemptIdentity attempt, Instance instance, boolean effect) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "INSERT INTO operations(attempt, owner_epoch, pid, started, nonce, effects) VALUES (?, ?, ?, ?, ?, ?)")) {
                    statement.setString(1, attempt.id().toString());
                    statement.setLong(2, attempt.ownerEpoch());
                    statement.setLong(3, instance.pid());
                    statement.setString(4, instance.started());
                    statement.setString(5, instance.nonce());
                    statement.setInt(6, effect ? 1 : 0);
                    assertEquals(1, statement.executeUpdate());
                }
                record(connection, "SDK", attempt.ownerEpoch());
                if (effect) record(connection, "EFFECT", attempt.ownerEpoch());
                connection.commit();
            }
        }

        void lateWrite(long epoch) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var query = connection.createStatement();
                        var rows =
                                query.executeQuery(
                                        "SELECT owner_epoch FROM operations FOR UPDATE")) {
                    assertTrue(rows.next());
                    if (rows.getLong(1) != epoch)
                        throw new IllegalStateException("Stale SDK write");
                }
                try (var update = connection.createStatement()) {
                    assertEquals(
                            1, update.executeUpdate("UPDATE operations SET effects = effects + 1"));
                }
                record(connection, "EFFECT", epoch);
                connection.commit();
            }
        }

        StopRecoveryStatus reconcile(Values intent, long epoch, String kind) throws Exception {
            var instance = Instance.from(intent);
            assertEquals(
                    instance.lines(),
                    Files.readAllLines(directory.resolve(instance.nonce() + ".terminated")),
                    "Missing exact process termination witness");
            assertFalse(
                    ProcessHandle.of(instance.pid())
                            .filter(
                                    p ->
                                            p.info()
                                                    .startInstant()
                                                    .map(
                                                            t ->
                                                                    t.toString()
                                                                            .equals(
                                                                                    instance
                                                                                            .started()))
                                                    .orElse(false))
                            .map(ProcessHandle::isAlive)
                            .orElse(false));
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "SELECT owner_epoch, pid, started, nonce, effects FROM operations WHERE attempt = ? FOR UPDATE")) {
                    statement.setString(1, intent.require("attempt", String.class));
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next());
                        if (rows.getLong(1) > epoch)
                            throw new IllegalStateException("Stale SDK owner");
                        assertEquals(instance.pid(), rows.getLong(2));
                        assertEquals(instance.started(), rows.getString(3));
                        assertEquals(instance.nonce(), rows.getString(4));
                        int effects = rows.getInt(5);
                        try (var update =
                                connection.prepareStatement(
                                        "UPDATE operations SET owner_epoch = ? WHERE attempt = ?")) {
                            update.setLong(1, epoch);
                            update.setString(2, intent.require("attempt", String.class));
                            assertEquals(1, update.executeUpdate());
                        }
                        record(connection, kind, epoch);
                        connection.commit();
                        return effects == 0
                                ? StopRecoveryStatus.STOPPED_NO_EFFECT
                                : StopRecoveryStatus.EFFECT_OBSERVED;
                    }
                }
            }
        }

        List<Long> calls(String kind) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT owner_epoch FROM calls WHERE kind = ? ORDER BY id")) {
                statement.setString(1, kind);
                try (var rows = statement.executeQuery()) {
                    var result = new ArrayList<Long>();
                    while (rows.next()) result.add(rows.getLong(1));
                    return result;
                }
            }
        }
    }

    private static final class Window {
        final Path directory;
        final String phase, boundary;
        final Instance instance;
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();

        Window(Path directory, String phase, String boundary, Instance instance) {
            this.directory = directory;
            this.phase = phase;
            this.boundary = boundary;
            this.instance = instance;
        }

        void pause() throws IOException {
            var commit = Objects.requireNonNull(candidate.get());
            var lines =
                    new ArrayList<>(
                            List.of(
                                    commit.next().runId().toString(),
                                    Long.toString(commit.next().revision())));
            lines.addAll(instance.lines());
            Files.write(directory.resolve("boundary.tmp"), lines);
            Files.move(
                    directory.resolve("boundary.tmp"),
                    directory.resolve("boundary"),
                    StandardCopyOption.ATOMIC_MOVE);
            forever();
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
                                        phase.equals("intent")
                                                ? phase(commit.next(), "STOPPING")
                                                : phase.equals("confirm")
                                                        ? phase(commit.next(), "CONFIRMED")
                                                        : phase(commit.next(), "STOPPING")
                                                                && validations(commit.next()) > 1;
                                if (!selected || !candidate.compareAndSet(null, commit))
                                    return store.commit(commit);
                                if (boundary.equals("before")) pause();
                                var result = store.commit(commit);
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                if (boundary.equals("after")) pause();
                                return result;
                            });
        }
    }

    private static final class Factory
            implements ExecutionStopRecoveryTaskFactory, ResumableTaskFactory {
        final Provider provider;
        final Instance instance;
        final Window window;
        final long epoch;
        boolean recoveringActive, effect;
        final CompletableFuture<Void> entered = new CompletableFuture<>();

        Factory(Provider provider, Instance instance, Window window, long epoch) {
            this.provider = provider;
            this.instance = instance;
            this.window = window;
            this.epoch = epoch;
        }

        @Override
        public Task apply(Values configuration) {
            provider.record("FACTORY", epoch);
            return (AsyncTask)
                    context -> {
                        var attempt = context.attemptIdentity();
                        context.onCancellation(context.control()::acknowledgeCancellation);
                        try {
                            if (epoch > 1) {
                                var intent =
                                        context.state()
                                                .read(INTENT)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS);
                                assertEquals(
                                        StopRecoveryStatus.STOPPED_NO_EFFECT,
                                        provider.reconcile(intent.data(), epoch, "RECONCILE"));
                                entered.complete(null);
                                return new CompletableFuture<>();
                            }
                            context.state()
                                    .compareAndSet(INTENT, 0, instance.intent(attempt))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                            provider.start(attempt, instance, effect);
                            entered.complete(null);
                            forever();
                            throw new AssertionError("Unreachable");
                        } catch (Throwable failure) {
                            entered.completeExceptionally(failure);
                            throw failure;
                        }
                    };
        }

        @Override
        public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {
            var data = request.checkpoint().taskStates().get(INTENT).data();
            assertEquals(request.attempt().id().toString(), data.require("attempt", String.class));
            assertEquals(
                    request.attempt().node().runId().toString(), data.require("run", String.class));
            assertEquals(1, request.execution().orElseThrow().workers());
        }

        @Override
        public CompletionStage<StopRecoveryStatus> recoverStop(
                Values configuration, StopRecoveryContext context) {
            context.onCancellation(context::acknowledgeCancellation);
            try {
                var result =
                        provider.reconcile(
                                context.request().checkpoint().taskStates().get(INTENT).data(),
                                context.request().ownerEpoch(),
                                "STOP_QUERY");
                if (window != null && window.phase.equals("query_call")) window.pause();
                return CompletableFuture.completedFuture(result);
            } catch (Exception failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
    }

    private record Fixture(GraphRegistry graphs, MerakJob job) {}

    private static Fixture fixture(Factory factory, boolean write) {
        var target = new TaskReference("ordinary.crash.target", "1");
        var planner = new TaskReference("ordinary.crash.planner", "1");
        var next = new TaskReference("ordinary.crash.next", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        target,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory)
                        .registerVersion(
                                new TaskDescriptor(
                                        next,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            factory.provider.record(
                                                    "REPLACEMENT",
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .ownerEpoch());
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(next)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                next.type(),
                                                                "version",
                                                                "1")))))
                        .build();
        ResumableTaskFactory planning =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    factory.provider.record(
                                            "PLANNER", context.attemptIdentity().ownerEpoch());
                                    var ready =
                                            factory.epoch == 1 || factory.recoveringActive
                                                    ? factory.entered
                                                    : CompletableFuture.completedFuture(null);
                                    return ready.thenCompose(
                                                    value ->
                                                            context.evolution()
                                                                    .prepareEvolution(
                                                                            PrepareEvolutionRequest
                                                                                    .stopping(
                                                                                            0,
                                                                                            Set.of(
                                                                                                    "target"),
                                                                                            Duration
                                                                                                    .ofSeconds(
                                                                                                            45))))
                                            .thenApply(
                                                    hold -> {
                                                        factory.provider.record(
                                                                "RECEIPT",
                                                                context.attemptIdentity()
                                                                        .ownerEpoch());
                                                        return TaskOutcome.evolving(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                GraphEvolutionRequest.patch(
                                                                        "ordinary.crash.patch",
                                                                        hold,
                                                                        patch));
                                                    });
                                };
        tasks.registerVersion(
                new TaskDescriptor(
                        planner,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                planning);
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "ordinary.crash",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "target",
                                                List.of(),
                                                tasks.bind(target, Values.empty()))
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                tasks.bind(planner, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        return new Fixture(
                graphs, MerakJob.of("ordinary.crash", graph).withTimeout(Duration.ofSeconds(90)));
    }

    private List<String> killAtBoundary(String phase, String boundary, boolean write, UUID id)
            throws Exception {
        return killAtBoundary(phase, boundary, write, id, false);
    }

    private List<String> killAtBoundary(
            String phase, String boundary, boolean write, UUID id, boolean effect)
            throws Exception {
        Files.deleteIfExists(directory.resolve("boundary"));
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                phase,
                                boundary,
                                Boolean.toString(write),
                                id == null ? "new" : id.toString(),
                                Boolean.toString(effect))
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve(phase + ".log").toFile())
                        .start();
        try {
            var marker = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(marker) && process.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return "Missing "
                                    + phase
                                    + "/"
                                    + boundary
                                    + ": "
                                    + Files.readString(directory.resolve(phase + ".log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(marker);
            assertEquals(process.pid(), Long.parseLong(mark.get(2)));
            assertEquals(process.info().startInstant().orElseThrow().toString(), mark.get(3));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            assertFalse(process.isAlive());
            Files.write(directory.resolve(mark.get(4) + ".terminated"), mark.subList(2, 5));
            return mark;
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "intent,before,false",
        "intent,after,false",
        "query,before,false",
        "query,after,false",
        "query_call,call,false",
        "confirm,before,false",
        "confirm,after,false",
        "intent,before,true",
        "intent,after,true",
        "query,before,true",
        "query,after,true",
        "query_call,call,true",
        "confirm,before,true",
        "confirm,after,true"
    })
    void originalExecutionAndStopProtocolSurviveRealProcessDeath(
            String selected, String boundary, boolean write) throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        var first =
                killAtBoundary(
                        "intent", selected.equals("intent") ? boundary : "after", write, null);
        var id = UUID.fromString(first.get(0));
        boolean firstBefore = selected.equals("intent") && boundary.equals("before");
        long expectedEpoch = 1;
        Instant expires = null;
        long beforeBudget;
        try (var store = new JdbcRunStore(source(directory))) {
            store.initialize();
            var saved = store.load(id).orElseThrow();
            assertEquals(Long.parseLong(first.get(1)) - (firstBefore ? 1 : 0), saved.revision());
            assertEquals(!firstBefore, phase(saved, "STOPPING"));
            journalMatchesOutbox(store, saved);
            if (!firstBefore)
                expires =
                        Instant.parse(
                                CheckpointValues.text(hold(saved).orElseThrow(), "expiresAt"));
            beforeBudget = validations(saved);
            assertEquals(firstBefore ? 0 : 1, beforeBudget);
        }
        List<String> second = null;
        if (!selected.equals("intent")) {
            second = killAtBoundary(selected, boundary, write, id);
            expectedEpoch = 2;
        }
        assertEquals(List.of(1L), provider.calls("SDK"));
        assertEquals(List.of(), provider.calls("RECEIPT"));
        assertEquals(List.of(), provider.calls("REPLACEMENT"));
        long nextEpoch = expectedEpoch + 1;
        var factory = new Factory(provider, Instance.current(), null, nextEpoch);
        factory.recoveringActive = firstBefore;
        var fixture = fixture(factory, write);
        try (var store = new JdbcRunStore(source(directory))) {
            store.initialize();
            var saved = store.load(id).orElseThrow();
            assertEquals(expectedEpoch, saved.ownerEpoch());
            if (second != null) {
                long revision = Long.parseLong(second.get(1));
                if (selected.equals("query_call")) assertTrue(saved.revision() >= revision);
                else assertEquals(revision - (boundary.equals("before") ? 1 : 0), saved.revision());
                assertEquals(
                        selected.equals("query") && boundary.equals("before") ? 1 : 2,
                        validations(saved));
                assertEquals(
                        selected.equals("confirm") && boundary.equals("after"),
                        phase(saved, "CONFIRMED"));
            }
            if (expires != null)
                assertEquals(
                        expires,
                        Instant.parse(
                                CheckpointValues.text(hold(saved).orElseThrow(), "expiresAt")));
            assertTrue(validations(saved) >= beforeBudget);
            journalMatchesOutbox(store, saved);
            int priorQueries = provider.calls("STOP_QUERY").size();
            boolean confirmed = phase(saved, "CONFIRMED");
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(List.of(nextEpoch), provider.calls("REPLACEMENT"));
                assertEquals(List.of(nextEpoch), provider.calls("RECEIPT"));
                assertEquals(List.of(1L), provider.calls("SDK"));
                assertEquals(
                        firstBefore ? List.of(1L, nextEpoch) : List.of(1L),
                        provider.calls("FACTORY"));
                assertEquals(
                        priorQueries + (confirmed ? 0 : 1), provider.calls("STOP_QUERY").size());
                assertEquals(
                        firstBefore ? List.of(nextEpoch) : List.of(), provider.calls("RECONCILE"));
                assertThrows(IllegalStateException.class, () -> provider.lateWrite(1));
                assertEquals(List.of(), provider.calls("EFFECT"));
                var terminal = store.load(id).orElseThrow();
                assertEquals(RunState.SUCCEEDED, terminal.state());
                assertEquals(nextEpoch, terminal.ownerEpoch());
                assertEquals(saved.deadline(), terminal.deadline());
                assertTrue(validations(terminal) >= validations(saved));
                journalMatchesOutbox(store, terminal);
            }
        }
        System.out.println(
                "ORDINARY_STOP_CRASH phase="
                        + selected
                        + "/"
                        + boundary
                        + " write="
                        + write
                        + " run="
                        + id
                        + " originalPid="
                        + first.get(2)
                        + " started="
                        + first.get(3)
                        + " instance="
                        + first.get(4)
                        + " initialBudget="
                        + beforeBudget
                        + " finalEpoch="
                        + nextEpoch
                        + " sdkCalls="
                        + provider.calls("SDK")
                        + " queryCalls="
                        + provider.calls("STOP_QUERY"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"intent", "query_call"})
    void aCommittedSdkWriteNeverBecomesNoEffectAfterBothProcessesDie(String selected)
            throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        var first = killAtBoundary("intent", "after", true, null, true);
        var id = UUID.fromString(first.get(0));
        if (selected.equals("query_call")) killAtBoundary("query_call", "call", true, id);
        long epoch = selected.equals("intent") ? 2 : 3;
        var fixture = fixture(new Factory(provider, Instance.current(), null, epoch), true);
        try (var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertEquals(
                    GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            assertEquals(List.of(1L), provider.calls("FACTORY"));
            assertEquals(List.of(1L), provider.calls("SDK"));
            assertEquals(List.of(1L), provider.calls("EFFECT"));
            assertEquals(List.of(), provider.calls("RECEIPT"));
            assertEquals(List.of(), provider.calls("REPLACEMENT"));
            assertThrows(IllegalStateException.class, () -> provider.lateWrite(1));
            assertEquals(List.of(1L), provider.calls("EFFECT"));
            var saved = store.load(id).orElseThrow();
            assertEquals(RunState.FAILED, saved.state());
            journalMatchesOutbox(store, saved);
        }
        System.out.println(
                "ORDINARY_STOP_EFFECT_CRASH phase="
                        + selected
                        + " run="
                        + id
                        + " instance="
                        + first.get(4)
                        + " sdkCalls="
                        + provider.calls("SDK")
                        + " effects="
                        + provider.calls("EFFECT")
                        + " queryCalls="
                        + provider.calls("STOP_QUERY"));
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var phase = args[1];
        var instance = Instance.current();
        var window = new Window(directory, phase, args[2], instance);
        var factory =
                new Factory(
                        new Provider(directory), instance, window, args[4].equals("new") ? 1 : 2);
        factory.effect = Boolean.parseBoolean(args[5]);
        var fixture = fixture(factory, Boolean.parseBoolean(args[3]));
        try (var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        window.wrap(store), fixture.graphs()))
                                        .build())) {
            if (args[4].equals("new"))
                engine.submitDurable(fixture.job()).toCompletableFuture().get(20, TimeUnit.SECONDS);
            else
                engine.resume(UUID.fromString(args[4]))
                        .toCompletableFuture()
                        .get(20, TimeUnit.SECONDS);
            forever();
        }
    }
}
