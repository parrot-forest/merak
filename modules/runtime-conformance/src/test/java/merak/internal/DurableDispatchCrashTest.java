package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.*;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

/** 原引擎与独立SDK文件库：在派发提交和真实外部效果之间强杀子JVM。 */
@Timeout(45)
public class DurableDispatchCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();

    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(String url) {
        var result = new JdbcDataSource();
        result.setURL(url);
        return result;
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static Values resources(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(owner(run), "resources"));
    }

    private static AttemptEffectCheckpoint.Image effects(StoredRun run) {
        return AttemptEffectCheckpoint.decode(
                CheckpointValues.object(CheckpointValues.get(owner(run), "effectHistory")),
                CONFIG.maxRetainedAttemptRecords());
    }

    private static void journalMatchesOutbox(RunStore store, StoredRun run) {
        var journal = CheckpointValues.object(CheckpointValues.get(owner(run), "journal"));
        var events = store.pendingEvents(run.runId(), 0, 128);
        assertFalse(events.isEmpty());
        assertEquals(
                CheckpointValues.number(journal, "sequence"),
                events.get(events.size() - 1).sequence());
    }

    private record ProviderState(long epoch, boolean completed, int effects) {}

    private static final class Provider {
        final String url;

        Provider(Path directory) {
            url = url(directory, "provider");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE operations (operation_id VARCHAR(100) PRIMARY KEY, owner_epoch BIGINT NOT NULL, completed BOOLEAN NOT NULL, effects INTEGER NOT NULL)");
                statement.execute(
                        "CREATE TABLE calls (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind VARCHAR(20) NOT NULL, owner_epoch BIGINT NOT NULL)");
            }
        }

        private static String key(AttemptIdentity attempt) {
            return attempt.node().runId() + ":" + attempt.id();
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

        void factory(long epoch) {
            try (var connection = DriverManager.getConnection(url)) {
                record(connection, "FACTORY", epoch);
            } catch (SQLException failure) {
                throw new IllegalStateException(failure);
            }
        }

        private static ProviderState locked(Connection connection, AttemptIdentity attempt)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "SELECT owner_epoch, completed, effects FROM operations WHERE operation_id = ? FOR UPDATE")) {
                statement.setString(1, key(attempt));
                try (var rows = statement.executeQuery()) {
                    return rows.next()
                            ? new ProviderState(rows.getLong(1), rows.getBoolean(2), rows.getInt(3))
                            : null;
                }
            }
        }

        boolean fenceAndQuery(AttemptIdentity attempt) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                var state = locked(connection, attempt);
                if (state != null && attempt.ownerEpoch() < state.epoch())
                    throw new IllegalStateException("Stale provider query");
                try (var statement =
                        connection.prepareStatement(
                                state == null
                                        ? "INSERT INTO operations(owner_epoch, operation_id, completed, effects) VALUES (?, ?, FALSE, 0)"
                                        : "UPDATE operations SET owner_epoch = ? WHERE operation_id = ?")) {
                    statement.setLong(1, attempt.ownerEpoch());
                    statement.setString(2, key(attempt));
                    statement.executeUpdate();
                }
                record(connection, "QUERY", attempt.ownerEpoch());
                connection.commit();
                return state != null && state.completed();
            }
        }

        void invoke(AttemptIdentity attempt, boolean complete) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                var state = locked(connection, attempt);
                if (state == null || state.epoch() != attempt.ownerEpoch())
                    throw new IllegalStateException("Stale provider request");
                assertFalse(state.completed(), "Reconciliation must not resend a completed write");
                record(connection, "SDK", attempt.ownerEpoch());
                if (complete)
                    try (var statement =
                            connection.prepareStatement(
                                    "UPDATE operations SET completed = TRUE, effects = effects + 1 WHERE operation_id = ?")) {
                        statement.setString(1, key(attempt));
                        assertEquals(1, statement.executeUpdate());
                        record(connection, "EFFECT", attempt.ownerEpoch());
                    }
                connection.commit();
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

        ProviderState state(AttemptIdentity attempt) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                return Objects.requireNonNull(locked(connection, attempt));
            }
        }
    }

    private static final class CrashWindow {
        final Path directory;
        final String phase;
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();

        CrashWindow(Path directory, String phase) {
            this.directory = directory;
            this.phase = phase;
        }

        static void waitForever() {
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(failure);
            }
        }

        void pause() {
            var commit =
                    Objects.requireNonNull(
                            candidate.get(), "Factory reached before a dispatch admission frame");
            try {
                Files.writeString(
                        directory.resolve("boundary.tmp"),
                        commit.next().runId() + "\n" + commit.next().revision() + "\n");
                Files.move(
                        directory.resolve("boundary.tmp"),
                        directory.resolve("boundary"),
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            waitForever();
        }
    }

    private static final class Factory implements ResumableTaskFactory, AutoCloseable {
        final Provider provider;
        final long epoch;
        final CrashWindow window;
        final CompletableFuture<TaskOutcome> pending = new CompletableFuture<>();
        final CompletableFuture<AttemptIdentity> entered = new CompletableFuture<>();
        final AtomicReference<AsyncTaskControl> control = new AtomicReference<>();

        Factory(Provider provider, long epoch, CrashWindow window) {
            this.provider = provider;
            this.epoch = epoch;
            this.window = window;
        }

        @Override
        public Task apply(Values configuration) {
            provider.factory(epoch);
            if (window != null && window.phase.equals("factory")) window.pause();
            return (AsyncTask)
                    context -> {
                        var attempt = context.attemptIdentity();
                        assertEquals(epoch, attempt.ownerEpoch());
                        control.set(context.control());
                        try {
                            boolean completed = provider.fenceAndQuery(attempt);
                            if (!completed) provider.invoke(attempt, epoch != 1);
                            entered.complete(attempt);
                            if (window != null && window.phase.equals("sdk")) window.pause();
                            return epoch == 1
                                    ? pending
                                    : CompletableFuture.completedFuture(
                                            TaskOutcome.result(Values.of("answer", 42)));
                        } catch (Throwable failure) {
                            entered.completeExceptionally(failure);
                            return CompletableFuture.failedFuture(failure);
                        }
                    };
        }

        @Override
        public void close() {
            var live = control.get();
            if (live != null) live.acknowledgeCancellation();
            pending.complete(TaskOutcome.empty());
        }
    }

    private record Fixture(GraphRegistry graphs, MerakJob job) {}

    private static Fixture fixture(Factory factory) {
        var reference = new TaskReference("dispatch.reconcile", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                factory);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "task", List.of(), policy, tasks.bind(reference, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("dispatch.crash", "1", "handlers.1", graph, null);
        return new Fixture(
                graphs,
                MerakJob.of("dispatch.crash", published.graph())
                        .withTimeout(Duration.ofSeconds(90)));
    }

    private static final class GatedStore implements RunStore {
        final JdbcRunStore delegate;
        final CrashWindow window;

        GatedStore(String url, CrashWindow window) {
            delegate = new JdbcRunStore(source(url));
            this.window = window;
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun run) {
            return delegate.create(run);
        }

        @Override
        public Optional<StoredRun> load(UUID run) {
            return delegate.load(run);
        }

        @Override
        public Optional<StoredRun> claim(UUID run, long revision, long epoch) {
            return delegate.claim(run, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            if (window.candidate.get() != null) {
                CrashWindow.waitForever();
                throw new AssertionError("Unreachable");
            }
            if (commit.next().ownerEpoch() == 2
                    && CheckpointValues.number(resources(commit.next()), "recoveryRecords") == 1
                    && !CheckpointValues.list(owner(commit.next()), "active").isEmpty()) {
                assertTrue(window.candidate.compareAndSet(null, commit));
                if (window.phase.equals("before")) window.pause();
                var result = delegate.commit(commit);
                assertEquals(WriteResult.APPLIED, result);
                if (window.phase.equals("after")) window.pause();
                return result;
            }
            return delegate.commit(commit);
        }

        @Override
        public boolean hasReceived(UUID run, UUID event) {
            return delegate.hasReceived(run, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID run, long after, int maximum) {
            return delegate.pendingEvents(run, after, maximum);
        }

        @Override
        public boolean acknowledge(UUID run, long epoch, UUID event) {
            return delegate.acknowledge(run, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID run, long epoch, long sequence, int maximum) {
            return delegate.pruneAcknowledged(run, epoch, sequence, maximum);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"before", "after", "factory", "sdk"})
    void dispatchAdmissionAndReconciledWriteSurviveProcessDeath(String phase) throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        AttemptIdentity original;
        UUID id;
        String url = url(directory, "run");
        try (var factory = new Factory(provider, 1, null);
                var store = new JdbcRunStore(source(url))) {
            var fixture = fixture(factory);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build())) {
                var handle =
                        engine.submitDurable(fixture.job())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                original = factory.entered.get(8, TimeUnit.SECONDS);
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var saved = store.load(id).orElseThrow();
                assertTrue(saved.suspended());
                assertEquals(1, effects(saved).entries().size());
                assertFalse(effects(saved).entries().get(original).confirmed());
                assertEquals(1, CheckpointValues.number(resources(saved), "attemptRecords"));
                factory.close();
            }
        }
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                id.toString(),
                                phase)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var boundary = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(boundary) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(boundary),
                    () -> {
                        try {
                            return "Missing "
                                    + phase
                                    + " boundary: "
                                    + Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(boundary);
            assertEquals(id, UUID.fromString(mark.get(0)));
            long candidateRevision = Long.parseLong(mark.get(1));
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            boolean before = phase.equals("before"),
                    invoked = phase.equals("factory") || phase.equals("sdk"),
                    written = phase.equals("sdk");
            assertEquals(invoked ? List.of(1L, 2L) : List.of(1L), provider.calls("FACTORY"));
            assertEquals(written ? List.of(1L, 2L) : List.of(1L), provider.calls("QUERY"));
            assertEquals(written ? List.of(1L, 2L) : List.of(1L), provider.calls("SDK"));
            assertEquals(written ? List.of(2L) : List.of(), provider.calls("EFFECT"));
            try (var factory = new Factory(provider, 3, null);
                    var store = new JdbcRunStore(source(url))) {
                store.initialize();
                var saved = store.load(id).orElseThrow();
                assertEquals(2, saved.ownerEpoch());
                assertEquals(candidateRevision - (before ? 1 : 0), saved.revision());
                journalMatchesOutbox(store, saved);
                assertEquals(before ? 1 : 2, effects(saved).entries().size());
                assertTrue(effects(saved).entries().containsKey(original));
                assertEquals(1, CheckpointValues.number(resources(saved), "attemptRecords"));
                assertEquals(
                        before ? 0 : 1,
                        resources(saved)
                                .get("recoveryRecords")
                                .map(value -> ((Number) value).intValue())
                                .orElse(0));
                if (!before) {
                    var issued = effects(saved).entries().get(CheckpointValues.owned(original, 2));
                    assertNotNull(issued);
                    assertEquals("ISSUED", issued.dispatchState());
                    assertEquals(0, CheckpointValues.number(issued.local(), "workers"));
                    assertTrue(CheckpointValues.list(issued.local(), "operations").isEmpty());
                }
                var fixture = fixture(factory);
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(
                            CheckpointValues.owned(original, 3),
                            factory.entered.get(1, TimeUnit.SECONDS));
                    assertEquals(1, handle.nodeSnapshots().get("task").attemptsStarted());
                    var terminal = store.load(id).orElseThrow();
                    assertEquals(RunState.SUCCEEDED, terminal.state());
                    assertEquals(3, terminal.ownerEpoch());
                    assertEquals(saved.deadline(), terminal.deadline());
                    journalMatchesOutbox(store, terminal);
                    assertEquals(before ? 2 : 3, effects(terminal).entries().size());
                    assertEquals(1, CheckpointValues.number(resources(terminal), "attemptRecords"));
                    assertEquals(
                            before ? 1 : 2,
                            CheckpointValues.number(resources(terminal), "recoveryRecords"));
                    assertEquals(new ProviderState(3, true, 1), provider.state(original));
                    assertEquals(
                            written ? List.of(1L, 2L, 3L) : List.of(1L, 3L),
                            provider.calls("QUERY"));
                    assertEquals(
                            written ? List.of(1L, 2L) : List.of(1L, 3L), provider.calls("SDK"));
                    assertEquals(written ? List.of(2L) : List.of(3L), provider.calls("EFFECT"));
                    assertEquals(
                            invoked ? List.of(1L, 2L, 3L) : List.of(1L, 3L),
                            provider.calls("FACTORY"));
                    assertThrows(
                            IllegalStateException.class, () -> provider.invoke(original, true));
                    assertThrows(
                            IllegalStateException.class,
                            () -> provider.invoke(CheckpointValues.owned(original, 2), true));
                    assertThrows(
                            IllegalStateException.class, () -> provider.fenceAndQuery(original));
                    assertEquals(new ProviderState(3, true, 1), provider.state(original));
                }
                System.out.println(
                        "DISPATCH_CRASH phase="
                                + phase
                                + " run="
                                + id
                                + " admissionRevision="
                                + candidateRevision
                                + " retainedEffects="
                                + effects(saved).entries().size()
                                + " actualEffects="
                                + provider.state(original).effects());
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
        var window = new CrashWindow(directory, args[2]);
        var provider = new Provider(directory);
        try (var factory = new Factory(provider, 2, window);
                var store = new GatedStore(url(directory, "run"), window)) {
            var fixture = fixture(factory);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build())) {
                engine.resume(UUID.fromString(args[1]))
                        .toCompletableFuture()
                        .get(25, TimeUnit.SECONDS);
                CrashWindow.waitForever();
            }
        }
    }
}
