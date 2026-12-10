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
import java.io.*;
import java.lang.reflect.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.DriverManager;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

/** 在原REVOKING恢复及执行门证明提交的真实边界强杀，随后公开接管同一记录。 */
@Timeout(45)
public class RevokedDispatchCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .queueCapacity(32)
                    .maxMaterializedNodes(8)
                    .build();
    private static final String OPERATION = "revocation.crash";

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            CountDownLatch beforeClaim,
            CountDownLatch workerRelease,
            CountDownLatch actorStopping,
            CountDownLatch actorRelease,
            CountDownLatch permissionEntered) {}

    private static String url(Path directory) {
        return "jdbc:h2:file:"
                + directory.resolve("run")
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path directory) {
        var data = new JdbcDataSource();
        data.setURL(url(directory));
        return data;
    }

    private static void record(Path directory, String name, long epoch) {
        try {
            Files.writeString(
                    directory.resolve(name + ".calls"),
                    epoch + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private List<String> calls(String name) throws IOException {
        var file = directory.resolve(name + ".calls");
        return Files.exists(file) ? Files.readAllLines(file) : List.of();
    }

    private static Fixture fixture(Path directory, boolean child) {
        var beforeClaim = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var permissionEntered = new CountDownLatch(1);
        var old = new TaskReference("revocation.old", "1");
        var replacement = new TaskReference("revocation.replacement", "1");
        var planner = new TaskReference("revocation.source", "1");
        var opener = new TaskReference("revocation.opener", "1");
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("source"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                replacement.version())))))
                        .build();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    record(directory, "old.factory", 0);
                                    throw new AssertionError("Revoked WRITE factory was called");
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            record(
                                                    directory,
                                                    "replacement",
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .ownerEpoch());
                                            context.setResult("answer", 42);
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        planner,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            entered.countDown();
                                            assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
                                            record(
                                                    directory,
                                                    "planner",
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .ownerEpoch());
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            OPERATION, 0, patch));
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        opener,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> assertTrue(entered.await(5, TimeUnit.SECONDS)));
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("revocation.permission", "1"),
                        Duration.ofSeconds(40),
                        Optional.empty(),
                        request -> {
                            if (request.stage()
                                    == GraphEvolutionAuthorization.Stage.BEFORE_COMMIT) {
                                record(directory, "permission", request.attempt().ownerEpoch());
                                permissionEntered.countDown();
                                if (child) new CountDownLatch(1).await();
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source", List.of(), policy, tasks.bind(planner, Values.empty()))
                        .node("opener", List.of(), tasks.bind(opener, Values.empty()))
                        .node("target", List.of("opener"), tasks.bind(old, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish(OPERATION, "1", "handlers.1", graph, null);
        return new Fixture(
                graphs,
                MerakJob.of(OPERATION, published.graph()).withTimeout(Duration.ofSeconds(90)),
                beforeClaim,
                new CountDownLatch(1),
                new CountDownLatch(1),
                new CountDownLatch(1),
                permissionEntered);
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static Values state(Values owner) {
        return CheckpointValues.object(
                CheckpointValues.get(
                        CheckpointValues.object(CheckpointValues.list(owner, "controls").get(0)),
                        "state"));
    }

    private static Values holds(Values owner) {
        return CheckpointValues.object(
                CheckpointValues.get(
                        CheckpointValues.object(CheckpointValues.get(owner, "evolution")),
                        "holds"));
    }

    private static Values live(Values owner) {
        return CheckpointValues.object(CheckpointValues.list(holds(owner), "active").get(0));
    }

    private static Values resources(Values owner) {
        return CheckpointValues.object(CheckpointValues.get(owner, "resources"));
    }

    private static AttemptEffectCheckpoint.Image effects(Values owner) {
        return AttemptEffectCheckpoint.decode(
                CheckpointValues.object(CheckpointValues.get(owner, "effectHistory")),
                CONFIG.maxRetainedAttemptRecords());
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

    private static void seed(JdbcRunStore store, UUID id, Fixture fixture, Values image) {
        var run =
                new StoredRun(
                        id,
                        0,
                        1,
                        fixture.job().graphReference().orElseThrow(),
                        DurableRunSession.CODEC,
                        Instant.now(),
                        Optional.empty(),
                        RunState.valueOf(CheckpointValues.text(image, "runState")),
                        true,
                        Values.copyOf(
                                Map.of(
                                        "formatVersion",
                                        2,
                                        "execution",
                                        merak.runtime.ExecutionDescriptor.selected(
                                                        merak.runtime.BackendId.AKKA,
                                                        "platform",
                                                        merak.RuntimeTestConfiguration.builder()
                                                                .build()
                                                                .executionProfileCatalog(),
                                                        merak.runtime.ExecutionDescriptor
                                                                .SelectionReason.ENGINE_DEFAULT)
                                                .toValues()
                                                .asMap(),
                                        "owner",
                                        image.asMap(),
                                        "terminal",
                                        List.of())));
        var events =
                CheckpointValues.list(
                                CheckpointValues.object(CheckpointValues.get(image, "journal")),
                                "events")
                        .stream()
                        .map(
                                raw -> {
                                    var event = CheckpointValues.object(raw);
                                    long sequence = CheckpointValues.number(event, "sequence");
                                    return new StoredEvent(
                                            UUID.nameUUIDFromBytes(
                                                    (id + ":" + sequence)
                                                            .getBytes(StandardCharsets.UTF_8)),
                                            id,
                                            sequence,
                                            0,
                                            CheckpointValues.text(event, "kind"),
                                            event);
                                })
                        .toList();
        assertEquals(
                RunStore.WriteResult.APPLIED,
                store.commit(StoreCommit.initial(run, events, Set.of())));
    }

    private static RunStore gate(
            JdbcRunStore store,
            Path directory,
            String phase,
            boolean before,
            CountDownLatch permissionEntered) {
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
                            var data = owner(commit.next());
                            var controls = CheckpointValues.list(data, "controls");
                            boolean selected =
                                    commit.next().ownerEpoch() == 2
                                            && !controls.isEmpty()
                                            && CheckpointValues.text(state(data), "phase")
                                                    .equals(phase);
                            if (selected && phase.equals("AUTHORIZING"))
                                assertTrue(
                                        permissionEntered.await(5, TimeUnit.SECONDS),
                                        "Authorization worker did not enter");
                            if (selected && before) boundary(directory, commit);
                            var result = store.commit(commit);
                            if (selected && !before) {
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                boundary(directory, commit);
                            }
                            return result;
                        });
    }

    private static void boundary(Path directory, StoreCommit commit) throws Exception {
        Files.writeString(
                directory.resolve("boundary.tmp"),
                commit.next().runId() + "\n" + commit.next().revision() + "\n");
        Files.move(
                directory.resolve("boundary.tmp"),
                directory.resolve("boundary"),
                StandardCopyOption.ATOMIC_MOVE);
        new CountDownLatch(1).await();
    }

    private static final class FaultWindow {
        final String phase, outcome;
        final CountDownLatch entered = new CountDownLatch(1),
                release = new CountDownLatch(1),
                finished = new CountDownLatch(1);
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();

        FaultWindow(String phase, String outcome) {
            this.phase = phase;
            this.outcome = outcome;
        }

        RunStore wrap(JdbcRunStore store, CountDownLatch permissionEntered) {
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
                                var data = owner(commit.next());
                                if (commit.next().ownerEpoch() != 2
                                        || CheckpointValues.list(data, "controls").isEmpty()
                                        || !CheckpointValues.text(state(data), "phase")
                                                .equals(phase)
                                        || !candidate.compareAndSet(null, commit))
                                    return store.commit(commit);
                                try {
                                    if (phase.equals("AUTHORIZING"))
                                        assertTrue(
                                                permissionEntered.await(5, TimeUnit.SECONDS),
                                                "Authorization worker did not enter");
                                    RunStore.WriteResult result = null;
                                    if (outcome.equals("timeout_after")) {
                                        result = store.commit(commit);
                                        assertEquals(RunStore.WriteResult.APPLIED, result);
                                    }
                                    entered.countDown();
                                    assertTrue(
                                            release.await(8, TimeUnit.SECONDS),
                                            "Commit window was not released");
                                    if (outcome.equals("before"))
                                        throw new IllegalStateException(
                                                "Injected before revocation commit");
                                    if (result == null) result = store.commit(commit);
                                    if (outcome.equals("after"))
                                        throw new IllegalStateException(
                                                "Injected lost revocation commit response");
                                    return result;
                                } finally {
                                    finished.countDown();
                                }
                            });
        }
    }

    @ParameterizedTest
    @CsvSource({
        "REVOKING,before",
        "REVOKING,after",
        "AUTHORIZING,before",
        "AUTHORIZING,after",
        "REVOKING,timeout_before",
        "REVOKING,timeout_after",
        "AUTHORIZING,timeout_before",
        "AUTHORIZING,timeout_after",
        "REVOKING,cancel",
        "AUTHORIZING,cancel",
        "REVOKING,suspend",
        "AUTHORIZING,suspend",
        "REVOKING,deadline",
        "AUTHORIZING,deadline"
    })
    void uncertainCommitAndLifecycleRacesDoNotReleaseTheOldOrReplacementFactory(
            String phase, String outcome) throws Exception {
        var fixture = fixture(directory, true);
        var id = UUID.randomUUID();
        var job =
                outcome.equals("deadline")
                        ? fixture.job().withTimeout(Duration.ofSeconds(3))
                        : fixture.job();
        var image =
                OwnerCheckpointIntegrationTest.pendingRevocationSeed(
                        id,
                        job,
                        fixture.beforeClaim(),
                        fixture.workerRelease(),
                        fixture.actorStopping(),
                        fixture.actorRelease());
        var window = new FaultWindow(phase, outcome);
        boolean proof = phase.equals("AUTHORIZING"), timeout = outcome.startsWith("timeout");
        try (var database = DriverManager.getConnection(url(directory));
                var store = new JdbcRunStore(source(directory))) {
            store.initialize();
            seed(store, id, fixture, image);
            var observed = window.wrap(store, fixture.permissionEntered());
            var options =
                    timeout
                            ? new DurabilityOptions(
                                    observed,
                                    fixture.graphs(),
                                    2,
                                    32,
                                    64,
                                    128,
                                    Duration.ofSeconds(1))
                            : DurabilityOptions.using(observed, fixture.graphs());
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var admission = engine.resume(id).toCompletableFuture();
                var completion =
                        admission.thenCompose(handle -> handle.completion().toCompletableFuture());
                CompletableFuture<Void> suspended = null;
                try {
                    assertTrue(window.entered.await(5, TimeUnit.SECONDS));
                    assertEquals(List.of(), calls("old.factory"));
                    assertEquals(List.of(), calls("replacement"));
                    assertEquals(proof ? List.of("2") : List.of(), calls("permission"));
                    if (outcome.equals("cancel")) assertTrue(engine.cancel(id));
                    else if (outcome.equals("suspend"))
                        suspended = engine.suspend(id).toCompletableFuture();
                    else if (outcome.equals("deadline")) Thread.sleep(3200);
                    else if (timeout)
                        assertEquals(
                                DurabilityException.Reason.UNKNOWN_COMMIT,
                                assertInstanceOf(
                                                DurabilityException.class,
                                                assertThrows(
                                                                ExecutionException.class,
                                                                () ->
                                                                        completion.get(
                                                                                5,
                                                                                TimeUnit.SECONDS))
                                                        .getCause())
                                        .reason());
                } finally {
                    window.release.countDown();
                }
                assertTrue(window.finished.await(5, TimeUnit.SECONDS));
                if (suspended != null) {
                    suspended.get(5, TimeUnit.SECONDS);
                    assertInstanceOf(
                            RunSuspendedException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () -> completion.get(5, TimeUnit.SECONDS))
                                    .getCause());
                    assertTrue(store.load(id).orElseThrow().suspended());
                } else if (Set.of("cancel", "deadline").contains(outcome)) {
                    assertEquals(
                            outcome.equals("cancel")
                                    ? MerakJobResult.Status.CANCELLED
                                    : MerakJobResult.Status.TIMED_OUT,
                            completion.get(5, TimeUnit.SECONDS).status());
                } else
                    assertEquals(
                            DurabilityException.Reason.UNKNOWN_COMMIT,
                            assertInstanceOf(
                                            DurabilityException.class,
                                            assertThrows(
                                                            ExecutionException.class,
                                                            () ->
                                                                    completion.get(
                                                                            5, TimeUnit.SECONDS))
                                                    .getCause())
                                    .reason());
                assertEquals(List.of(), calls("old.factory"));
                assertEquals(List.of(), calls("replacement"));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.resourceStatistics().admittedNodes() != 0
                                    || engine.resourceStatistics().retainedAttemptRecords() != 0
                                    || engine.resourceStatistics().reservedNodeCells() != 0)
                                Thread.sleep(1);
                        });
            } finally {
                window.release.countDown();
            }
            var saved = store.load(id).orElseThrow();
            journalMatchesOutbox(store, saved);
            if (!Set.of("cancel", "deadline").contains(outcome)) {
                var ready = fixture(directory, false);
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, ready.graphs()))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var result =
                            handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(3, store.load(id).orElseThrow().ownerEpoch());
                    assertEquals(List.of("3"), calls("replacement"));
                    assertEquals(proof ? List.of("2", "3") : List.of("3"), calls("permission"));
                }
            }
            assertEquals(1, calls("planner").size());
            assertEquals(List.of(), calls("old.factory"));
        } finally {
            window.release.countDown();
        }
    }

    @ParameterizedTest
    @CsvSource({"REVOKING,before", "REVOKING,after", "AUTHORIZING,before", "AUTHORIZING,after"})
    void revokedGateAndFrozenPatchSurviveProcessDeathAtBothCommitStages(
            String phase, String boundary) throws Exception {
        var fixture = fixture(directory, false);
        var id = UUID.randomUUID();
        var image =
                OwnerCheckpointIntegrationTest.pendingRevocationSeed(
                        id,
                        fixture.job(),
                        fixture.beforeClaim(),
                        fixture.workerRelease(),
                        fixture.actorStopping(),
                        fixture.actorRelease());
        assertEquals("REVOKING", CheckpointValues.text(state(image), "phase"));
        var originalTarget =
                RevokedDispatchCheckpoint.decode(
                        CheckpointValues.list(live(image), "dispatchPending").get(0));
        var plannerEpoch = List.of(Long.toString(originalTarget.attempt().ownerEpoch()));
        assertFalse(CheckpointValues.flag(originalTarget.local(), "actorStopped"));
        try (var store = new JdbcRunStore(source(directory))) {
            store.initialize();
            seed(store, id, fixture, image);
        }
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                id.toString(),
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
                            return "Missing "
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
            assertEquals(id.toString(), mark.get(0));
            long candidateRevision = Long.parseLong(mark.get(1));
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            boolean proof = phase.equals("AUTHORIZING"),
                    committed = boundary.equals("after"),
                    proofSaved = proof && committed;
            assertEquals(plannerEpoch, calls("planner"));
            assertEquals(List.of(), calls("old.factory"));
            assertEquals(List.of(), calls("replacement"));
            assertEquals(proof ? List.of("2") : List.of(), calls("permission"));
            try (var database = DriverManager.getConnection(url(directory));
                    var store = new JdbcRunStore(source(directory))) {
                store.initialize();
                var saved = store.load(id).orElseThrow();
                var data = owner(saved);
                assertEquals(2, saved.ownerEpoch());
                assertEquals(candidateRevision - (committed ? 0 : 1), saved.revision());
                journalMatchesOutbox(store, saved);
                assertEquals(
                        proofSaved ? "AUTHORIZING" : "REVOKING",
                        CheckpointValues.text(state(data), "phase"));
                assertEquals(
                        CheckpointValues.get(state(image), "dispatch"),
                        CheckpointValues.get(state(data), "dispatch"));
                assertEquals(
                        CheckpointValues.get(state(image), "candidate"),
                        CheckpointValues.get(state(data), "candidate"));
                assertEquals(
                        CheckpointValues.get(live(image), "issueId"),
                        CheckpointValues.get(live(data), "issueId"));
                assertEquals(
                        CheckpointValues.get(live(image), "expiresAt"),
                        CheckpointValues.get(live(data), "expiresAt"));
                assertEquals(
                        CheckpointValues.get(resources(image), "evolution"),
                        CheckpointValues.get(resources(data), "evolution"));
                assertEquals(1, CheckpointValues.number(resources(data), "reservedNodes"));
                var old = effects(data).entries().get(originalTarget.attempt());
                assertNotNull(old);
                assertEquals("REVOKED", old.dispatchState());
                assertEquals(originalTarget.local(), old.local());
                assertEquals(proofSaved ? 2 : 0, old.resolvedEpoch());
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var result =
                            handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(1, handle.topologySnapshots().get("/").revision());
                    var terminal = store.load(id).orElseThrow();
                    assertEquals(3, terminal.ownerEpoch());
                    assertEquals(RunState.SUCCEEDED, terminal.state());
                    journalMatchesOutbox(store, terminal);
                    var retained = effects(owner(terminal)).entries().get(originalTarget.attempt());
                    assertEquals(originalTarget.local(), retained.local());
                    assertEquals(proofSaved ? 2 : 3, retained.resolvedEpoch());
                    assertEquals(plannerEpoch, calls("planner"));
                    assertEquals(List.of(), calls("old.factory"));
                    assertEquals(List.of("3"), calls("replacement"));
                    assertEquals(proof ? List.of("2", "3") : List.of("3"), calls("permission"));
                }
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
        var fixture = fixture(directory, true);
        try (var database = DriverManager.getConnection(url(directory));
                var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        gate(
                                                                store,
                                                                directory,
                                                                args[2],
                                                                args[3].equals("before"),
                                                                fixture.permissionEntered()),
                                                        fixture.graphs()))
                                        .build())) {
            engine.resume(UUID.fromString(args[1])).toCompletableFuture().get(20, TimeUnit.SECONDS);
            new CountDownLatch(1).await();
        }
    }
}
