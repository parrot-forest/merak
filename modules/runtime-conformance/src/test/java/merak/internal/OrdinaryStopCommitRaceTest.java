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
import java.lang.reflect.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

/** 首次公开STOP的原StoreCommit竞争，不以恢复种子替代首次签发。 */
@Timeout(35)
class OrdinaryStopCommitRaceTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.platformBuilder()
                    .workerThreads(2)
                    .queueCapacity(32)
                    .build();

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static Optional<Values> hold(StoredRun run) {
        var evolution = owner(run).get("evolution");
        if (evolution.isEmpty()) return Optional.empty();
        var raw = CheckpointValues.object(evolution.orElseThrow()).get("holds");
        if (raw.isEmpty()) return Optional.empty();
        var holds = CheckpointValues.object(raw.orElseThrow());
        if (CheckpointValues.number(holds, "formatVersion") == 1) return Optional.empty();
        return CheckpointValues.list(holds, "active").stream()
                .map(CheckpointValues::object)
                .findFirst();
    }

    private static final class Window {
        final String phase, outcome;
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(1),
                release = new CountDownLatch(1),
                finished = new CountDownLatch(1);

        Window(String phase, String outcome) {
            this.phase = phase;
            this.outcome = outcome;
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
                                if (!hold(commit.next())
                                                .map(
                                                        live ->
                                                                CheckpointValues.text(
                                                                                live, "stopPhase")
                                                                        .equals(phase))
                                                .orElse(false)
                                        || !candidate.compareAndSet(null, commit))
                                    return store.commit(commit);
                                try {
                                    RunStore.WriteResult result = null;
                                    if (outcome.equals("after")
                                            || outcome.equals("timeout_after")) {
                                        result = store.commit(commit);
                                        assertEquals(RunStore.WriteResult.APPLIED, result);
                                    }
                                    entered.countDown();
                                    assertTrue(
                                            release.await(8, TimeUnit.SECONDS),
                                            "Stop race window not released");
                                    if (outcome.equals("before"))
                                        throw new IllegalStateException(
                                                "Injected first STOP before commit");
                                    if (result == null) result = store.commit(commit);
                                    if (outcome.equals("after"))
                                        throw new IllegalStateException(
                                                "Injected first STOP lost response");
                                    return result;
                                } finally {
                                    finished.countDown();
                                }
                            });
        }
    }

    @ParameterizedTest
    @CsvSource({
        "STOPPING,release,false",
        "STOPPING,before,false",
        "STOPPING,after,false",
        "STOPPING,timeout_before,false",
        "STOPPING,timeout_after,false",
        "STOPPING,cancel,false",
        "STOPPING,suspend,false",
        "STOPPING,ttl,false",
        "STOPPING,deadline,false",
        "STOPPING,deny,false",
        "STOPPING,budget,false",
        "STOPPING,normal,false",
        "STOPPING,release,true",
        "STOPPING,before,true",
        "STOPPING,after,true",
        "STOPPING,timeout_before,true",
        "STOPPING,timeout_after,true",
        "STOPPING,cancel,true",
        "STOPPING,suspend,true",
        "STOPPING,ttl,true",
        "STOPPING,deadline,true",
        "STOPPING,deny,true",
        "STOPPING,budget,true",
        "STOPPING,normal,true",
        "CONFIRMED,cancel,false",
        "CONFIRMED,suspend,false",
        "CONFIRMED,ttl,false",
        "CONFIRMED,deadline,false",
        "CONFIRMED,cancel,true",
        "CONFIRMED,suspend,true",
        "CONFIRMED,ttl,true",
        "CONFIRMED,deadline,true"
    })
    void firstStopCommitRacesPreserveEffectsBudgetsAndLifecycle(
            String phase, String outcome, boolean write) throws Exception {
        var entered = new CompletableFuture<Void>();
        var workerRelease = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var queries = new AtomicInteger();
        var receipts = new AtomicInteger();
        var replacements = new AtomicInteger();
        var permission = new AtomicBoolean(true);
        var sdk = new TaskReference("first.race.sdk", "1");
        var next = new TaskReference("first.race.next", "1");
        var planner = new TaskReference("first.race.planner", "1");
        ExecutionStopRecoveryTaskFactory factory =
                new ExecutionStopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    context.onCancellation(
                                            () -> {
                                                context.control().acknowledgeCancellation();
                                                cancelled.countDown();
                                            });
                                    context.state()
                                            .compareAndSet(
                                                    "first.race.intent",
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS);
                                    entered.complete(null);
                                    while (workerRelease.getCount() != 0)
                                        try {
                                            workerRelease.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                    return CompletableFuture.completedFuture(TaskOutcome.empty());
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(
                                request.attempt().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("first.race.intent")
                                        .data()
                                        .require("attempt", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        assertEquals(0, workerRelease.getCount());
                        return CompletableFuture.completedFuture(
                                StopRecoveryStatus.STOPPED_NO_EFFECT);
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        sdk,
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
                                ignored -> context -> replacements.incrementAndGet());
        var policyBuilder =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(next)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(
                                new GraphEvolutionAuthorization(
                                        new TaskReference("first.race.permission", "1"),
                                        Duration.ofSeconds(5),
                                        Optional.empty(),
                                        request -> permission.get()));
        if (outcome.equals("budget"))
            policyBuilder.limits(
                    GraphEvolutionLimits.defaults().toBuilder()
                            .maxOperationsPerRun(1)
                            .maxValidationAttempts(1)
                            .build());
        var policy = policyBuilder.build();
        var ttl = outcome.equals("ttl") ? Duration.ofSeconds(1) : Duration.ofSeconds(15);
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
                                context ->
                                        entered.thenCompose(
                                                        value ->
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .stopping(
                                                                                                0,
                                                                                                Set
                                                                                                        .of(
                                                                                                                "target"),
                                                                                                ttl)))
                                                .thenApply(
                                                        hold -> {
                                                            receipts.incrementAndGet();
                                                            return TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    GraphEvolutionRequest.patch(
                                                                            "first.race.patch",
                                                                            hold,
                                                                            patch));
                                                        });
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
                                "first.race",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node("target", List.of(), tasks.bind(sdk, Values.empty()))
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                tasks.bind(planner, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var job =
                MerakJob.of("first.race", graph)
                        .withTimeout(
                                outcome.equals("deadline")
                                        ? Duration.ofSeconds(3)
                                        : Duration.ofSeconds(25));
        var source = new JdbcDataSource();
        source.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        var window = new Window(phase, outcome);
        boolean uncertain =
                Set.of("before", "after", "timeout_before", "timeout_after").contains(outcome);
        var workers =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32));
        try (var store = new JdbcRunStore(source)) {
            var options =
                    new DurabilityOptions(
                            window.wrap(store),
                            graphs,
                            2,
                            32,
                            64,
                            128,
                            outcome.startsWith("timeout")
                                    ? Duration.ofSeconds(1)
                                    : Duration.ofSeconds(10));
            UUID id;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder().workerExecutor(workers).build().toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(5, TimeUnit.SECONDS);
                id = handle.id();
                CompletableFuture<Void> suspended = null;
                try {
                    if (phase.equals("CONFIRMED")) {
                        assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                        workerRelease.countDown();
                    }
                    assertTrue(
                            window.entered.await(5, TimeUnit.SECONDS),
                            "First STOP window not reached");
                    assertEquals(0, receipts.get());
                    assertEquals(0, replacements.get());
                    assertEquals(0, queries.get());
                    if (phase.equals("STOPPING"))
                        assertEquals(
                                1,
                                cancelled.getCount(),
                                "Cancellation preceded its durable intent");
                    if (outcome.equals("cancel")) assertTrue(handle.cancel());
                    else if (outcome.equals("suspend"))
                        suspended = engine.suspend(id).toCompletableFuture();
                    else if (outcome.equals("ttl")) {
                        var expires =
                                Instant.parse(
                                        CheckpointValues.text(
                                                hold(window.candidate.get().next()).orElseThrow(),
                                                "expiresAt"));
                        long remaining = Duration.between(Instant.now(), expires).toMillis();
                        if (remaining > 0) Thread.sleep(remaining + 30);
                    } else if (outcome.equals("deadline")) Thread.sleep(3100);
                    else if (outcome.equals("deny")) permission.set(false);
                    else if (outcome.equals("normal")) {
                        workerRelease.countDown();
                        assertTimeoutPreemptively(
                                Duration.ofSeconds(5),
                                () -> {
                                    while (workers.getActiveCount() != 0) Thread.sleep(1);
                                });
                    } else if (outcome.startsWith("timeout"))
                        assertInstanceOf(
                                DurabilityException.class,
                                assertThrows(
                                                ExecutionException.class,
                                                () ->
                                                        handle.completion()
                                                                .toCompletableFuture()
                                                                .get(5, TimeUnit.SECONDS))
                                        .getCause());
                } finally {
                    window.release.countDown();
                }
                assertTrue(window.finished.await(5, TimeUnit.SECONDS));
                if (!outcome.equals("normal")) {
                    assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                    workerRelease.countDown();
                }
                if (suspended != null) {
                    suspended.get(5, TimeUnit.SECONDS);
                    assertInstanceOf(
                            RunSuspendedException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () ->
                                                    handle.completion()
                                                            .toCompletableFuture()
                                                            .get(5, TimeUnit.SECONDS))
                                    .getCause());
                } else if (uncertain)
                    assertInstanceOf(
                            DurabilityException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () ->
                                                    handle.completion()
                                                            .toCompletableFuture()
                                                            .get(5, TimeUnit.SECONDS))
                                    .getCause());
                else {
                    var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    if (outcome.equals("cancel"))
                        assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                    else if (outcome.equals("deadline"))
                        assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
                    else if (outcome.equals("ttl"))
                        assertEquals(MerakJobResult.Status.FAILED, result.status());
                    else if (Set.of("deny", "budget").contains(outcome)
                            || outcome.equals("normal") && write) {
                        assertEquals(MerakJobResult.Status.FAILED, result.status());
                        assertEquals(
                                outcome.equals("deny")
                                        ? GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY
                                        : outcome.equals("budget")
                                                ? GraphEvolutionException.Reason.LIMIT
                                                : GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                    } else assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                }
                boolean succeeds =
                        Set.of("release", "normal").contains(outcome)
                                && !(outcome.equals("normal") && write);
                assertEquals(succeeds ? 1 : 0, replacements.get());
                assertEquals(
                        succeeds || Set.of("deny", "budget").contains(outcome) ? 1 : 0,
                        receipts.get());
                assertEquals(succeeds ? 1 : 0, handle.topologySnapshots().get("/").revision());
                assertEquals(1, calls.get());
                assertEquals(0, queries.get());
            } finally {
                workerRelease.countDown();
                window.release.countDown();
            }
            var saved = store.load(id).orElseThrow();
            if (outcome.equals("suspend")
                    || Set.of("after", "timeout_before", "timeout_after").contains(outcome)) {
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(1, calls.get());
                    assertEquals(1, replacements.get());
                    assertEquals(1, receipts.get());
                    assertEquals(phase.equals("CONFIRMED") ? 0 : 1, queries.get());
                    assertEquals(saved.deadline(), store.load(id).orElseThrow().deadline());
                }
            }
        } finally {
            workerRelease.countDown();
            window.release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
