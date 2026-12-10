package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.lang.ref.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionStopTest {
    private static final TaskReference OLD = new TaskReference("old", "1"),
            NEW = new TaskReference("new", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(6, TimeUnit.SECONDS);
    }

    private static GraphPatch patch() {
        return GraphPatch.builder()
                .replaceNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "target",
                                        "dependsOn",
                                        List.of("planner"),
                                        "tasks",
                                        List.of(Map.of("type", "new", "version", "1")))))
                .build();
    }

    private record Fixture(
            ActorAgentGraph graph,
            CompletableFuture<PreparedEvolution> prepared,
            CompletableFuture<Void> entered,
            CountDownLatch cancellation,
            AtomicReference<AsyncTaskControl> control,
            CompletableFuture<TaskOutcome> oldStage,
            AtomicInteger newCalls) {}

    private static Fixture fixture(
            TaskDescriptor.Effect effect, boolean enabled, Duration ttl, boolean acknowledge) {
        var prepared = new CompletableFuture<PreparedEvolution>();
        var entered = new CompletableFuture<Void>();
        var cancellation = new CountDownLatch(1);
        var control = new AtomicReference<AsyncTaskControl>();
        var oldStage = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    context.onCancellation(
                                                            () -> {
                                                                if (acknowledge)
                                                                    context
                                                                            .acknowledgeCancellation();
                                                                cancellation.countDown();
                                                            });
                                                    entered.complete(null);
                                                    return oldStage;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(enabled)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        entered.thenCompose(
                                                                        ignored ->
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
                                                                        receipt -> {
                                                                            prepared.complete(
                                                                                    receipt);
                                                                            return TaskOutcome
                                                                                    .evolving(
                                                                                            Values
                                                                                                    .empty(),
                                                                                            Values
                                                                                                    .empty(),
                                                                                            GraphEvolutionRequest
                                                                                                    .patch(
                                                                                                            "replacement",
                                                                                                            receipt,
                                                                                                            patch()));
                                                                        }))
                        .build();
        return new Fixture(graph, prepared, entered, cancellation, control, oldStage, calls);
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(2)
                .maxMaterializedNodes(3)
                .build();
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.resourceStatistics().admittedNodes() != 0) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(1);
        }
    }

    @Test
    void runningAsyncTargetIsReplacedOnlyAfterSdkStopAcknowledgementAndActorRelease()
            throws Exception {
        var f = fixture(TaskDescriptor.Effect.READ_ONLY, true, Duration.ofSeconds(10), false);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.async", f.graph()));
            await(f.entered());
            assertTrue(f.cancellation().await(5, TimeUnit.SECONDS));
            assertFalse(f.prepared().isDone());
            assertEquals(0, f.newCalls().get());
            var before = handle.topologySnapshots().get("/");
            assertEquals(0, before.revision());
            assertEquals(
                    PreparedEvolution.StopPhase.STOPPING,
                    before.holds().values().iterator().next().stopPhase());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            assertTrue(f.control().get().acknowledgeCancellation());
            var prepared = await(f.prepared());
            assertEquals(PreparedEvolution.StopPhase.CONFIRMED, prepared.stopPhase());
            assertEquals(NodeState.CANCELLED, prepared.members().get("target").node().state());
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, f.newCalls().get());
            var after = handle.topologySnapshots().get("/");
            assertEquals(1, after.revision());
            assertEquals(1, after.active().get("target").node().identity().generation());
            var retired = after.retired().values().iterator().next().node();
            assertEquals(NodeState.CANCELLED, retired.state());
            assertEquals(AttemptState.CANCELLED, retired.latestAttempt().orElseThrow().state());
            f.oldStage().complete(TaskOutcome.result(Values.of("answer", -1)));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            released(engine);
        }
    }

    @Test
    void immediateSdkAcknowledgementAlsoWaitsForTheOldWorkerStackToUnwind() throws Exception {
        var f = fixture(TaskDescriptor.Effect.PURE, true, Duration.ofSeconds(10), true);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.immediate", f.graph()));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, f.newCalls().get());
            released(engine);
        }
    }

    @Test
    void defaultDisabledAndWriteOrUnknownEffectTargetsAreRejectedWithoutPreparingAStopLease()
            throws Exception {
        for (var scenario :
                List.of(
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Effect.UNKNOWN)) {
            var f =
                    fixture(
                            scenario,
                            scenario != TaskDescriptor.Effect.PURE,
                            Duration.ofSeconds(10),
                            true);
            try (var engine = MerakEngine.createAndStart(config())) {
                var handle = engine.submit(MerakJob.of("stop.denied", f.graph()));
                var result = await(handle.completion());
                assertTrue(result.isFailed());
                var reason =
                        scenario == TaskDescriptor.Effect.PURE
                                ? GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY
                                : GraphEvolutionException.Reason.STOP_UNSUPPORTED;
                assertEquals(
                        reason,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                assertEquals(0, f.newCalls().get());
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                released(engine);
            }
        }
    }

    @Test
    void anUnacknowledgedExternalOperationExpiresWithoutInstallingANewGeneration()
            throws Exception {
        var f = fixture(TaskDescriptor.Effect.READ_ONLY, true, Duration.ofMillis(200), false);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.unconfirmed", f.graph()));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertFalse(f.prepared().isDone());
            assertEquals(0, f.newCalls().get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            f.control().get().acknowledgeCancellation();
            f.oldStage().complete(TaskOutcome.result(Values.of("late", 1)));
            released(engine);
            assertEquals(0, f.newCalls().get());
        }
    }

    @Test
    void anInterruptedButStillExecutingSynchronousTaskCannotBeReplacedUntilItReturns()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancellation = new CountDownLatch(1);
        var allowExit = new CountDownLatch(1);
        var exited = new AtomicBoolean();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            context.onCancellation(cancellation::countDown);
                                            entered.complete(null);
                                            try {
                                                while (allowExit.getCount() != 0)
                                                    try {
                                                        allowExit.await();
                                                    } catch (InterruptedException ignoredStop) {
                                                    }
                                            } finally {
                                                exited.set(true);
                                            }
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            assertTrue(exited.get());
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        entered.thenCompose(
                                                                        ignored ->
                                                                                context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .stopping(
                                                                                                                0,
                                                                                                                Set
                                                                                                                        .of(
                                                                                                                                "target"),
                                                                                                                Duration
                                                                                                                        .ofSeconds(
                                                                                                                                10))))
                                                                .thenApply(
                                                                        receipt -> {
                                                                            prepared.complete(
                                                                                    receipt);
                                                                            return TaskOutcome
                                                                                    .evolving(
                                                                                            Values
                                                                                                    .empty(),
                                                                                            Values
                                                                                                    .empty(),
                                                                                            GraphEvolutionRequest
                                                                                                    .patch(
                                                                                                            "replace",
                                                                                                            receipt,
                                                                                                            patch()));
                                                                        }))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.worker", graph));
            assertTrue(cancellation.await(5, TimeUnit.SECONDS));
            assertFalse(prepared.isDone());
            assertFalse(exited.get());
            assertEquals(0, calls.get());
            allowExit.countDown();
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertTrue(exited.get());
            assertEquals(1, calls.get());
            released(engine);
        } finally {
            allowExit.countDown();
        }
    }

    @Test
    void cancellingTheSdkFutureDoesNotAcknowledgeCancellationOrPermitReplacement()
            throws Exception {
        var f = fixture(TaskDescriptor.Effect.PURE, true, Duration.ofMillis(250), false);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.future.cancel", f.graph()));
            assertTrue(f.cancellation().await(5, TimeUnit.SECONDS));
            f.oldStage().cancel(true);
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, f.newCalls().get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            f.control().get().acknowledgeCancellation();
            released(engine);
        }
    }

    @Test
    void globalCancellationWhileWaitingForStopProofCannotBeResurrectedByALateAcknowledgement()
            throws Exception {
        var f = fixture(TaskDescriptor.Effect.PURE, true, Duration.ofSeconds(10), false);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.run.cancel", f.graph()));
            assertTrue(f.cancellation().await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, await(handle.completion()).status());
            f.control().get().acknowledgeCancellation();
            f.oldStage().complete(TaskOutcome.result(Values.of("late", 1)));
            released(engine);
            assertEquals(0, f.newCalls().get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
        }
    }

    @Test
    void mixedEffectBatchesRejectAllTargetsBeforeCancellingAnyOfThem() throws Exception {
        var entered = new CountDownLatch(2);
        var cancelled = new AtomicInteger();
        var pure = new CompletableFuture<TaskOutcome>();
        var write = new CompletableFuture<TaskOutcome>();
        var rejected = new CompletableFuture<GraphEvolutionException.Reason>();
        var writeRef = new TaskReference("write", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            cancelled::incrementAndGet);
                                                    entered.countDown();
                                                    return pure;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        writeRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            cancelled::incrementAndGet);
                                                    entered.countDown();
                                                    return write;
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("pure", List.of(), tasks.bind(OLD, Values.empty()))
                        .node("write", List.of(), tasks.bind(writeRef, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                                                    return context.evolution()
                                                            .prepareEvolution(
                                                                    PrepareEvolutionRequest
                                                                            .stopping(
                                                                                    0,
                                                                                    Set.of(
                                                                                            "pure",
                                                                                            "write"),
                                                                                    Duration
                                                                                            .ofSeconds(
                                                                                                    10)))
                                                            .handle(
                                                                    (receipt, failure) -> {
                                                                        assertNull(receipt);
                                                                        while (failure
                                                                                instanceof
                                                                                CompletionException)
                                                                            failure =
                                                                                    failure
                                                                                            .getCause();
                                                                        rejected.complete(
                                                                                assertInstanceOf(
                                                                                                GraphEvolutionException
                                                                                                        .class,
                                                                                                failure)
                                                                                        .reason());
                                                                        return TaskOutcome.result(
                                                                                Values.empty());
                                                                    });
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.atomic.denial", graph));
            assertEquals(GraphEvolutionException.Reason.STOP_UNSUPPORTED, await(rejected));
            assertEquals(0, cancelled.get());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            pure.complete(TaskOutcome.result(Values.empty()));
            write.complete(TaskOutcome.result(Values.empty()));
            assertTrue(await(handle.completion()).isSucceed());
            assertEquals(0, cancelled.get());
            released(engine);
        }
    }

    @Test
    void aForgedConfirmedReceiptCannotUpgradeTheOwnersStillStoppingLease() throws Exception {
        var entered = new CompletableFuture<Void>();
        var control = new AtomicReference<AsyncTaskControl>();
        var requested = new CountDownLatch(1);
        var model = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    context.onCancellation(requested::countDown);
                                                    entered.complete(null);
                                                    return new CompletableFuture<>();
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> calls.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    entered.thenRun(
                                                            () ->
                                                                    context.evolution()
                                                                            .prepareEvolution(
                                                                                    PrepareEvolutionRequest
                                                                                            .stopping(
                                                                                                    0,
                                                                                                    Set
                                                                                                            .of(
                                                                                                                    "target"),
                                                                                                    Duration
                                                                                                            .ofSeconds(
                                                                                                                    10))));
                                                    return model;
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.forged", graph));
            assertTrue(requested.await(5, TimeUnit.SECONDS));
            var snapshot = await(await(access).snapshot());
            var pending = snapshot.holds().values().iterator().next();
            var forged =
                    new PreparedEvolution(
                            pending.leaseId(),
                            pending.owner(),
                            pending.topologyRevision(),
                            pending.expiresAt(),
                            pending.members(),
                            pending.region(),
                            PreparedEvolution.StopPhase.CONFIRMED,
                            pending.stoppedAttempts());
            model.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("forged", forged, patch())));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, calls.get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            control.get().acknowledgeCancellation();
            released(engine);
        }
    }

    private record Retained(
            JobHandle handle,
            CompletableFuture<TaskOutcome> stage,
            PreparedEvolution prepared,
            WeakReference<Object> payload) {}

    @Test
    void sdkAcknowledgementCannotBypassAnExecuteAsyncMethodWhichHasNotReturned() throws Exception {
        var entered = new CompletableFuture<Void>();
        var acknowledged = new CountDownLatch(1);
        var gate = new CountDownLatch(1);
        var returned = new AtomicBoolean();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                context.acknowledgeCancellation();
                                                                acknowledged.countDown();
                                                            });
                                                    entered.complete(null);
                                                    while (gate.getCount() != 0)
                                                        try {
                                                            gate.await();
                                                        } catch (InterruptedException ignoredStop) {
                                                        }
                                                    returned.set(true);
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.result(Values.empty()));
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            assertTrue(returned.get());
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        entered.thenCompose(
                                                                        ignored ->
                                                                                context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .stopping(
                                                                                                                0,
                                                                                                                Set
                                                                                                                        .of(
                                                                                                                                "target"),
                                                                                                                Duration
                                                                                                                        .ofSeconds(
                                                                                                                                10))))
                                                                .thenApply(
                                                                        receipt -> {
                                                                            prepared.complete(
                                                                                    receipt);
                                                                            return TaskOutcome
                                                                                    .evolving(
                                                                                            Values
                                                                                                    .empty(),
                                                                                            Values
                                                                                                    .empty(),
                                                                                            GraphEvolutionRequest
                                                                                                    .patch(
                                                                                                            "replace",
                                                                                                            receipt,
                                                                                                            patch()));
                                                                        }))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.sdk.stack", graph));
            assertTrue(acknowledged.await(5, TimeUnit.SECONDS));
            assertFalse(returned.get());
            assertFalse(prepared.isDone());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            gate.countDown();
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            released(engine);
        } finally {
            gate.countDown();
        }
    }

    @Test
    void retainingTheStoppedSdkStageAndReceiptDoesNotRetainFactoriesOrTheRuntime()
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        var retained = completedStop(queue);
        for (int i = 0; i < 35 && retained.payload().get() != null; i++) {
            System.gc();
            queue.remove(100);
        }
        assertNull(retained.payload().get(), "Stop proof or receipt retained a factory");
        assertEquals(PreparedEvolution.StopPhase.CONFIRMED, retained.prepared().stopPhase());
        assertTrue(retained.handle().topologySnapshots().get("/").holds().isEmpty());
        retained.stage().complete(TaskOutcome.result(Values.of("late", -1)));
        assertEquals(42, retained.handle().await().result().get("answer", Integer.class).get());
    }

    private static Retained completedStop(ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
        var entered = new CompletableFuture<Void>();
        var pending = new CompletableFuture<TaskOutcome>();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    assertNotNull(payload);
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    entered.complete(null);
                                                    return pending;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            assertNotNull(payload);
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    assertNotNull(payload);
                                                    return entered.thenCompose(
                                                                    ignored ->
                                                                            context.evolution()
                                                                                    .prepareEvolution(
                                                                                            PrepareEvolutionRequest
                                                                                                    .stopping(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "target"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            10))))
                                                            .thenApply(
                                                                    receipt -> {
                                                                        prepared.complete(receipt);
                                                                        return TaskOutcome.evolving(
                                                                                Values.empty(),
                                                                                Values.empty(),
                                                                                GraphEvolutionRequest
                                                                                        .patch(
                                                                                                "replace",
                                                                                                receipt,
                                                                                                patch()));
                                                                    });
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.retention", graph));
            assertTrue(await(handle.completion()).isSucceed());
            released(engine);
            return new Retained(
                    handle, pending, await(prepared), new WeakReference<>(payload, queue));
        }
    }
}
