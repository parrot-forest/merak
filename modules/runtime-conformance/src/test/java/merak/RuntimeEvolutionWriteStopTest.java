package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionWriteStopTest {
    private static final TaskReference WRITE = new TaskReference("write", "1"),
            READ = new TaskReference("read", "1"),
            NEW = new TaskReference("new", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static TaskDescriptor write() {
        return new TaskDescriptor(
                WRITE,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.WRITE,
                TaskDescriptor.Recovery.IDEMPOTENT,
                TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT);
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

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(NEW)
                .allowStopping(true)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static TaskRegistry replacement(AtomicInteger calls) {
        return new TaskRegistry()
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
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(3)
                .maxMaterializedNodes(4)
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
    void explicitlyDeclaredWriteCanBeReplacedOnlyAfterTheSdkConfirmsNoEffectCancellation()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var control = new AtomicReference<AsyncTaskControl>();
        var old = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var tasks =
                replacement(calls)
                        .registerVersion(
                                write(),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    context.onCancellation(cancelled::countDown);
                                                    entered.complete(null);
                                                    return old;
                                                });
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(WRITE, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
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
                                                                                                                                5))))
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
            var handle = engine.submit(MerakJob.of("write.stop", graph));
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            assertFalse(prepared.isDone());
            assertEquals(0, calls.get());
            assertTrue(control.get().acknowledgeCancellation());
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, calls.get());
            assertEquals(PreparedEvolution.StopPhase.CONFIRMED, await(prepared).stopPhase());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(1, topology.revision());
            assertEquals(
                    NodeState.CANCELLED,
                    topology.retired().values().iterator().next().node().state());
            old.complete(TaskOutcome.result(Values.of("answer", -1)));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            released(engine);
        }
    }

    @Test
    void normalWriteCompletionAfterStopRequestNeverBecomesCancellationAcknowledgement()
            throws Exception {
        for (boolean failure : List.of(false, true)) {
            var entered = new CompletableFuture<Void>();
            var cancelled = new CountDownLatch(1);
            var control = new AtomicReference<AsyncTaskControl>();
            var old = new CompletableFuture<TaskOutcome>();
            var calls = new AtomicInteger();
            var tasks =
                    replacement(calls)
                            .registerVersion(
                                    write(),
                                    ignored ->
                                            (AsyncTask)
                                                    context -> {
                                                        control.set(context.control());
                                                        context.onCancellation(
                                                                cancelled::countDown);
                                                        entered.complete(null);
                                                        return old;
                                                    });
            var graph =
                    ActorAgentGraph.builder()
                            .node("target", List.of(), tasks.bind(WRITE, Values.empty()))
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy(tasks),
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
                                                                                                                            .ofMillis(
                                                                                                                                    400))))
                                                                    .thenApply(
                                                                            receipt ->
                                                                                    TaskOutcome
                                                                                            .evolving(
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    GraphEvolutionRequest
                                                                                                            .patch(
                                                                                                                    "replace",
                                                                                                                    receipt,
                                                                                                                    patch()))))
                            .build();
            try (var engine = MerakEngine.createAndStart(config())) {
                var handle = engine.submit(MerakJob.of("write.completed", graph));
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                if (failure)
                    old.completeExceptionally(
                            new IllegalStateException("SDK returned a definitive failure"));
                else old.complete(TaskOutcome.result(Values.empty()));
                assertFalse(control.get().acknowledgeCancellation());
                var result = await(handle.completion());
                assertTrue(result.isFailed());
                assertEquals(
                        GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertEquals(0, calls.get());
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                released(engine);
            }
        }
    }

    @Test
    void completedWriteInAnEarlierPipelineStepRejectsTheWholeBatchBeforeCancellingTheRead()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var pendingRead = new CompletableFuture<TaskOutcome>();
        var cancellations = new AtomicInteger();
        var calls = new AtomicInteger();
        var reason = new CompletableFuture<GraphEvolutionException.Reason>();
        var tasks =
                replacement(calls)
                        .registerVersion(
                                write(),
                                ignored ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of(
                                                                                "committed",
                                                                                true))))
                        .registerVersion(
                                new TaskDescriptor(
                                        READ,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            cancellations::incrementAndGet);
                                                    entered.complete(null);
                                                    return pendingRead;
                                                });
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "target",
                                List.of(),
                                tasks.bind(WRITE, Values.empty()),
                                tasks.bind(READ, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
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
                                                                                                                                5))))
                                                                .handle(
                                                                        (receipt, failure) -> {
                                                                            assertNull(receipt);
                                                                            while (failure
                                                                                    instanceof
                                                                                    CompletionException)
                                                                                failure =
                                                                                        failure
                                                                                                .getCause();
                                                                            reason.complete(
                                                                                    assertInstanceOf(
                                                                                                    GraphEvolutionException
                                                                                                            .class,
                                                                                                    failure)
                                                                                            .reason());
                                                                            return TaskOutcome
                                                                                    .result(
                                                                                            Values
                                                                                                    .empty());
                                                                        }))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("write.history", graph));
            assertEquals(GraphEvolutionException.Reason.STOP_UNSUPPORTED, await(reason));
            assertEquals(0, cancellations.get());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            pendingRead.complete(TaskOutcome.result(Values.empty()));
            var result = await(handle.completion());
            assertTrue(result.isSucceed());
            assertTrue(result.result().get("committed", Boolean.class).get());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    @Test
    void synchronousWriteCannotClaimAnSdkNoEffectProofEvenWhenItsStackHasReturned()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var exit = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var tasks =
                replacement(calls)
                        .registerVersion(
                                write(),
                                ignored ->
                                        context -> {
                                            context.onCancellation(cancelled::countDown);
                                            entered.complete(null);
                                            while (exit.getCount() != 0)
                                                try {
                                                    exit.await();
                                                } catch (InterruptedException ignoredStop) {
                                                }
                                        });
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(WRITE, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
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
                                                                                                                        .ofMillis(
                                                                                                                                400))))
                                                                .thenApply(
                                                                        receipt ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "replace",
                                                                                                                receipt,
                                                                                                                patch()))))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("write.sync", graph));
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            exit.countDown();
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, calls.get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            released(engine);
        } finally {
            exit.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void parentStopIncludesBothPendingAndAlreadyCompletedWriteDescendants(boolean completedWrite)
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var pending = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var cancelled = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var outcome = new CompletableFuture<TaskOutcome>();
        var controller = new TaskReference("control", "1");
        var tasks =
                replacement(calls)
                        .registerVersion(
                                write(),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    if (completedWrite)
                                                        return CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of(
                                                                                "committed",
                                                                                true)));
                                                    control.set(context.control());
                                                    context.onCancellation(cancelled::countDown);
                                                    entered.complete(null);
                                                    return pending;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        READ,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    context.onCancellation(cancelled::countDown);
                                                    entered.complete(null);
                                                    return pending;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        controller,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty())))));
        var childBuilder =
                ActorAgentGraph.builder()
                        .node("write", List.of(), tasks.bind(WRITE, Values.empty()));
        if (completedWrite)
            childBuilder.node("read", List.of("write"), tasks.bind(READ, Values.empty()));
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "target",
                                List.of(),
                                new FanOutDefinition(
                                        "children",
                                        childBuilder.build(),
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                tasks.bind(controller, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return outcome;
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("write.child", graph));
            await(entered);
            var stopping =
                    await(access)
                            .prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0, Set.of("target"), Duration.ofSeconds(5)));
            if (completedWrite) {
                var failure = assertThrows(ExecutionException.class, () -> await(stopping));
                assertEquals(
                        GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                        assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                .reason());
                assertEquals(1, cancelled.getCount());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                pending.complete(TaskOutcome.result(Values.empty()));
                outcome.complete(TaskOutcome.result(Values.empty()));
                assertTrue(await(handle.completion()).isSucceed());
                assertEquals(
                        NodeState.SUCCEEDED,
                        handle.nodeSnapshots().entrySet().stream()
                                .filter(entry -> entry.getKey().endsWith("/write"))
                                .findFirst()
                                .orElseThrow()
                                .getValue()
                                .state());
                assertEquals(0, calls.get());
            } else {
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                assertFalse(stopping.toCompletableFuture().isDone());
                assertTrue(control.get().acknowledgeCancellation());
                outcome.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch("replace", await(stopping), patch())));
                assertTrue(await(handle.completion()).isSucceed());
                assertEquals(1, calls.get());
                pending.complete(TaskOutcome.result(Values.of("late", true)));
            }
            released(engine);
        }
    }

    @Test
    void aCompletedUnknownEffectDescendantCannotDisappearFromTheParentsStopChecks()
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var pending = new CompletableFuture<TaskOutcome>();
        var cancelled = new AtomicInteger();
        var calls = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var outcome = new CompletableFuture<TaskOutcome>();
        var controller = new TaskReference("control", "1");
        var tasks =
                replacement(calls)
                        .registerVersion(
                                new TaskDescriptor(
                                        WRITE,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.UNKNOWN,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of(
                                                                                "unknownCompleted",
                                                                                true))))
                        .registerVersion(
                                new TaskDescriptor(
                                        READ,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                cancelled.incrementAndGet();
                                                                context.acknowledgeCancellation();
                                                            });
                                                    entered.complete(null);
                                                    return pending;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        controller,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty())))));
        var child =
                ActorAgentGraph.builder()
                        .node("unknown", List.of(), tasks.bind(WRITE, Values.empty()))
                        .node("read", List.of("unknown"), tasks.bind(READ, Values.empty()))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "target",
                                List.of(),
                                new FanOutDefinition(
                                        "children",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                tasks.bind(controller, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(tasks),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return outcome;
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.completed.unknown", graph));
            await(entered);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (engine.resourceStatistics().reservedNodeCells() != 2) {
                assertTrue(System.nanoTime() < until);
                Thread.sleep(1);
            }
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            await(access)
                                                    .prepareEvolution(
                                                            PrepareEvolutionRequest.stopping(
                                                                    0,
                                                                    Set.of("target"),
                                                                    Duration.ofSeconds(5)))));
            assertEquals(
                    GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            assertEquals(0, cancelled.get());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            pending.complete(TaskOutcome.result(Values.empty()));
            outcome.complete(TaskOutcome.result(Values.empty()));
            assertTrue(await(handle.completion()).isSucceed());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"completed_write", "completed_read", "pending_write", "pending_read"})
    void stoppingRetriedParentStillIncludesEffectsOfItsEarlierAttemptDescendants(String scenario)
            throws Exception {
        boolean write = scenario.endsWith("write"), pendingSdk = scenario.startsWith("pending");
        var entered = new CountDownLatch(1);
        var releaseFailure = new CountDownLatch(1);
        var sdk = new CompletableFuture<TaskOutcome>();
        var sdkControl = new AtomicReference<AsyncTaskControl>();
        var calls = new AtomicInteger();
        var parents = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var plannerSdk = new CompletableFuture<TaskOutcome>();
        var reference = write ? WRITE : READ;
        var parentRef = new TaskReference("retry.parent", "1");
        var failRef = new TaskReference("retry.fail", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                write
                                        ? write()
                                        : new TaskDescriptor(
                                                READ,
                                                ConfigurationSchema.anyObject(),
                                                TaskDescriptor.Effect.READ_ONLY,
                                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                                merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    sdkControl.set(context.control());
                                                    entered.countDown();
                                                    return pendingSdk
                                                            ? sdk
                                                            : CompletableFuture.completedFuture(
                                                                    TaskOutcome.empty());
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        failRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            if (!releaseFailure.await(5, TimeUnit.SECONDS))
                                                throw new IllegalStateException(
                                                        "Child failure gate expired");
                                            throw new IllegalStateException(
                                                    "Retry parent after child failure");
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        parentRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                if (parents.incrementAndGet() == 1)
                                                    context.requestFanOut(
                                                            new FanOutRequest(
                                                                    "children",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "one",
                                                                                    Values
                                                                                            .empty()))));
                                                else
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "parent.wait",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(10),
                                                                    1024));
                                            }
                                        });
        var child =
                ActorAgentGraph.builder()
                        .node("sdk", List.of(), tasks.bind(reference, Values.empty()))
                        .node("fail", List.of(), tasks.bind(failRef, Values.empty()))
                        .build();
        var definition =
                new FanOutDefinition(
                        "children",
                        child,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var retry =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ofMillis(20),
                                Duration.ofMillis(20),
                                1,
                                0,
                                Duration.ofSeconds(15),
                                Set.of(RetryPolicy.FailureKind.FAILURE)),
                        null);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .expandingNode(
                                "target",
                                List.of(),
                                NodeBindings.none(),
                                retry,
                                NodeControls.defaults(),
                                Map.of("children", definition),
                                tasks.bind(parentRef, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return plannerSdk;
                                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("stop.earlier.retry.descendant", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            if (!pendingSdk) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (handle.nodeSnapshots().values().stream()
                        .noneMatch(
                                node ->
                                        node.identity().nodeId().equals("sdk")
                                                && node.state() == NodeState.SUCCEEDED)) {
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            }
            releaseFailure.countDown();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.nodeSnapshots().get("target").state() != NodeState.WAITING_EVENT) {
                assertTrue(System.nanoTime() < until);
                Thread.sleep(1);
            }
            assertEquals(2, handle.nodeSnapshots().get("target").attemptsStarted());
            assertEquals(2, parents.get());
            assertEquals(1, calls.get());
            var stopping =
                    await(access)
                            .prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0, Set.of("target"), Duration.ofSeconds(5)));
            if (write && !pendingSdk) {
                var failure = assertThrows(ExecutionException.class, () -> await(stopping));
                assertEquals(
                        GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                        assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                .reason());
                assertEquals(NodeState.WAITING_EVENT, handle.nodeSnapshots().get("target").state());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            } else {
                if (pendingSdk) {
                    until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (handle.topologySnapshots().get("/").holds().isEmpty()) {
                        assertTrue(System.nanoTime() < until);
                        Thread.sleep(1);
                    }
                    assertEquals(
                            PreparedEvolution.StopPhase.STOPPING,
                            handle.topologySnapshots()
                                    .get("/")
                                    .holds()
                                    .values()
                                    .iterator()
                                    .next()
                                    .stopPhase());
                    assertThrows(
                            TimeoutException.class,
                            () -> stopping.toCompletableFuture().get(200, TimeUnit.MILLISECONDS));
                    assertTrue(sdkControl.get().acknowledgeCancellation());
                }
                assertEquals(PreparedEvolution.StopPhase.CONFIRMED, await(stopping).stopPhase());
            }
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, await(handle.completion()).status());
            released(engine);
        } finally {
            releaseFailure.countDown();
            sdk.complete(TaskOutcome.empty());
            plannerSdk.complete(TaskOutcome.empty());
        }
    }
}
