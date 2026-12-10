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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class DynamicRuntimeBoundaryTest {
    private static void eventually(BooleanSupplier predicate) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!predicate.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.asyncStatistics().liveOperations() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().materializedNodeCells() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().waitingRuns() == 0);
        assertEquals(
                engine.resourceStatistics().materializationGrants(),
                engine.resourceStatistics().materializationReleases());
    }

    private static FanOutRequest items(int count) {
        var result = new ArrayList<FanOutItem>();
        for (int i = 1; i <= count; i++) result.add(new FanOutItem("key-" + i, Values.of("n", i)));
        return new FanOutRequest("items", result);
    }

    private static FanOutDefinition definition(ActorAgentGraph child) {
        return new FanOutDefinition(
                "items",
                child,
                FanOutLimits.defaults(),
                FanOutDefinition.FailurePolicy.FAIL_FAST,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

    @Test
    void anotherDynamicRunGetsTheSharedActorPermitBeforeTheWideRunCanDrainItsChildren()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var order = Collections.synchronizedList(new ArrayList<String>());
        var started = new AtomicInteger();
        var children =
                ActorAgentGraph.builder()
                        .node(
                                "child",
                                List.of(),
                                () ->
                                        context -> {
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            order.add("child-" + n);
                                            if (started.incrementAndGet() == 1) {
                                                entered.countDown();
                                                release.await();
                                            }
                                        })
                        .build();
        var wide =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(children),
                                () -> context -> context.requestFanOut(items(9)))
                        .build();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "round",
                                List.of(),
                                () ->
                                        context ->
                                                LoopStep.finish(Values.empty(), Values.empty())
                                                        .toValues()
                                                        .asMap()
                                                        .forEach(context::setResult))
                        .build();
        var other =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context -> {
                                            order.add("other-parent");
                                            context.requestLoop(
                                                    new LoopRequest(
                                                            "rounds",
                                                            Values.empty(),
                                                            java.util.Optional.empty()));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(1)
                                .build())) {
            var first = engine.submit(MerakJob.of("wide", wide));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var second = engine.submit(MerakJob.of("other", other));
            try {
                eventually(() -> engine.resourceStatistics().waitingRuns() == 2);
            } catch (AssertionError timeout) {
                throw new AssertionError(
                        "resources="
                                + engine.resourceStatistics()
                                + " first="
                                + first.nodeSnapshots()
                                + " second="
                                + second.nodeSnapshots(),
                        timeout);
            }
            assertEquals(0, second.nodeSnapshots().get("loop").attemptsStarted());
            release.countDown();
            assertTrue(first.await().isSucceed());
            assertTrue(second.await().isSucceed());
            assertTrue(order.indexOf("other-parent") < 9, order.toString());
            assertEquals(9, started.get());
            released(engine);
        } finally {
            release.countDown();
        }
    }

    @Test
    void expansionCannotBorrowAnotherRunsCumulativeNodeQuotaAndRejectedFactoriesNeverRun()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var children = new AtomicInteger();
        var holding =
                ActorAgentGraph.builder()
                        .node(
                                "hold",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            release.await();
                                        })
                        .node("two", List.of("hold"), () -> context -> {})
                        .node("three", List.of("two"), () -> context -> {})
                        .build();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "child",
                                List.of(),
                                () -> {
                                    children.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child),
                                () -> context -> context.requestFanOut(items(3)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(2)
                                .maxNodesPerRun(10)
                                .maxAdmittedNodes(5)
                                .build())) {
            var holder = engine.submit(MerakJob.of("holding", holding));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var failed = engine.submit(MerakJob.of("quota", graph)).await();
            assertInstanceOf(RejectedExecutionException.class, failed.cause());
            assertEquals(0, children.get());
            assertEquals(3, engine.resourceStatistics().admittedNodes());
            release.countDown();
            assertTrue(holder.await().isSucceed());
            released(engine);
            assertTrue(engine.submit(MerakJob.of("reused", graph)).await().isSucceed());
            assertEquals(3, children.get());
            released(engine);
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeFencesNestedAsyncScopesAndChildRetryTimersAndPreservesBorrowedPools(boolean borrowed)
            throws Exception {
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8));
        var compilers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8));
        var entered = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var posted = new AtomicInteger();
        var retryCalls = new AtomicInteger();
        var pending = new CompletableFuture<TaskOutcome>();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "external",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                context.onCancellation(
                                                        () -> {
                                                            context.acknowledgeCancellation();
                                                            cancelled.countDown();
                                                        });
                                                entered.countDown();
                                                return pending;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                assertTrue(context.isCancelled());
                                                posted.incrementAndGet();
                                            }
                                        })
                        .build();
        var body =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(leaf),
                                () -> context -> context.requestFanOut(items(1)))
                        .build();
        var looping =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty())))
                        .build();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("retry", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context)
                                                    throws Exception {
                                                retryCalls.incrementAndGet();
                                                throw new RetryableTaskException("retry");
                                            }
                                        });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ofMinutes(1),
                                Duration.ofMinutes(1),
                                1,
                                0,
                                Duration.ofMinutes(2),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                        null);
        var retryChild =
                ActorAgentGraph.builder()
                        .policyNode(
                                "retry",
                                List.of(),
                                policy,
                                registry.bind(descriptor.reference(), Values.empty()))
                        .build();
        var retry =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(retryChild),
                                () -> context -> context.requestFanOut(items(1)))
                        .build();
        var configuration =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .queueCapacity(8)
                        .compilerThreads(1)
                        .compilerQueueCapacity(8)
                        .maxMaterializedNodes(2)
                        .closeTimeoutMillis(3000);
        if (borrowed) configuration.workerExecutor(workers).compilerExecutor(compilers);
        MerakEngine engine = null;
        try {
            engine = MerakEngine.createAndStart(configuration.build());
            var first = engine.submit(MerakJob.of("looping", looping));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var second =
                    engine.submit(MerakJob.of("backoff", retry).withTimeout(Duration.ofMinutes(3)));
            eventually(
                    () ->
                            second.nodeSnapshots().values().stream()
                                    .anyMatch(node -> node.state() == NodeState.RETRY_WAIT));
            var activeEngine = engine;
            assertTimeoutPreemptively(Duration.ofSeconds(5), activeEngine::close);
            assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
            assertEquals(MerakJobResult.Status.CANCELLED, second.await().status());
            assertTrue(cancelled.await(3, TimeUnit.SECONDS));
            assertEquals(1, posted.get());
            assertEquals(1, retryCalls.get());
            released(engine);
            assertTrue(
                    first.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            assertTrue(
                    second.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            assertEquals(
                    LoopSnapshot.Phase.CANCELLED,
                    first.loopSnapshots().values().iterator().next().phase());
            var nodes = first.nodeSnapshots();
            var loops = first.loopSnapshots();
            var events = first.events();
            pending.complete(TaskOutcome.result(Values.of("late", 999)));
            assertEquals(nodes, first.nodeSnapshots());
            assertEquals(loops, first.loopSnapshots());
            assertEquals(events, first.events());
            assertEquals(1, retryCalls.get());
            engine.close();
            if (borrowed) {
                assertFalse(workers.isShutdown());
                assertFalse(compilers.isShutdown());
                assertEquals(42, workers.submit(() -> 42).get(3, TimeUnit.SECONDS));
                assertEquals(43, compilers.submit(() -> 43).get(3, TimeUnit.SECONDS));
            }
        } finally {
            if (engine != null) engine.close();
            pending.complete(TaskOutcome.empty());
            workers.shutdownNow();
            compilers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compilers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void explicitlyHandledChildFailureMayContinueTheLoopWithoutPublishingFailedValues()
            throws Exception {
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            if (context.parameters().require("n", Integer.class)
                                                    == 0) {
                                                context.setResult("private", 999);
                                                throw new IllegalStateException("handled");
                                            }
                                            context.setResult("value", 42);
                                        })
                        .controlledNode(
                                "step",
                                List.of("work"),
                                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("work")),
                                () ->
                                        context -> {
                                            assertTrue(
                                                    context.inheritedResult()
                                                            .get("private")
                                                            .isEmpty());
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            var step =
                                                    n == 0
                                                            ? LoopStep.next(Values.of("n", 1))
                                                            : LoopStep.finish(
                                                                    Values.of("n", 2),
                                                                    Values.of(
                                                                            "answer",
                                                                            context.inheritedResult()
                                                                                    .require(
                                                                                            "value",
                                                                                            Integer
                                                                                                    .class)));
                                            step.toValues().asMap().forEach(context::setResult);
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("n", 0),
                                                                java.util.Optional.empty())))
                        .node(
                                "answer",
                                List.of("loop"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        LoopResult.from(context.input("loop"))
                                                                .output()
                                                                .require("answer", Integer.class)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("handled_loop", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("private").isEmpty());
            assertEquals(
                    1,
                    handle.nodeSnapshots().values().stream()
                            .filter(node -> node.state() == NodeState.FAILED)
                            .count());
            released(engine);
        }
    }
}
