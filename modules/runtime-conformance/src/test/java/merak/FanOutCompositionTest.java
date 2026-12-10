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
class FanOutCompositionTest {
    private static FanOutRequest request(int count) {
        var items = new ArrayList<FanOutItem>();
        for (int i = 0; i < count; i++)
            items.add(new FanOutItem("key-" + i, Values.of("n", i + 1)));
        return new FanOutRequest("items", items);
    }

    private static FanOutDefinition definition(
            ActorAgentGraph child, int concurrency, boolean collect) {
        return new FanOutDefinition(
                "items",
                child,
                new FanOutLimits(16, 100, 4, concurrency, 1048576, 1048576),
                collect
                        ? FanOutDefinition.FailurePolicy.COLLECT_ALL
                        : FanOutDefinition.FailurePolicy.FAIL_FAST,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.asyncStatistics().liveOperations() == 0
                                && engine.asyncOperationStatistics().inFlight() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().admittedNodes() == 0);
    }

    @Test
    void parentBranchCommitsAfterFanOutAndChildBranchesKeepTheirOwnInputEdges() throws Exception {
        var child =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "route",
                                List.of(),
                                NodeControls.branch(Map.of("odd", "odd", "even", "even")),
                                () ->
                                        context -> {
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            context.selectBranches(
                                                    Set.of(n % 2 == 0 ? "even" : "odd"));
                                        })
                        .node(
                                "odd",
                                List.of("route"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "n",
                                                        context.parameters()
                                                                .require("n", Integer.class)))
                        .node(
                                "even",
                                List.of("route"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "n",
                                                        context.parameters()
                                                                .require("n", Integer.class)))
                        .controlledNode(
                                "join",
                                List.of("odd", "even"),
                                NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    1,
                                                    context.inputOutcomes().values().stream()
                                                            .filter(
                                                                    input ->
                                                                            input.state()
                                                                                    == NodeState
                                                                                            .SKIPPED)
                                                            .count());
                                            assertEquals(
                                                    context.parameters()
                                                            .require("n", Integer.class),
                                                    context.inheritedResult()
                                                            .require("n", Integer.class));
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .expandingNode(
                                "scatter",
                                List.of(),
                                NodeBindings.none(),
                                NodeExecutionPolicy.defaults(),
                                NodeControls.branch(Map.of("chosen", "sum", "unused", "unused")),
                                Map.of("items", definition(child, 3, false)),
                                () ->
                                        context -> {
                                            context.selectBranches(Set.of("chosen"));
                                            context.requestFanOut(request(7));
                                        })
                        .node(
                                "unused",
                                List.of("scatter"),
                                () -> {
                                    throw new AssertionError("Unselected fan-out successor ran");
                                })
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        FanOutResult.from(context.input("scatter"))
                                                                .items()
                                                                .stream()
                                                                .mapToInt(
                                                                        item ->
                                                                                item.result()
                                                                                        .require(
                                                                                                "n",
                                                                                                Integer
                                                                                                        .class))
                                                                .sum()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("branch_fanout", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(28, result.result().get("answer", Integer.class).get());
            assertEquals(
                    8,
                    handle.nodeSnapshots().values().stream()
                            .filter(node -> node.state() == NodeState.SKIPPED)
                            .count());
            assertEquals(0, handle.nodeSnapshots().get("unused").attemptsStarted());
            released(engine);
        }
    }

    @Test
    void retryInsideEachChildUsesFreshInstancesAndPreservesSiblingIdentity() throws Exception {
        var calls = new ConcurrentHashMap<Integer, AtomicInteger>();
        var task =
                new TaskDescriptor(
                        new TaskReference("retry", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                task,
                                config ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                int n =
                                                        context.parameters()
                                                                .require("n", Integer.class);
                                                if (calls.computeIfAbsent(
                                                                        n,
                                                                        key -> new AtomicInteger())
                                                                .incrementAndGet()
                                                        == 1) {
                                                    context.setResult("bad", 999);
                                                    throw new IllegalStateException("retry child");
                                                }
                                                context.setResult("n", n);
                                            }
                                        });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ofMillis(10),
                                Duration.ofMillis(10),
                                1,
                                0,
                                Duration.ofSeconds(5),
                                Set.of(RetryPolicy.FailureKind.FAILURE)),
                        null);
        var child =
                ActorAgentGraph.builder()
                        .policyNode(
                                "work",
                                List.of(),
                                policy,
                                tasks.bind(task.reference(), Values.empty()))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 3, false),
                                () -> context -> context.requestFanOut(request(3)))
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var result =
                                                    FanOutResult.from(context.input("scatter"));
                                            assertEquals(0, result.failedChildren());
                                            assertTrue(
                                                    result.items().stream()
                                                            .allMatch(
                                                                    item ->
                                                                            item.result()
                                                                                    .get("bad")
                                                                                    .isEmpty()));
                                            context.setResult(
                                                    "answer",
                                                    result.items().stream()
                                                            .mapToInt(
                                                                    item ->
                                                                            item.result()
                                                                                    .require(
                                                                                            "n",
                                                                                            Integer
                                                                                                    .class))
                                                            .sum());
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxRetainedAttemptRecords(8)
                                .build())) {
            var handle = engine.submit(MerakJob.of("child_retry", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(6, result.result().get("answer", Integer.class).get());
            assertTrue(calls.values().stream().allMatch(count -> count.get() == 2));
            assertEquals(
                    3,
                    handle.nodeSnapshots().values().stream()
                            .filter(node -> node.attemptsStarted() == 2)
                            .count());
            released(engine);
        }
    }

    @Test
    void asynchronousChildrenNeverExceedDeclaredWindowAcrossNineItems() throws Exception {
        var stages = new ArrayList<CompletableFuture<TaskOutcome>>();
        for (int i = 0; i < 9; i++) stages.add(new CompletableFuture<>());
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        var entered = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    int n =
                                                            context.parameters()
                                                                    .require("n", Integer.class);
                                                    peak.accumulateAndGet(
                                                            active.incrementAndGet(), Math::max);
                                                    entered.incrementAndGet();
                                                    return stages.get(n - 1)
                                                            .whenComplete(
                                                                    (result, failure) ->
                                                                            active
                                                                                    .decrementAndGet());
                                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 2, false),
                                () -> context -> context.requestFanOut(request(9)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            var handle = engine.submit(MerakJob.of("window", graph));
            eventually(() -> entered.get() == 2);
            for (int i = 0; i < 9; i++) {
                int expected = Math.min(9, i + 2);
                eventually(() -> entered.get() == expected);
                assertTrue(active.get() <= 2);
                stages.get(i).complete(TaskOutcome.result(Values.of("n", i + 1)));
            }
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(2, peak.get());
            assertEquals(
                    9, handle.fanOutSnapshots().values().iterator().next().completedChildren());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void childAttemptTimeoutObeysCollectAllAndLeavesExternalQuotaUntilConfirmation(boolean collect)
            throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var cancelled = new CountDownLatch(1);
        var child =
                ActorAgentGraph.builder()
                        .policyNode(
                                "work",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(250),
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(cancelled::countDown);
                                                    return context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    == 1
                                                            ? pending
                                                            : CompletableFuture.completedFuture(
                                                                    TaskOutcome.result(
                                                                            Values.of("n", 42)));
                                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 1, collect),
                                () -> context -> context.requestFanOut(request(2)))
                        .node(
                                "inspect",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var result =
                                                    FanOutResult.from(context.input("scatter"));
                                            assertEquals(1, result.failedChildren());
                                            assertEquals(
                                                    NodeState.FAILED,
                                                    result.items().get(0).state());
                                            context.setResult(
                                                    "answer",
                                                    result.items()
                                                            .get(1)
                                                            .result()
                                                            .require("n", Integer.class));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("child_timeout", graph));
            var result = handle.await();
            if (collect) {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
            } else assertInstanceOf(AttemptTimeoutException.class, result.cause());
            assertTrue(cancelled.await(3, TimeUnit.SECONDS));
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            var snapshots = handle.nodeSnapshots();
            pending.complete(TaskOutcome.result(Values.of("bad", 999)));
            released(engine);
            assertEquals(snapshots, handle.nodeSnapshots());
        }
    }

    @Test
    void
            cancellationAndChildCompletionRaceHasOneTerminalAndNoRetainedResourcesAcrossTwentyFourRuns()
                    throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            for (int i = 0; i < 24; i++) {
                var pending = new CompletableFuture<TaskOutcome>();
                var entered = new CountDownLatch(1);
                var child =
                        ActorAgentGraph.builder()
                                .node(
                                        "work",
                                        List.of(),
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            entered.countDown();
                                                            return pending;
                                                        })
                                .build();
                var graph =
                        ActorAgentGraph.builder()
                                .fanOutNode(
                                        "scatter",
                                        List.of(),
                                        definition(child, 1, false),
                                        () -> context -> context.requestFanOut(request(1)))
                                .build();
                var handle = engine.submit(MerakJob.of("race", graph));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                var gate = new CountDownLatch(1);
                var cancel =
                        pool.submit(
                                () -> {
                                    gate.await();
                                    return handle.cancel();
                                });
                var complete =
                        pool.submit(
                                () -> {
                                    gate.await();
                                    return pending.complete(TaskOutcome.result(Values.of("n", 42)));
                                });
                gate.countDown();
                cancel.get();
                complete.get();
                var result = handle.await();
                assertTrue(
                        result.status() == MerakJobResult.Status.CANCELLED
                                || result.status() == MerakJobResult.Status.SUCCEEDED);
                released(engine);
                var snapshots = handle.nodeSnapshots();
                assertTrue(snapshots.values().stream().allMatch(node -> node.state().terminal()));
                assertSame(result, handle.await());
                assertEquals(snapshots, handle.nodeSnapshots());
                assertTrue(
                        handle.fanOutSnapshots().values().stream()
                                .allMatch(batch -> batch.activeChildren() == 0));
                assertEquals(
                        1,
                        handle.events().events().stream()
                                .filter(
                                        event ->
                                                event.kind() == RunEvent.Kind.RUN_STATE
                                                        && (event.state().equals("SUCCEEDED")
                                                                || event.state()
                                                                        .equals("CANCELLED")))
                                .count());
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
