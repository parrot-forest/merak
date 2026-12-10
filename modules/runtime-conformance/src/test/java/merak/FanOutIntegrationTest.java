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

@Timeout(25)
class FanOutIntegrationTest {
    private static FanOutRequest request(int count) {
        var items = new ArrayList<FanOutItem>();
        for (int i = 0; i < count; i++)
            items.add(new FanOutItem("key-" + i, Values.of("n", i + 1)));
        return new FanOutRequest("children", items);
    }

    private static FanOutDefinition definition(
            ActorAgentGraph child, int concurrency, FanOutDefinition.FailurePolicy policy) {
        return new FanOutDefinition(
                "children",
                child,
                new FanOutLimits(32, 100, 4, concurrency, 1048576, 1048576),
                policy,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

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
                        engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.asyncStatistics().liveOperations() == 0);
        assertEquals(0, engine.resourceStatistics().reservedNodeCells());
        assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
        assertEquals(0, engine.resourceStatistics().admittedNodes());
        assertEquals(0, engine.activeJobCount());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, 8, 9})
    void dynamicallyCreatedChildGraphsFinishWithOneWorkerAndOneActorPermit(int count)
            throws Exception {
        var calls = new AtomicInteger();
        var posts = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            context.setOutput("n", n);
                                            context.setResult("double", 2 * n);
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 3, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                assertEquals(
                                                        Set.of("children"),
                                                        context.allowedFanOuts());
                                                context.requestFanOut(request(count));
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        })
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var expanded =
                                                    FanOutResult.from(context.input("scatter"));
                                            assertEquals(count, expanded.items().size());
                                            assertEquals(0, expanded.failedChildren());
                                            for (int i = 0; i < count; i++) {
                                                assertEquals(i, expanded.items().get(i).index());
                                                assertEquals(
                                                        "key-" + i, expanded.items().get(i).key());
                                            }
                                            context.setResult(
                                                    "answer",
                                                    expanded.items().stream()
                                                            .mapToInt(
                                                                    item ->
                                                                            item.result()
                                                                                    .require(
                                                                                            "double",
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
                                .maxNodesPerRun(count + 2)
                                .maxRetainedAttemptRecords(count + 2)
                                .build())) {
            var handle =
                    engine.submit(MerakJob.of("fanout", graph).withTimeout(Duration.ofSeconds(10)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(count * (count + 1), result.result().get("answer", Integer.class).get());
            assertEquals(count, calls.get());
            assertEquals(1, posts.get());
            assertEquals(count + 2, handle.nodeSnapshots().size());
            var batch = handle.fanOutSnapshots().values().iterator().next();
            assertEquals(count, batch.expectedChildren());
            assertTrue(batch.sealed());
            assertEquals(count, batch.completedChildren());
            assertEquals(0, batch.activeChildren());
            assertEquals(FanOutSnapshot.Phase.COMPLETED, batch.phase());
            assertThrows(
                    UnsupportedOperationException.class, () -> handle.fanOutSnapshots().clear());
            assertEquals(2, handle.plan().orElseThrow().nodes().size());
            assertEquals(count + 2, handle.identitySnapshot().orElseThrow().acceptedCompletions());
            for (var snapshot : handle.nodeSnapshots().values()) {
                assertEquals(NodeState.SUCCEEDED, snapshot.state());
                assertEquals(handle.id(), snapshot.identity().runId());
                assertEquals(1, snapshot.attemptsStarted());
                assertFalse(snapshot.identity().path().contains("key-"));
            }
            assertEquals(
                    1,
                    handle.events().events().stream()
                            .filter(
                                    event ->
                                            event.node()
                                                            .map(
                                                                    node ->
                                                                            node.nodeId()
                                                                                    .equals(
                                                                                            "scatter"))
                                                            .orElse(false)
                                                    && event.state().equals("CHILD_WAIT"))
                            .count());
            long sequence = 0, revision = 0;
            for (var event : handle.events().events()) {
                assertTrue(event.sequence() > sequence);
                assertTrue(event.revision() >= revision);
                sequence = event.sequence();
                revision = event.revision();
            }
            released(engine);
        }
    }

    @Test
    void
            asynchronousExpansionRequestReturnsToTheSameRuntimeAndPreservesInputOrderAcrossReverseCompletion()
                    throws Exception {
        var entered = new CountDownLatch(3);
        var stages =
                List.of(
                        new CompletableFuture<TaskOutcome>(),
                        new CompletableFuture<TaskOutcome>(),
                        new CompletableFuture<TaskOutcome>());
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return stages.get(
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    - 1);
                                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 3, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    assertEquals(
                                                            Set.of("children"),
                                                            context.allowedFanOuts());
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.expanding(
                                                                    Values.empty(),
                                                                    Values.of("parent", 1),
                                                                    request(3)));
                                                })
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var expanded =
                                                    FanOutResult.from(context.input("scatter"));
                                            assertEquals(
                                                    List.of(10, 20, 30),
                                                    expanded.items().stream()
                                                            .map(
                                                                    item ->
                                                                            item.result()
                                                                                    .require(
                                                                                            "n",
                                                                                            Integer
                                                                                                    .class))
                                                            .toList());
                                            context.setResult("answer", 60);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(3)
                                .build())) {
            var handle = engine.submit(MerakJob.of("async_children", graph));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(NodeState.CHILD_WAIT, handle.nodeSnapshots().get("scatter").state());
            var waiting = handle.fanOutSnapshots().values().iterator().next();
            assertEquals(3, waiting.activeChildren());
            assertEquals(0, waiting.completedChildren());
            for (int i = 2; i >= 0; i--)
                stages.get(i)
                        .complete(
                                new TaskOutcome(
                                        Values.empty(),
                                        Values.of("n", (i + 1) * 10),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty()));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(60, result.result().get("answer", Integer.class).get());
            assertEquals(1, result.result().get("parent", Integer.class).get());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failurePoliciesKeepExplicitOutcomesAndDoNotPublishFailedChildValues(boolean collect)
            throws Exception {
        var calls = new AtomicInteger();
        var failure = new IllegalArgumentException("child failed");
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            if (n == 1) {
                                                context.setResult("private", 999);
                                                throw failure;
                                            }
                                            context.setResult("value", 42);
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(
                                        child,
                                        1,
                                        collect
                                                ? FanOutDefinition.FailurePolicy.COLLECT_ALL
                                                : FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(3)))
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var expanded =
                                                    FanOutResult.from(context.input("scatter"));
                                            assertEquals(1, expanded.failedChildren());
                                            assertEquals(
                                                    NodeState.FAILED,
                                                    expanded.items().get(0).state());
                                            assertTrue(
                                                    expanded.items()
                                                            .get(0)
                                                            .result()
                                                            .asMap()
                                                            .isEmpty());
                                            context.setResult("answer", 84);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("policy", graph));
            var result = handle.await();
            if (collect) {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(84, result.result().get("answer", Integer.class).get());
                assertEquals(3, calls.get());
            } else {
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertSame(failure, result.cause());
                assertEquals(1, calls.get());
                assertEquals(0, handle.nodeSnapshots().get("sum").attemptsStarted());
            }
            assertTrue(result.result().get("private").isEmpty());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void parentCancellationAndRunDeadlineCloseNestedScopesAndRejectLateResults(boolean deadline)
            throws Exception {
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var cancellations = new AtomicInteger();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "leaf",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                cancellations.incrementAndGet();
                                                                context.acknowledgeCancellation();
                                                            });
                                                    entered.countDown();
                                                    return pending;
                                                })
                        .build();
        var nested =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "inner",
                                List.of(),
                                definition(leaf, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(1)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "outer",
                                List.of(),
                                definition(nested, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(2)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var job =
                    MerakJob.of("nested_cancel", graph)
                            .withTimeout(Duration.ofMillis(deadline ? 1200 : 10000));
            var handle = engine.submit(job);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            if (!deadline) assertTrue(engine.cancel(handle.id()));
            var result = handle.await();
            assertEquals(
                    deadline ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    result.status());
            eventually(() -> cancellations.get() == 1);
            released(engine);
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            assertEquals(2, handle.fanOutSnapshots().size());
            assertTrue(
                    handle.fanOutSnapshots().values().stream()
                            .allMatch(
                                    batch ->
                                            batch.phase() == FanOutSnapshot.Phase.CANCELLED
                                                    && batch.activeChildren() == 0));
            var snapshots = handle.nodeSnapshots();
            var events = handle.events();
            var identity = handle.identitySnapshot();
            pending.complete(
                    new TaskOutcome(
                            Values.of("late", 999),
                            Values.of("bad", 999),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            assertSame(result, handle.await());
            assertEquals(snapshots, handle.nodeSnapshots());
            assertEquals(events, handle.events());
            assertEquals(identity, handle.identitySnapshot());
            assertTrue(result.result().get("bad").isEmpty());
            assertTrue(engine.metrics().nodesFailed() >= 2);
        }
    }

    @Test
    void nestedScopesKeepDistinctIdentitiesAndShareCumulativeAdmission() throws Exception {
        var calls = new AtomicInteger();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("n", 1);
                                        })
                        .build();
        var nested =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "work",
                                List.of(),
                                definition(leaf, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(2)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "work",
                                List.of(),
                                definition(nested, 2, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(2)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxNodesPerRun(7)
                                .maxRetainedAttemptRecords(7)
                                .build())) {
            var handle = engine.submit(MerakJob.of("nested", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(4, calls.get());
            assertEquals(7, handle.nodeSnapshots().size());
            assertEquals(
                    7,
                    handle.nodeSnapshots().values().stream()
                            .map(NodeSnapshot::identity)
                            .distinct()
                            .count());
            released(engine);
        }
        calls.set(0);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxNodesPerRun(4)
                                .build())) {
            var result = engine.submit(MerakJob.of("admission", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertInstanceOf(RejectedExecutionException.class, result.cause());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    @Test
    void ancestorDepthAndInputPreflightRejectBeforeAnyChildFactory() throws Exception {
        var calls = new AtomicInteger();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "leaf",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        var nested =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "inner",
                                List.of(),
                                definition(leaf, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                () -> context -> context.requestFanOut(request(1)))
                        .build();
        var limited =
                new FanOutDefinition(
                        "children",
                        nested,
                        new FanOutLimits(2, 4, 1, 1, 1048576, 1048576),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "outer",
                                List.of(),
                                limited,
                                () -> context -> context.requestFanOut(request(1)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("depth", graph)).await();
            assertInstanceOf(InvalidFanOutRequestException.class, result.cause());
            assertEquals(0, calls.get());
            released(engine);
            var duplicate =
                    ActorAgentGraph.builder()
                            .fanOutNode(
                                    "scatter",
                                    List.of(),
                                    definition(leaf, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                                    () ->
                                            context ->
                                                    context.requestFanOut(
                                                            new FanOutRequest(
                                                                    "children",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "same",
                                                                                    Values.empty()),
                                                                            new FanOutItem(
                                                                                    "same",
                                                                                    Values
                                                                                            .empty())))))
                            .build();
            var rejected = engine.submit(MerakJob.of("duplicate", duplicate)).await();
            assertInstanceOf(InvalidFanOutRequestException.class, rejected.cause());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void finalAggregateIncludesFramingAndStagedParentValuesInByteLimit(boolean staged)
            throws Exception {
        var child = ActorAgentGraph.builder().node("work", List.of(), () -> context -> {}).build();
        var limited =
                new FanOutDefinition(
                        "children",
                        child,
                        new FanOutLimits(2, 4, 2, 1, 1048576, staged ? 500 : 20),
                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                limited,
                                () ->
                                        context -> {
                                            if (staged)
                                                context.setResult("large", "x".repeat(1000));
                                            context.requestFanOut(request(0));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("bytes", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertInstanceOf(InvalidFanOutRequestException.class, result.cause());
            assertTrue(result.result().get("large").isEmpty());
            released(engine);
        }
    }

    @Test
    void parentRetryClosesOldScopeAndLateChildCannotReplaceNewAttemptAggregate() throws Exception {
        var first = new CompletableFuture<TaskOutcome>();
        var factories = new AtomicInteger();
        var cancels = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("child", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    int number = factories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                context.onCancellation(cancels::incrementAndGet);
                                                return number == 1
                                                        ? first
                                                        : CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of("n", 42)));
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("parent", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestFanOut(request(1));
                                            }
                                        });
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("child", "1"),
                                        Values.empty()))
                        .build();
        var retry =
                new NodeExecutionPolicy(
                        Duration.ofMillis(500),
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(5),
                                Set.of(RetryPolicy.FailureKind.TIMEOUT)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .expandingNode(
                                "scatter",
                                List.of(),
                                NodeBindings.none(),
                                retry,
                                NodeControls.defaults(),
                                Map.of(
                                        "children",
                                        definition(
                                                child,
                                                1,
                                                FanOutDefinition.FailurePolicy.FAIL_FAST)),
                                registry.bind(
                                        new merak.graph.TaskReference("parent", "1"),
                                        Values.empty()))
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        FanOutResult.from(context.input("scatter"))
                                                                .items()
                                                                .get(0)
                                                                .result()
                                                                .require("n", Integer.class)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("retry_expansion", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(2, factories.get());
            assertEquals(2, handle.nodeSnapshots().get("scatter").attemptsStarted());
            eventually(() -> cancels.get() == 1);
            assertEquals(2, handle.fanOutSnapshots().size());
            assertEquals(
                    Set.of(FanOutSnapshot.Phase.CANCELLED, FanOutSnapshot.Phase.COMPLETED),
                    handle.fanOutSnapshots().values().stream()
                            .map(FanOutSnapshot::phase)
                            .collect(java.util.stream.Collectors.toSet()));
            var nodes = handle.nodeSnapshots();
            var batches = handle.fanOutSnapshots();
            var events = handle.events();
            var identity = handle.identitySnapshot();
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            first.complete(TaskOutcome.result(Values.of("n", 999)));
            eventually(() -> engine.asyncOperationStatistics().inFlight() == 0);
            released(engine);
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(batches, handle.fanOutSnapshots());
            assertEquals(events, handle.events());
            assertEquals(identity, handle.identitySnapshot());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "undeclared",
                "duplicate-request",
                "reserved-output",
                "post-failure",
                "invalid-child-output"
            })
    void invalidRequestsAndUncommittedParentFailuresNeverPublishChildContributions(String mode)
            throws Exception {
        var calls = new AtomicInteger();
        var failure = new IllegalStateException("post failed");
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> context.setResult("private", new Object());
                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 1, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                                () ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.setResult("private", 999);
                                                context.requestFanOut(
                                                        mode.equals("undeclared")
                                                                ? new FanOutRequest(
                                                                        "unknown", List.of())
                                                                : request(1));
                                                if (mode.equals("duplicate-request"))
                                                    context.requestFanOut(request(1));
                                                if (mode.equals("reserved-output"))
                                                    context.setOutput(FanOutResult.OUTPUT_KEY, 1);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                if (mode.equals("post-failure")) throw failure;
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("invalid_expansion", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            if (mode.equals("post-failure")) assertSame(failure, result.cause());
            else assertInstanceOf(InvalidFanOutRequestException.class, result.cause());
            assertEquals(mode.equals("invalid-child-output") ? 1 : 0, calls.get());
            assertTrue(result.result().get("private").isEmpty());
            released(engine);
        }
    }

    @Test
    void
            allChildParametersAreValidatedBeforeTheFirstChildFactoryAndAggregateSchemaIsCheckedAfterCompletion()
                    throws Exception {
        var calls = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .inputSchema(
                                ConfigurationSchema.of(
                                        "{\"type\":\"object\",\"required\":[\"n\"],\"properties\":{\"n\":{\"type\":\"integer\"}}}"))
                        .node(
                                "work",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition(child, 1, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.of("n", 1)),
                                                                        new FanOutItem(
                                                                                "b",
                                                                                Values.of(
                                                                                        "n",
                                                                                        "bad"))))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var rejected = engine.submit(MerakJob.of("schema_preflight", graph)).await();
            assertInstanceOf(InvalidFanOutRequestException.class, rejected.cause());
            assertEquals(0, calls.get());
            released(engine);
            var bound =
                    ActorAgentGraph.builder()
                            .expandingNode(
                                    "scatter",
                                    List.of(),
                                    NodeBindings.builder()
                                            .outputSchema(
                                                    ConfigurationSchema.of(
                                                            "{\"type\":\"object\",\"required\":[\"missing\"]}"))
                                            .build(),
                                    NodeExecutionPolicy.defaults(),
                                    NodeControls.defaults(),
                                    Map.of(
                                            "children",
                                            definition(
                                                    child,
                                                    1,
                                                    FanOutDefinition.FailurePolicy.FAIL_FAST)),
                                    () -> context -> context.requestFanOut(request(1)))
                            .build();
            var failed = engine.submit(MerakJob.of("aggregate_schema", bound)).await();
            assertInstanceOf(InvalidFanOutRequestException.class, failed.cause());
            assertEquals(1, calls.get());
            released(engine);
        }
    }
}
