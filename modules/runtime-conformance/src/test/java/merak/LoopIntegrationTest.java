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
class LoopIntegrationTest {
    private static LoopLimits limits(int rounds, int history) {
        return new LoopLimits(rounds, 1000, 8, 1048576, history, 1048576, 1048576);
    }

    private static void complete(MerakTaskContext context, LoopStep step) {
        step.toValues().asMap().forEach(context::setResult);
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

    private static ActorAgentGraph parent(ActorAgentGraph body, LoopLimits limits) {
        return parent(
                body,
                limits,
                new LoopRequest("rounds", Values.of("n", 0), java.util.Optional.empty()));
    }

    private static ActorAgentGraph parent(
            ActorAgentGraph body, LoopLimits limits, LoopRequest request) {
        return ActorAgentGraph.builder()
                .loopNode(
                        "loop",
                        List.of(),
                        new LoopDefinition("rounds", body, limits),
                        () ->
                                context -> {
                                    assertEquals(Set.of("rounds"), context.allowedLoops());
                                    context.requestLoop(request);
                                })
                .node(
                        "answer",
                        List.of("loop"),
                        () ->
                                context -> {
                                    var result = LoopResult.from(context.input("loop"));
                                    context.setResult(
                                            "answer",
                                            result.output().require("answer", Integer.class));
                                })
                .build();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 7, 8, 9})
    void roundsUseExplicitIterationAndCarryWithOneWorkerAndActorPermit(int count) throws Exception {
        var calls = new AtomicInteger();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    int n =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1;
                                                    assertEquals(
                                                            n,
                                                            context.attemptIdentity()
                                                                    .node()
                                                                    .iteration());
                                                    calls.incrementAndGet();
                                                    var state = Values.of("n", n);
                                                    var step =
                                                            n == count
                                                                    ? LoopStep.finish(
                                                                            state,
                                                                            Values.of(
                                                                                    "answer",
                                                                                    n * 2))
                                                                    : LoopStep.next(state);
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.result(step.toValues()));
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
            var request =
                    count == 0
                            ? LoopRequest.finished(
                                    "rounds", Values.of("n", 0), Values.of("answer", 0))
                            : new LoopRequest(
                                    "rounds", Values.of("n", 0), java.util.Optional.empty());
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "loop", parent(body, limits(Math.max(1, count), 2), request)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(count * 2, result.result().get("answer", Integer.class).get());
            assertEquals(count, calls.get());
            assertEquals(count + 2, handle.nodeSnapshots().size());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state() == NodeState.SUCCEEDED));
            var rounds =
                    handle.nodeSnapshots().values().stream()
                            .filter(node -> node.identity().nodeId().equals("body"))
                            .map(node -> node.identity().iteration())
                            .sorted()
                            .toList();
            assertEquals(
                    java.util.stream.LongStream.rangeClosed(1, count).boxed().toList(), rounds);
            var loop = LoopResult.from(result.outputs().get("loop"));
            assertEquals(count, loop.iterations());
            assertEquals(count, loop.state().require("n", Integer.class));
            assertEquals(Math.min(2, count), loop.history().size());
            assertEquals(Math.max(0, count - 2), loop.droppedHistory());
            if (count != 0)
                assertEquals(count, loop.history().get(loop.history().size() - 1).number());
            var snapshot = handle.loopSnapshots().values().iterator().next();
            assertEquals(LoopSnapshot.Phase.COMPLETED, snapshot.phase());
            assertEquals(count, snapshot.completedIterations());
            assertThrows(UnsupportedOperationException.class, () -> handle.loopSnapshots().clear());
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

    @ParameterizedTest
    @ValueSource(strings = {"iterations", "nodes", "global"})
    void continuingCannotResetLoopOrGlobalCumulativeLimits(String limit) throws Exception {
        var calls = new AtomicInteger();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            complete(
                                                    context,
                                                    LoopStep.next(Values.of("n", calls.get())));
                                        })
                        .build();
        var bounds =
                new LoopLimits(
                        limit.equals("iterations") ? 3 : 10,
                        limit.equals("nodes") ? 2 : 100,
                        8,
                        10000,
                        2,
                        10000,
                        10000);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxNodesPerRun(limit.equals("global") ? 4 : 100)
                                .build())) {
            var handle = engine.submit(MerakJob.of("loop_limit", parent(body, bounds)));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            if (limit.equals("global"))
                assertInstanceOf(RejectedExecutionException.class, result.cause());
            else assertInstanceOf(LoopLimitExceededException.class, result.cause());
            assertEquals(limit.equals("iterations") ? 3 : 2, calls.get());
            assertEquals(0, handle.nodeSnapshots().get("answer").attemptsStarted());
            var snapshot = handle.loopSnapshots().values().iterator().next();
            assertEquals(LoopSnapshot.Phase.FAILED, snapshot.phase());
            assertEquals(calls.get(), snapshot.startedIterations());
            assertEquals(calls.get(), snapshot.completedIterations());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"missing-step", "schema", "state-bytes", "history-bytes", "output-bytes"})
    void invalidStepOrStateAndOutputLimitsFailExplicitly(String mode) throws Exception {
        var calls = new AtomicInteger();
        var builder = ActorAgentGraph.builder();
        if (mode.equals("schema"))
            builder.inputSchema(
                    ConfigurationSchema.of(
                            "{\"type\":\"object\",\"required\":[\"n\"],\"properties\":{\"n\":{\"type\":\"integer\"}}}"));
        var body =
                builder.node(
                                "body",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            if (mode.equals("missing-step")) {
                                                context.setResult("bad", 999);
                                                return;
                                            }
                                            if (mode.equals("schema"))
                                                complete(
                                                        context,
                                                        LoopStep.next(Values.of("n", "wrong")));
                                            else
                                                complete(
                                                        context,
                                                        LoopStep.finish(
                                                                Values.of("n", 1),
                                                                Values.of("answer", 42)));
                                        })
                        .build();
        var bounds =
                new LoopLimits(
                        3,
                        10,
                        8,
                        mode.equals("state-bytes") ? 3 : 10000,
                        2,
                        mode.equals("history-bytes") ? 3 : 10000,
                        mode.equals("output-bytes") ? 20 : 10000);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("invalid_loop", parent(body, bounds)));
            var result = handle.await();
            assertInstanceOf(InvalidLoopRequestException.class, result.cause());
            assertEquals(mode.equals("state-bytes") ? 0 : 1, calls.get());
            assertTrue(result.result().get("bad").isEmpty());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void parentCancellationAndTotalDeadlineCloseFanOutContainingLoopAndLateStep(boolean timeout)
            throws Exception {
        var entered = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                context.acknowledgeCancellation();
                                                                cancelled.countDown();
                                                            });
                                                    entered.countDown();
                                                    return pending;
                                                })
                        .build();
        var loop =
                ActorAgentGraph.builder()
                        .loopNode(
                                "nested_loop",
                                List.of(),
                                new LoopDefinition("rounds", body, limits(3, 0)),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    assertEquals(
                                                            Set.of("rounds"),
                                                            context.allowedLoops());
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.looping(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    new LoopRequest(
                                                                            "rounds",
                                                                            Values.empty(),
                                                                            java.util.Optional
                                                                                    .empty())));
                                                })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "outer",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        loop,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.empty())))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("nested_cancel", graph)
                                    .withTimeout(Duration.ofMillis(timeout ? 1000 : 10000)));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            if (!timeout) assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(
                    timeout ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    result.status());
            assertTrue(cancelled.await(3, TimeUnit.SECONDS));
            released(engine);
            assertEquals(
                    LoopSnapshot.Phase.CANCELLED,
                    handle.loopSnapshots().values().iterator().next().phase());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            var nodes = handle.nodeSnapshots();
            var loops = handle.loopSnapshots();
            var events = handle.events();
            pending.complete(TaskOutcome.result(LoopStep.next(Values.of("bad", 999)).toValues()));
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(loops, handle.loopSnapshots());
            assertEquals(events, handle.events());
        }
    }

    @Test
    void loopContainingBranchAndFanOutRunsAsyncChildrenWithoutASecondEngine() throws Exception {
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "leaf",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of("n", 1))))
                        .build();
        var body =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "branch",
                                List.of(),
                                NodeControls.branch(Map.of("chosen", "scatter", "other", "unused")),
                                () -> context -> context.selectBranches(Set.of("chosen")))
                        .fanOutNode(
                                "scatter",
                                List.of("branch"),
                                new FanOutDefinition(
                                        "items",
                                        leaf,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.empty()),
                                                                        new FanOutItem(
                                                                                "b",
                                                                                Values.empty())))))
                        .node(
                                "unused",
                                List.of("branch"),
                                () -> {
                                    throw new AssertionError("Unselected path");
                                })
                        .controlledNode(
                                "step",
                                List.of("scatter", "unused"),
                                NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    2,
                                                    FanOutResult.from(context.input("scatter"))
                                                            .items()
                                                            .size());
                                            int n =
                                                    context.parameters().require("n", Integer.class)
                                                            + 1;
                                            complete(
                                                    context,
                                                    n == 3
                                                            ? LoopStep.finish(
                                                                    Values.of("n", n),
                                                                    Values.of("answer", 42))
                                                            : LoopStep.next(Values.of("n", n)));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("composition", parent(body, limits(3, 0))));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(3, handle.fanOutSnapshots().size());
            assertEquals(
                    3,
                    handle.nodeSnapshots().values().stream()
                            .filter(node -> node.state() == NodeState.SKIPPED)
                            .count());
            var loop = LoopResult.from(result.outputs().get("loop"));
            assertEquals(3, loop.droppedHistory());
            assertTrue(loop.history().isEmpty());
            released(engine);
        }
    }

    @Test
    void parentRetryStartsANewLoopIdentityAndIgnoresOldIterationAfterTimeout() throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var factories = new AtomicInteger();
        var cancelled = new CountDownLatch(1);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("body", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    int attempt = factories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                assertEquals(
                                                        1,
                                                        context.attemptIdentity()
                                                                .node()
                                                                .iteration());
                                                context.onCancellation(cancelled::countDown);
                                                return attempt == 1
                                                        ? pending
                                                        : CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        LoopStep.finish(
                                                                                        Values.of(
                                                                                                "n",
                                                                                                1),
                                                                                        Values.of(
                                                                                                "answer",
                                                                                                42))
                                                                                .toValues()));
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("start", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty()));
                                            }
                                        });
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("body", "1"), Values.empty()))
                        .build();
        var policy =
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
                        .dynamicNode(
                                "loop",
                                List.of(),
                                NodeBindings.none(),
                                policy,
                                NodeControls.defaults(),
                                Map.of(),
                                Map.of("rounds", new LoopDefinition("rounds", body, limits(3, 1))),
                                tasks.bind(
                                        new merak.graph.TaskReference("start", "1"),
                                        Values.empty()))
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
            var handle = engine.submit(MerakJob.of("retry_loop", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(2, factories.get());
            assertTrue(cancelled.await(3, TimeUnit.SECONDS));
            assertEquals(2, handle.nodeSnapshots().get("loop").attemptsStarted());
            assertEquals(
                    Set.of(LoopSnapshot.Phase.CANCELLED, LoopSnapshot.Phase.COMPLETED),
                    handle.loopSnapshots().values().stream()
                            .map(LoopSnapshot::phase)
                            .collect(java.util.stream.Collectors.toSet()));
            var nodes = handle.nodeSnapshots();
            var loops = handle.loopSnapshots();
            var identity = handle.identitySnapshot();
            var events = handle.events();
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            pending.complete(TaskOutcome.result(LoopStep.next(Values.of("bad", 999)).toValues()));
            released(engine);
            assertSame(result, handle.await());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(loops, handle.loopSnapshots());
            assertEquals(identity, handle.identitySnapshot());
            assertEquals(events, handle.events());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"undeclared", "duplicate", "mixed", "pipeline", "reserved"})
    void invalidLoopControlCannotCreateAnIteration(String mode) throws Exception {
        var calls = new AtomicInteger();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        var loop = new LoopDefinition("rounds", body, limits(3, 1));
        java.util.function.Supplier<Task> start =
                () ->
                        context -> {
                            context.requestLoop(
                                    new LoopRequest(
                                            mode.equals("undeclared") ? "unknown" : "rounds",
                                            Values.empty(),
                                            java.util.Optional.empty()));
                            if (mode.equals("duplicate"))
                                context.requestLoop(
                                        new LoopRequest(
                                                "rounds",
                                                Values.empty(),
                                                java.util.Optional.empty()));
                            if (mode.equals("mixed"))
                                context.requestFanOut(new FanOutRequest("items", List.of()));
                            if (mode.equals("reserved"))
                                context.setOutput(LoopResult.OUTPUT_KEY, "reserved");
                        };
        var builder = ActorAgentGraph.builder();
        var graph =
                mode.equals("pipeline")
                        ? builder.loopNode(
                                        "loop",
                                        List.of(),
                                        loop,
                                        start,
                                        () ->
                                                context ->
                                                        fail(
                                                                "Pipeline continued after loop request"))
                                .build()
                        : builder.dynamicNode(
                                        "loop",
                                        List.of(),
                                        NodeBindings.none(),
                                        NodeExecutionPolicy.defaults(),
                                        NodeControls.defaults(),
                                        Map.of(
                                                "items",
                                                new FanOutDefinition(
                                                        "items",
                                                        body,
                                                        FanOutLimits.defaults(),
                                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                                        merak.graph.FanOutDefinition.ResultMode
                                                                .AGGREGATE)),
                                        Map.of("rounds", loop),
                                        start)
                                .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("invalid_control", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            if (mode.equals("mixed"))
                assertInstanceOf(InvalidFanOutRequestException.class, result.cause());
            else assertInstanceOf(InvalidLoopRequestException.class, result.cause());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    @Test
    void ancestorDepthLimitAppliesAcrossNestedLoopBoundariesBeforeLeafFactory() throws Exception {
        var calls = new AtomicInteger();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context ->
                                            complete(
                                                    context,
                                                    LoopStep.finish(
                                                            Values.empty(), Values.empty()));
                                })
                        .build();
        var nested =
                ActorAgentGraph.builder()
                        .loopNode(
                                "inner",
                                List.of(),
                                new LoopDefinition("rounds", leaf, limits(3, 0)),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty())))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "outer",
                                List.of(),
                                new LoopDefinition(
                                        "rounds",
                                        nested,
                                        new LoopLimits(3, 100, 1, 10000, 0, 10000, 10000)),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("nested_depth", graph)).await();
            assertInstanceOf(LoopLimitExceededException.class, result.cause());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    @Test
    void retryDoesNotRegainAnIterationBudgetSpentByItsTimedOutPredecessor() throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var factories = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("body", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    factories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                context.onCancellation(
                                                        context::acknowledgeCancellation);
                                                return pending;
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("start", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty()));
                                            }
                                        });
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("body", "1"), Values.empty()))
                        .build();
        var policy =
                new NodeExecutionPolicy(
                        Duration.ofMillis(300),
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
                        .dynamicNode(
                                "loop",
                                List.of(),
                                NodeBindings.none(),
                                policy,
                                NodeControls.defaults(),
                                Map.of(),
                                Map.of("rounds", new LoopDefinition("rounds", body, limits(1, 0))),
                                tasks.bind(
                                        new merak.graph.TaskReference("start", "1"),
                                        Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("cumulative_retry", graph));
            var result = handle.await();
            assertInstanceOf(LoopLimitExceededException.class, result.cause());
            assertEquals(1, factories.get());
            assertEquals(2, handle.nodeSnapshots().get("loop").attemptsStarted());
            assertEquals(1, handle.loopSnapshots().size());
            assertEquals(1, handle.loopSnapshots().values().iterator().next().consumedIterations());
            pending.complete(TaskOutcome.result(LoopStep.next(Values.empty()).toValues()));
            released(engine);
        }
    }

    @Test
    void siblingLoopsInsideFanOutKeepCarryAndCumulativeBudgetsIsolated() throws Exception {
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "step",
                                List.of(),
                                () ->
                                        context -> {
                                            int
                                                    n =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1,
                                                    remaining =
                                                            context.parameters()
                                                                            .require(
                                                                                    "remaining",
                                                                                    Integer.class)
                                                                    - 1;
                                            var state =
                                                    Values.copyOf(
                                                            Map.of("n", n, "remaining", remaining));
                                            complete(
                                                    context,
                                                    remaining == 0
                                                            ? LoopStep.finish(
                                                                    state, Values.of("n", n))
                                                            : LoopStep.next(state));
                                        })
                        .build();
        var child =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, limits(3, 1)),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                context.parameters(),
                                                                java.util.Optional.empty())))
                        .node(
                                "value",
                                List.of("loop"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "n",
                                                        LoopResult.from(context.input("loop"))
                                                                .output()
                                                                .require("n", Integer.class)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "a",
                                                                                Values.copyOf(
                                                                                        Map.of(
                                                                                                "n",
                                                                                                10,
                                                                                                "remaining",
                                                                                                3))),
                                                                        new FanOutItem(
                                                                                "b",
                                                                                Values.copyOf(
                                                                                        Map.of(
                                                                                                "n",
                                                                                                20,
                                                                                                "remaining",
                                                                                                3)))))))
                        .node(
                                "sum",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            var values =
                                                    FanOutResult.from(context.input("scatter"))
                                                            .items()
                                                            .stream()
                                                            .map(
                                                                    item ->
                                                                            item.result()
                                                                                    .require(
                                                                                            "n",
                                                                                            Integer
                                                                                                    .class))
                                                            .toList();
                                            assertEquals(List.of(13, 23), values);
                                            context.setResult(
                                                    "answer",
                                                    values.stream()
                                                            .mapToInt(Integer::intValue)
                                                            .sum());
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxNodesPerRun(12)
                                .build())) {
            var handle = engine.submit(MerakJob.of("sibling_loops", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(36, result.result().get("answer", Integer.class).get());
            assertEquals(12, handle.nodeSnapshots().size());
            assertEquals(2, handle.loopSnapshots().size());
            assertTrue(
                    handle.loopSnapshots().values().stream()
                            .allMatch(
                                    loop ->
                                            loop.phase() == LoopSnapshot.Phase.COMPLETED
                                                    && loop.completedIterations() == 3
                                                    && loop.consumedIterations() == 3));
            released(engine);
        }
    }

    @Test
    void nestedLoopsUseIndependentIterationIdentitiesWithinTheSameWorkerAndActorBudget()
            throws Exception {
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "leaf",
                                List.of(),
                                () ->
                                        context -> {
                                            int n =
                                                    context.parameters().require("n", Integer.class)
                                                            + 1;
                                            complete(
                                                    context,
                                                    n == 2
                                                            ? LoopStep.finish(
                                                                    Values.of("n", n),
                                                                    Values.of("answer", 21))
                                                            : LoopStep.next(Values.of("n", n)));
                                        })
                        .build();
        var body =
                ActorAgentGraph.builder()
                        .loopNode(
                                "inner",
                                List.of(),
                                new LoopDefinition("rounds", leaf, limits(2, 1)),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("n", 0),
                                                                java.util.Optional.empty())))
                        .node(
                                "step",
                                List.of("inner"),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    21,
                                                    LoopResult.from(context.input("inner"))
                                                            .output()
                                                            .require("answer", Integer.class));
                                            int n =
                                                    context.parameters().require("n", Integer.class)
                                                            + 1;
                                            complete(
                                                    context,
                                                    n == 2
                                                            ? LoopStep.finish(
                                                                    Values.of("n", n),
                                                                    Values.of("answer", 42))
                                                            : LoopStep.next(Values.of("n", n)));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .maxNodesPerRun(10)
                                .build())) {
            var handle = engine.submit(MerakJob.of("nested_loops", parent(body, limits(2, 1))));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(10, handle.nodeSnapshots().size());
            assertEquals(3, handle.loopSnapshots().size());
            assertEquals(
                    10,
                    handle.nodeSnapshots().values().stream()
                            .map(NodeSnapshot::identity)
                            .distinct()
                            .count());
            assertTrue(
                    handle.loopSnapshots().values().stream()
                            .allMatch(loop -> loop.completedIterations() == 2));
            released(engine);
        }
    }
}
