package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionIdempotencyTest {
    private static void state(JobHandle handle, String node, NodeState expected) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (handle.nodeSnapshots().get(node).state() != expected) {
            assertTrue(
                    System.nanoTime() < until,
                    () -> node + ": " + handle.nodeSnapshots().get(node).state());
            Thread.sleep(1);
        }
    }

    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static GraphDocument document() {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "unit",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "unit", "version",
                                                                "1")))))));
    }

    private static GraphEvolutionPolicy policy(
            AtomicInteger calls, GraphEvolutionMode mode, boolean oneOperation) {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var limits =
                oneOperation
                        ? GraphEvolutionLimits.defaults().toBuilder()
                                .maxOperationsPerRun(1)
                                .maxValidationAttempts(1)
                                .maxNodesPerProposal(1)
                                .maxTotalNodes(1)
                                .build()
                        : GraphEvolutionLimits.defaults();
        return GraphEvolutionPolicy.builder(registry, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(mode))
                .limits(limits)
                .build();
    }

    private static void assertAnswer(MerakTaskContext context, String source) {
        assertEquals(
                42,
                GraphEvolutionResult.from(context.input(source))
                        .result()
                        .require("answer", Integer.class));
    }

    @Test
    void sequentialSameContentReusesTheOriginalReceiptWithoutRepeatingValidationOrChildAdmission()
            throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context -> {
                                            assertAnswer(context, "first");
                                            context.requestGraphEvolution(request);
                                        })
                        .node(
                                "after",
                                List.of("second"),
                                () ->
                                        context -> {
                                            assertAnswer(context, "second");
                                            context.setResult("done", 1);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("dedupe", graph));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertEquals(4, handle.nodeSnapshots().size());
            assertEquals(1, result.result().get("done", Integer.class).get());
        }
    }

    @Test
    void aRejectedRevisionReservesItsReceiptAndDuplicateDeliveryDoesNotConsumeAnotherValidation()
            throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.PATCH_SCOPE, true);
        var patch = GraphPatch.builder().removeNode("absent").build();
        var request =
                GraphEvolutionRequest.patch("rejected", 7, patch)
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context -> {
                                            var outcome =
                                                    GraphEvolutionResult.from(
                                                            context.input("first"));
                                            assertEquals(
                                                    GraphEvolutionResult.Status.REJECTED,
                                                    outcome.status());
                                            assertEquals(
                                                    GraphEvolutionException.Reason
                                                            .REVISION_CONFLICT,
                                                    outcome.failureReason().orElseThrow());
                                            context.requestGraphEvolution(request);
                                        })
                        .node(
                                "after",
                                List.of("second"),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    GraphEvolutionException.Reason
                                                            .REVISION_CONFLICT,
                                                    GraphEvolutionResult.from(
                                                                    context.input("second"))
                                                            .failureReason()
                                                            .orElseThrow());
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result = engine.submit(MerakJob.of("revision.rejected.dedupe", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(0, calls.get());
        }
    }

    @Test
    void aDifferentProposalCannotReuseTheKeyOfARejectedRevision() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.PATCH_SCOPE, false);
        var patch = GraphPatch.builder().removeNode("absent").build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                        "rejected", 7, patch)
                                                                .withFailurePolicy(
                                                                        GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .RETURN_OUTCOME)))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "rejected", 0, patch)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("revision.rejected.conflict", graph)).await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.IDEMPOTENCY_CONFLICT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, calls.get());
        }
    }

    @Test
    void concurrentSameKeyHasOneActualGeneratedScopeAndEachCallerKeepsItsOwnContribution()
            throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var barrier = new CyclicBarrier(2);
        var builder = ActorAgentGraph.builder();
        for (String name : List.of("one", "two"))
            builder.evolvingNode(
                    name,
                    List.of(),
                    policy,
                    () ->
                            context -> {
                                barrier.await(5, TimeUnit.SECONDS);
                                context.setResult(name, 1);
                                context.requestGraphEvolution(request);
                            });
        var graph =
                builder.node(
                                "after",
                                List.of("one", "two"),
                                () ->
                                        context -> {
                                            assertAnswer(context, "one");
                                            assertAnswer(context, "two");
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(2)
                                .queueCapacity(16)
                                .build())) {
            var handle = engine.submit(MerakJob.of("concurrent.dedupe", graph));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertEquals(4, handle.nodeSnapshots().size());
            assertEquals(1, result.result().get("one", Integer.class).get());
            assertEquals(1, result.result().get("two", Integer.class).get());
        }
    }

    @Test
    void patchReceiptReplayDoesNotRecheckTheOldRevisionOrApplyThePatchAgain() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.PATCH_SCOPE, true);
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "future",
                                                "dependsOn",
                                                List.of("second"),
                                                "tasks",
                                                List.of(Map.of("type", "unit", "version", "1")))))
                        .build();
        var request = GraphEvolutionRequest.patch("same", 0, patch);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .node(
                                "future",
                                List.of("second"),
                                () -> context -> fail("Original future executed"))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("patch.dedupe", graph));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertEquals(1, handle.topologySnapshots().get("/").revision());
            assertEquals(1, handle.topologySnapshots().get("/").retired().size());
        }
    }

    @Test
    void sameOperationWithDifferentTypedParametersIsAnExplicitConflict() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
        var doc = document();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "same", doc, Values.of("x", 1))))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "same", doc, Values.of("x", 1L))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("conflict", graph)).await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.IDEMPOTENCY_CONFLICT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(1, calls.get());
        }
    }

    private static ActorAgentGraph handleFailure(
            ActorAgentGraph graph, String source, String handler) {
        var nodes = new ArrayList<ActorAgentGraph.Node>();
        for (var node : graph.nodes().values())
            nodes.add(
                    !node.id().equals(handler)
                            ? node
                            : new ActorAgentGraph.Node(
                                    node.id(),
                                    node.dependencies(),
                                    node.pipeline(),
                                    node.bindings(),
                                    node.executionPolicy(),
                                    new NodeControls(
                                            Map.of(), JoinPolicy.ALL_TERMINAL, Set.of(source)),
                                    node.fanOuts(),
                                    node.loops(),
                                    node.evolutionPolicy()));
        return graph.withNodes(nodes);
    }

    @Test
    void aFailedGeneratedOperationReplaysItsFailureWithoutAnotherChildExecution() throws Exception {
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            throw new IllegalStateException("generated failure");
                                        });
        var policy =
                GraphEvolutionPolicy.builder(registry, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var graph =
                handleFailure(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "first",
                                        List.of(),
                                        policy,
                                        () -> context -> context.requestGraphEvolution(request))
                                .evolvingNode(
                                        "second",
                                        List.of("first"),
                                        policy,
                                        () -> context -> context.requestGraphEvolution(request))
                                .build(),
                        "first",
                        "second");
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("failed.dedupe", graph));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals("generated failure", result.cause().getMessage());
            assertEquals(1, calls.get());
            assertEquals(1, handle.nodeSnapshots().get("second").attemptsStarted());
        }
    }

    @Test
    void aPostFailureDoesNotReserveAnOperationWhichNeverReachedTheOwner() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var graph =
                handleFailure(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "first",
                                        List.of(),
                                        policy,
                                        () ->
                                                new Task() {
                                                    @Override
                                                    public void execute(MerakTaskContext context) {
                                                        context.requestGraphEvolution(request);
                                                    }

                                                    @Override
                                                    public void postExecute(
                                                            MerakTaskContext context) {
                                                        throw new IllegalStateException(
                                                                "post failure");
                                                    }
                                                })
                                .evolvingNode(
                                        "second",
                                        List.of("first"),
                                        policy,
                                        () -> context -> context.requestGraphEvolution(request))
                                .build(),
                        "first",
                        "second");
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("post.dedupe", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertAnswerOutput(result.outputs().get("second"));
        }
    }

    private static void assertAnswerOutput(Values output) {
        assertEquals(
                42, GraphEvolutionResult.from(output).result().require("answer", Integer.class));
    }

    @Test
    void parentOutputValidationFailureDoesNotForgetAnAlreadyExecutedGraphReceipt()
            throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls, GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var schema = ConfigurationSchema.of("{\"type\":\"object\",\"required\":[\"missing\"]}");
        var bindings = NodeBindings.builder().outputSchema(schema).build();
        var graph =
                handleFailure(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "first",
                                        List.of(),
                                        bindings,
                                        NodeExecutionPolicy.defaults(),
                                        policy,
                                        () -> context -> context.requestGraphEvolution(request))
                                .evolvingNode(
                                        "second",
                                        List.of("first"),
                                        policy,
                                        () -> context -> context.requestGraphEvolution(request))
                                .build(),
                        "first",
                        "second");
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("projection.dedupe", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertAnswerOutput(result.outputs().get("second"));
        }
    }

    @Test
    void globalCancellationOfASharedPendingOperationDoesNotAdmitLateCompletionOrAnotherScope()
            throws Exception {
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                calls.incrementAndGet();
                                                context.onCancellation(
                                                        context::acknowledgeCancellation);
                                                entered.countDown();
                                                return pending;
                                            }
                                        });
        var policy =
                GraphEvolutionPolicy.builder(registry, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var request = GraphEvolutionRequest.subgraph("same", document(), Values.empty());
        var barrier = new CyclicBarrier(2);
        var builder = ActorAgentGraph.builder();
        for (String name : List.of("one", "two"))
            builder.evolvingNode(
                    name,
                    List.of(),
                    policy,
                    () ->
                            context -> {
                                barrier.await(5, TimeUnit.SECONDS);
                                context.requestGraphEvolution(request);
                            });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("cancel.dedupe", builder.build()));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(
                    MerakJobResult.Status.CANCELLED,
                    handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            pending.complete(TaskOutcome.result(Values.of("late", 9)));
            assertEquals(1, calls.get());
            assertEquals(3, handle.nodeSnapshots().size());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
        }
    }

    @Test
    void aFollowerTimeoutDoesNotCancelTheLeadersGraphOrForgetItsEventualReceipt() throws Exception {
        individualTimeout(false);
    }

    @Test
    void aLeaderTimeoutCancelsTheSharedGraphAndFollowersAndRejectsLateChildCompletion()
            throws Exception {
        individualTimeout(true);
    }

    private static void individualTimeout(boolean leaderTimeout) throws Exception {
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var stopped = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.onCancellation(
                                                            () -> {
                                                                context.acknowledgeCancellation();
                                                                stopped.countDown();
                                                            });
                                                    entered.countDown();
                                                    return pending;
                                                });
        var policy =
                GraphEvolutionPolicy.builder(registry, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxOperationsPerRun(1)
                                        .maxValidationAttempts(1)
                                        .build())
                        .build();
        var request = GraphEvolutionRequest.subgraph("shared", document(), Values.empty());
        var timed =
                new NodeExecutionPolicy(
                        Duration.ofSeconds(1), Duration.ZERO, RetryPolicy.none(), null);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                NodeBindings.none(),
                                leaderTimeout ? timed : NodeExecutionPolicy.defaults(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "second",
                                List.of(),
                                NodeBindings.none(),
                                leaderTimeout ? NodeExecutionPolicy.defaults() : timed,
                                policy,
                                () ->
                                        context -> {
                                            assertTrue(entered.await(5, TimeUnit.SECONDS));
                                            context.requestGraphEvolution(request);
                                        })
                        .node(
                                "first.observer",
                                List.of("first"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "firstState",
                                                        context.inputOutcomes()
                                                                .get("first")
                                                                .state()
                                                                .name()))
                        .node(
                                "second.observer",
                                List.of("second"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "secondState",
                                                        context.inputOutcomes()
                                                                .get("second")
                                                                .state()
                                                                .name()))
                        .build();
        graph =
                handleFailure(
                        handleFailure(graph, "first", "first.observer"),
                        "second",
                        "second.observer");
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(4)
                                .build())) {
            var handle = engine.submit(MerakJob.of("individual.timeout", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            state(handle, "second", NodeState.CHILD_WAIT);
            state(handle, leaderTimeout ? "first" : "second", NodeState.TIMED_OUT);
            if (leaderTimeout) {
                assertTrue(stopped.await(5, TimeUnit.SECONDS));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals("TIMED_OUT", result.result().get("firstState", String.class).get());
                assertEquals("CANCELLED", result.result().get("secondState", String.class).get());
                var before = handle.nodeSnapshots();
                pending.complete(TaskOutcome.result(Values.of("answer", 42)));
                assertEquals(before, handle.nodeSnapshots());
            } else {
                assertEquals(1, stopped.getCount());
                assertEquals(NodeState.CHILD_WAIT, handle.nodeSnapshots().get("first").state());
                pending.complete(TaskOutcome.result(Values.of("answer", 42)));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals("SUCCEEDED", result.result().get("firstState", String.class).get());
                assertEquals("TIMED_OUT", result.result().get("secondState", String.class).get());
                assertAnswerOutput(result.outputs().get("first"));
            }
            assertEquals(1, calls.get());
            assertEquals(5, handle.nodeSnapshots().size());
        }
    }
}
