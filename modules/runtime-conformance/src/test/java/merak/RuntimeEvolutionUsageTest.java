package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimeEvolutionUsageTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static Values node(String id, List<String> deps) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        deps,
                        "tasks",
                        List.of(Map.of("type", UNIT.type(), "version", "1"))));
    }

    private static TaskRegistry tasks(AtomicInteger calls) {
        return new TaskRegistry()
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
                                    context.setResult("value", 42);
                                });
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                java.time.Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static GraphEvolutionUsage sealed(JobHandle handle) {
        eventually(
                () -> handle.graphEvolutionUsage().filter(GraphEvolutionUsage::sealed).isPresent());
        return handle.graphEvolutionUsage().orElseThrow();
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void originalHandleRetainsExactStructuralAndActualInstanceCountersAfterCompletion(
            GraphEvolutionMode mode) throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var request =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "plan",
                                0,
                                GraphPatch.builder()
                                        .addNode(node("child", List.of("planner")))
                                        .build())
                        : new GraphEvolutionRequest(
                                "plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(
                                                                node("child", List.of())
                                                                        .asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("usage", graph));
            assertTrue(handle.await().isSucceed());
            var usage = sealed(handle);
            assertEquals(handle.id(), usage.runId());
            assertEquals(1, usage.validationAttempts());
            assertEquals(1, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            assertEquals(request.documentBytes(), usage.documentBytes());
            assertEquals(1, usage.generatedNodes());
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0, usage.generatedEdges());
            assertEquals(
                    mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 1 : 0,
                    usage.continuationSegments());
            assertEquals(mode == GraphEvolutionMode.REWRITE_SELF ? 1 : 0, usage.selfRewrites());
            assertEquals(2, usage.admittedNodes());
            assertEquals(2, usage.attemptRecords());
            assertEquals(0, usage.reservedCandidateNodes());
            assertEquals(1, calls.get());
            eventually(
                    () ->
                            engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().retainedAttemptRecords() == 0);
            assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
        }
    }

    @Test
    void idempotentReplayDoesNotConsumeValidationDocumentOrStructuralBudgetTwice()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var request =
                GraphEvolutionRequest.subgraph(
                        "same",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(node("child", List.of()).asMap())))),
                        Values.empty());
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "one",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "two",
                                List.of("one"),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("same", graph));
            assertTrue(handle.await().isSucceed());
            var usage = sealed(handle);
            assertEquals(1, usage.proposedOperations());
            assertEquals(1, usage.validationAttempts());
            assertEquals(request.documentBytes(), usage.documentBytes());
            assertEquals(1, usage.generatedNodes());
            assertEquals(1, calls.get());
            assertEquals(3, usage.admittedNodes());
            assertEquals(3, usage.attemptRecords());
        }
    }

    @Test
    void removingThenReplacingFutureNodesKeepsCumulativeCostAndReportsCurrentGeneration()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var remove =
                GraphEvolutionRequest.patch(
                        "remove", 0, GraphPatch.builder().removeNode("unused").build());
        var replace =
                GraphEvolutionRequest.patch(
                        "replace",
                        1,
                        GraphPatch.builder()
                                .replaceNode(node("future", List.of("second")))
                                .build());
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(remove))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () -> context -> context.requestGraphEvolution(replace))
                        .node(
                                "unused",
                                List.of("second"),
                                () -> context -> fail("Deleted node ran"))
                        .node(
                                "future",
                                List.of("second"),
                                () -> context -> fail("Retired generation ran"))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("retired", graph));
            assertTrue(handle.await().isSucceed());
            var usage = sealed(handle);
            assertEquals(2, usage.appliedOperations());
            assertEquals(2, usage.generatedNodes());
            assertEquals(1, usage.generatedEdges());
            assertEquals(1, usage.maxNodeGeneration());
            assertEquals(
                    5,
                    usage.admittedNodes(),
                    "Deletion does not admit a new instance or refund the old one");
            assertEquals(3, usage.attemptRecords());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void failedCompilationConsumesOnlyProposalWorkAndCancellationKeepsAlreadyAppliedStructure()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var bad =
                GraphEvolutionRequest.subgraph(
                        "bad",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(
                                                        Map.of(
                                                                "id",
                                                                "bad",
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type", "unknown",
                                                                                "version",
                                                                                "1"))))))),
                        Values.empty());
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(bad))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("bad", graph));
            assertTrue(handle.await().isFailed());
            var usage = sealed(handle);
            assertEquals(1, usage.proposedOperations());
            assertEquals(bad.documentBytes(), usage.documentBytes());
            assertEquals(0, usage.appliedOperations());
            assertEquals(0, usage.generatedNodes());
            assertEquals(1, usage.attemptRecords());
        }
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var asynchronous =
                new TaskRegistry()
                        .registerVersion(
                                tasks.descriptors().get(0),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    entered.countDown();
                                                    return pending;
                                                });
        var capability =
                GraphEvolutionPolicy.builder(asynchronous, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var request =
                GraphEvolutionRequest.subgraph(
                        "pending",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(node("child", List.of()).asMap())))),
                        Values.empty());
        var cancel =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                capability,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("cancel", cancel));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var before = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(1, before.appliedOperations());
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            var usage = sealed(handle);
            assertEquals(before.generatedNodes(), usage.generatedNodes());
            assertEquals(2, usage.admittedNodes());
            pending.complete(TaskOutcome.result(Values.of("late", 99)));
            assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
        } finally {
            pending.complete(TaskOutcome.empty());
        }
    }

    @Test
    void staticJobsHaveNoFabricatedEvolutionLedger() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "static",
                                    ActorAgentGraph.builder()
                                            .node("n", List.of(), () -> context -> {})
                                            .build()));
            assertTrue(handle.await().isSucceed());
            assertTrue(handle.graphEvolutionUsage().isEmpty());
        }
    }

    @Test
    void ancestorDepthPlusGeneratedPrivateTemplatesIsCheckedBeforeAnyNewFactoryRuns()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = tasks(calls);
        var leaf =
                ActorAgentGraph.builder()
                        .node("leaf", List.of(), tasks.bind(UNIT, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var ref = graphs.publish("leaf", "1", "host.1", leaf, null).reference();
        var reference =
                Map.of(
                        "graphId",
                        ref.graphId(),
                        "graphVersion",
                        ref.graphVersion(),
                        "schemaVersion",
                        ref.schemaVersion(),
                        "definitionHash",
                        ref.definitionHash(),
                        "handlerVersion",
                        ref.handlerVersion());
        var row = new LinkedHashMap<>(node("new.root", List.of()).asMap());
        row.put("fanOuts", Map.of("hidden", Map.of("graphRef", reference)));
        var document =
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(row))));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .graphs(graphs)
                        .allowGraph(ref)
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .limits(GraphEvolutionLimits.defaults().toBuilder().maxDepth(2).build())
                        .build();
        assertEquals(
                2,
                policy.compile(document, GraphEvolutionMode.EXECUTE_SUBGRAPH, false)
                        .cost()
                        .templateDepth());
        var child =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "too.deep",
                                                                document,
                                                                Values.empty())))
                        .build();
        var outer =
                new FanOutDefinition(
                        "outer",
                        child,
                        new FanOutLimits(1, 1, 8, 1, 4096, 4096),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "outer",
                                List.of(),
                                outer,
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "outer",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty())))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("depth", graph));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.LIMIT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(
                    0,
                    calls.get(),
                    "The generated parent factory must not run before discovering its nested templates exceed the ancestor depth");
            var usage = sealed(handle);
            assertEquals(0, usage.generatedNodes());
            assertEquals(0, usage.appliedOperations());
            assertEquals(1, usage.proposedOperations());
            assertEquals(2, usage.admittedNodes());
        }
    }
}
