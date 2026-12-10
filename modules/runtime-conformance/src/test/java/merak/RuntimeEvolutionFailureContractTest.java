package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionFailureContractTest {
    private static final TaskReference UNIT = new TaskReference("contract.unit", "1");
    private static final int OUTPUT_LIMIT = 2048;

    private static TaskRegistry registry(AtomicInteger factories, Task task) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                UNIT,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            factories.incrementAndGet();
                            return task;
                        });
    }

    private static Map<String, Object> node(String id) {
        return Map.of(
                "id", id, "tasks", List.of(Map.of("type", UNIT.type(), "version", UNIT.version())));
    }

    private static GraphDocument document(Map<String, Object> extras) {
        var row = new LinkedHashMap<String, Object>();
        row.put("schemaVersion", 1);
        row.put("nodes", List.of(node("child")));
        row.putAll(extras);
        return GraphDocument.of(Values.copyOf(row));
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode, GraphDocument document) {
        return (mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "contract",
                                0,
                                GraphPatch.builder().addNode(Values.copyOf(node("child"))).build())
                        : new GraphEvolutionRequest(
                                "contract",
                                mode,
                                0,
                                document,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null))
                .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
    }

    private static ActorAgentGraph graph(
            GraphEvolutionPolicy policy, GraphEvolutionRequest request, AtomicInteger after) {
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request));
        if (request.mode() != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node("after", List.of("planner"), () -> context -> after.incrementAndGet());
        return builder.build();
    }

    private static void failed(MerakJobResult result, GraphEvolutionException.Reason expected) {
        assertTrue(
                result.isFailed(),
                () -> "Expected hard failure " + expected + ", got " + result.status());
        assertEquals(
                expected, assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void proposalBudgetFailureCannotBecomeASuccessfulOutcome(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(1)
                                        .build())
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "proposal.limit",
                                    graph(policy, request(mode, document(Map.of())), after)));
            failed(handle.await(), GraphEvolutionException.Reason.LIMIT);
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
            assertEquals(0, factories.get());
            assertEquals(0, after.get());
        }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void authorizationDenialCannotBecomeASuccessfulOutcome(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var checks = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("contract.permission", "1"),
                        Duration.ofSeconds(5),
                        Optional.empty(),
                        request -> {
                            checks.incrementAndGet();
                            return false;
                        });
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .authorization(authorization)
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "authorization.denied",
                                    graph(policy, request(mode, document(Map.of())), after)));
            failed(handle.await(), GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
            assertEquals(1, checks.get());
            assertEquals(0, factories.get());
            assertEquals(0, after.get());
            var snapshot = handle.graphEvolutions(10, 65536).operations().get(0);
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY),
                    snapshot.reason());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void oversizedChildReceiptFailsAfterAdmissionAndPreservesLimitReason(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(
                                registry(
                                        factories,
                                        context ->
                                                context.setOutput(
                                                        "large", "x".repeat(OUTPUT_LIMIT * 2))),
                                "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(OUTPUT_LIMIT)
                                        .build())
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "output.limit",
                                    graph(policy, request(mode, document(Map.of())), after)));
            failed(handle.await(), GraphEvolutionException.Reason.LIMIT);
            assertEquals(1, factories.get());
            assertEquals(0, after.get());
            var snapshot = handle.graphEvolutions(10, 65536).operations().get(0);
            assertTrue(snapshot.accepted());
            assertEquals(Optional.of(GraphEvolutionException.Reason.LIMIT), snapshot.reason());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void inputSchemaRejectionIsRepairableAndInvokesNoChildFactory(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var doc =
                document(
                        Map.of(
                                "inputSchema",
                                Map.of("type", "object", "required", List.of("seed"))));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("schema.repair", graph(policy, request(mode, doc), after)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(0, factories.get());
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.INPUT_CONTRACT),
                    receipt.failureReason());
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void missingExplicitParameterBindingRejectsTheWholeCandidateBeforeAnyFactory(
            GraphEvolutionMode mode) throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var child = new LinkedHashMap<>(node("bound"));
        child.put(
                "inputBindings",
                Map.of("seed", Map.of("from", "parameter", "key", "missing", "required", true)));
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(node("independent"), child))));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "missing.parameter", graph(policy, request(mode, doc), after)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.INPUT_CONTRACT),
                    receipt.failureReason());
            assertEquals(0, factories.get());
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void ordinaryExecutionFailureStillReturnsAnExplicitErrorReceipt(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(
                                registry(
                                        factories,
                                        context -> {
                                            throw new IllegalStateException("ordinary failure");
                                        }),
                                "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "ordinary.outcome",
                                    graph(policy, request(mode, document(Map.of())), after)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, factories.get());
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(GraphEvolutionResult.Status.EXECUTION_FAILED, receipt.status());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.EXECUTION_FAILED),
                    receipt.failureReason());
            assertEquals(0, receipt.outputs().size());
            assertEquals(0, receipt.result().size());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void nestedHardFailureKeepsItsReasonThroughTheAlreadyAcceptedOuterOperation(
            GraphEvolutionMode mode) throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var nested =
                GraphEvolutionRequest.subgraph("nested", document(Map.of()), Values.empty())
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var policy =
                GraphEvolutionPolicy.builder(
                                registry(
                                        factories,
                                        context -> context.requestGraphEvolution(nested)),
                                "host.1")
                        .allowTask(UNIT)
                        .modes(EnumSet.of(mode, GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxOperationsPerRun(1)
                                        .build())
                        .build();
        var child = new LinkedHashMap<>(node("child"));
        child.put("inheritEvolution", true);
        var doc =
                GraphDocument.of(
                        Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(child))));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("nested.hard", graph(policy, request(mode, doc), after)));
            failed(handle.await(), GraphEvolutionException.Reason.LIMIT);
            assertEquals(1, factories.get());
            assertEquals(0, after.get());
            var snapshot = handle.graphEvolutions(10, 65536).operations().get(0);
            assertTrue(snapshot.accepted());
            assertEquals(Optional.of(GraphEvolutionException.Reason.LIMIT), snapshot.reason());
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
        }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void parentOutputByteLimitCannotBeHiddenAndPatchRemainsAtomic(GraphEvolutionMode mode)
            throws Exception {
        var factories = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(OUTPUT_LIMIT)
                                        .build())
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            context.setOutput(
                                                    "large", "x".repeat(OUTPUT_LIMIT * 2));
                                            context.requestGraphEvolution(
                                                    request(mode, document(Map.of())));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("parent.output.limit", graph));
            failed(handle.await(), GraphEvolutionException.Reason.LIMIT);
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 0 : 1, factories.get());
            if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                assertFalse(handle.topologySnapshots().get("/").active().containsKey("child"));
                assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void generatedParametersAreFrozenExplicitAndIsolatedAndGraphProjectionIsApplied(
            GraphEvolutionMode mode) throws Exception {
        var factories = new AtomicInteger();
        var values = new ArrayList<>(List.of(42));
        var policy =
                GraphEvolutionPolicy.builder(
                                registry(
                                        factories,
                                        context -> {
                                            assertEquals(
                                                    Set.of("payload"),
                                                    context.parameters().asMap().keySet());
                                            assertEquals(
                                                    List.of(42),
                                                    context.parameters()
                                                            .require("payload", List.class));
                                            assertThrows(
                                                    UnsupportedOperationException.class,
                                                    () ->
                                                            context.parameters()
                                                                    .require("payload", List.class)
                                                                    .clear());
                                            assertTrue(context.inputs().isEmpty());
                                            assertEquals(0, context.inheritedResult().size());
                                            context.setOutput("answer", 42);
                                            context.setResult("private.child", 99);
                                        }),
                                "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var row = new LinkedHashMap<>(node("child"));
        row.put("outputSchema", Map.of("required", List.of("answer")));
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "inputSchema",
                                        Map.of(
                                                "required",
                                                List.of("payload"),
                                                "additionalProperties",
                                                true),
                                        "nodes",
                                        List.of(row),
                                        "outputMapping",
                                        Map.of(
                                                "visible",
                                                Map.of(
                                                        "from", "output", "node", "child", "key",
                                                        "answer")))));
        var request =
                new GraphEvolutionRequest(
                        "isolated",
                        mode,
                        0,
                        doc,
                        Values.of("payload", values),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null);
        values.set(0, 0);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "before",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setOutput("private.parent", 7);
                                            context.setResult("private.ancestor", 8);
                                        })
                        .evolvingNode(
                                "planner",
                                List.of("before"),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("isolated.parameters", graph)
                                    .withParameters(Values.of("parent.secret", 9)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, factories.get());
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(Values.of("visible", 42), receipt.result());
            assertFalse(receipt.result().get("private.child").isPresent());
            assertFalse(receipt.result().get("private.ancestor").isPresent());
        }
    }

    @Test
    void previousSuccessDoesNotRefundCumulativeOperationBudgetForReturnOutcome() throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(registry(factories, context -> {}), "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxOperationsPerRun(1)
                                        .build())
                        .build();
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
                                                                "first",
                                                                document(Map.of()),
                                                                Values.empty())))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        request(
                                                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                                document(Map.of()))))
                        .node("after", List.of("second"), () -> context -> after.incrementAndGet())
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("cumulative.limit", graph));
            failed(handle.await(), GraphEvolutionException.Reason.LIMIT);
            assertEquals(1, factories.get());
            assertEquals(0, after.get());
            assertEquals(NodeState.SUCCEEDED, handle.nodeSnapshots().get("first").state());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("second").state());
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
        }
    }

    static java.util.stream.Stream<Arguments> interruptions() {
        return java.util.stream.Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        java.util.stream.Stream.of(
                                                                        "cancel",
                                                                        "close",
                                                                        "deadline")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        policy,
                                                                                        kind))));
    }

    @ParameterizedTest
    @MethodSource("interruptions")
    void acceptedAsyncGraphCannotPublishLateSuccessAfterCancellationCloseOrDeadline(
            GraphEvolutionMode mode, GraphEvolutionRequest.FailurePolicy failurePolicy, String kind)
            throws Exception {
        var factories = new AtomicInteger();
        var after = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var policy =
                GraphEvolutionPolicy.builder(
                                registry(
                                        factories,
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    entered.countDown();
                                                    return pending;
                                                }),
                                "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build());
        try {
            var job =
                    MerakJob.of(
                            "async.interruption",
                            graph(
                                    policy,
                                    request(mode, document(Map.of()))
                                            .withFailurePolicy(failurePolicy),
                                    after));
            if (kind.equals("deadline")) job = job.withTimeout(Duration.ofSeconds(2));
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            if (kind.equals("cancel")) assertTrue(handle.cancel());
            else if (kind.equals("close")) engine.close();
            var terminal = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(
                    kind.equals("deadline")
                            ? MerakJobResult.Status.TIMED_OUT
                            : MerakJobResult.Status.CANCELLED,
                    terminal.status());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (!handle.graphEvolutionUsage()
                                        .map(GraphEvolutionUsage::sealed)
                                        .orElse(false)
                                || engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().retainedAttemptRecords() != 0)
                            Thread.sleep(1);
                    });
            var usage = handle.graphEvolutionUsage().orElseThrow();
            var topology = handle.topologySnapshots();
            var snapshots = handle.nodeSnapshots();
            assertTrue(pending.complete(TaskOutcome.result(Values.of("late", 99))));
            assertSame(terminal, handle.completion().toCompletableFuture().get());
            assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
            assertEquals(topology, handle.topologySnapshots());
            assertEquals(snapshots, handle.nodeSnapshots());
            assertEquals(1, factories.get());
            assertEquals(0, after.get());
            assertFalse(terminal.result().get("late").isPresent());
        } finally {
            pending.complete(TaskOutcome.empty());
            engine.close();
        }
    }
}
