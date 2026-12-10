package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimePatchOperationsTest {
    private static final TaskReference LEAF = new TaskReference("patch.operations.leaf", "1");

    private enum Operation {
        ADD_NODE,
        REMOVE_NODE,
        REPLACE_NODE,
        ADD_EDGE,
        REMOVE_EDGE,
        UPDATE_BINDINGS,
        REPLACE_REGION,
        COMBINED
    }

    private static Stream<Arguments> operations() {
        return Stream.of(false, true)
                .flatMap(
                        async ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Arrays.stream(Operation.values())
                                                                .map(
                                                                        op ->
                                                                                Arguments.of(
                                                                                        async,
                                                                                        policy,
                                                                                        op))));
    }

    private static Stream<Arguments> zeroEdges() {
        return Stream.of(false, true)
                .flatMap(
                        async ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(
                                                                        "add",
                                                                        "remove",
                                                                        "replace",
                                                                        "bindings",
                                                                        "edge",
                                                                        "bound-edge")
                                                                .map(
                                                                        op ->
                                                                                Arguments.of(
                                                                                        async,
                                                                                        policy,
                                                                                        op))));
    }

    private static Stream<Arguments> invalidOperations() {
        return Stream.of(false, true)
                .flatMap(
                        async ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(
                                                                        "duplicate",
                                                                        "remove-add",
                                                                        "dangling",
                                                                        "cycle",
                                                                        "bound-edge",
                                                                        "unknown-edge",
                                                                        "missing-version",
                                                                        "forbidden",
                                                                        "unknown-field",
                                                                        "remove-source",
                                                                        "replace-source",
                                                                        "replace-history")
                                                                .map(
                                                                        op ->
                                                                                Arguments.of(
                                                                                        async,
                                                                                        policy,
                                                                                        op))));
    }

    private static Values node(String id, List<String> dependencies, int value) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        LEAF.type(),
                                        "version",
                                        LEAF.version(),
                                        "config",
                                        Map.of("value", value)))));
    }

    private static Map<String, Object> output(String node) {
        return Map.of("from", "output", "node", node, "key", "x");
    }

    private static Values bindings(List<String> dependencies, String source) {
        return Values.copyOf(
                Map.of(
                        "dependsOn",
                        dependencies,
                        "inputBindings",
                        Map.of("answer", output(source))));
    }

    private static TaskRegistry tasks(AtomicInteger factories, AtomicInteger calls) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                LEAF,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        config -> {
                            factories.incrementAndGet();
                            return context -> {
                                calls.incrementAndGet();
                                int value = config.require("value", Integer.class);
                                if (context.boundInputs().get("history").isPresent()) {
                                    assertEquals(
                                            5,
                                            context.boundInputs()
                                                    .require("history", Integer.class));
                                    assertEquals(
                                            7,
                                            context.boundInputs().require("source", Integer.class));
                                    value += 12;
                                }
                                context.setOutput("x", value);
                            };
                        });
    }

    private static Supplier<Task> planner(boolean async, GraphEvolutionRequest request) {
        return async
                ? () ->
                        (AsyncTask)
                                context ->
                                        CompletableFuture.completedFuture(
                                                TaskOutcome.evolving(
                                                        Values.of("x", 7),
                                                        Values.of("planned", true),
                                                        request))
                : () ->
                        context -> {
                            context.setOutput("x", 7);
                            context.setResult("planned", true);
                            context.requestGraphEvolution(request);
                        };
    }

    private static Supplier<Task> old(AtomicInteger calls, int value) {
        return () ->
                context -> {
                    calls.incrementAndGet();
                    context.setOutput("x", value);
                };
    }

    private static MerakConfigurator configuration() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .maxMaterializedNodes(1)
                .queueCapacity(16)
                .build();
    }

    private static void released(MerakEngine engine) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.runningCompilationCount() != 0) {
            assertTrue(System.nanoTime() < end, "Patch resources retained after completion");
            Thread.sleep(1);
        }
    }

    @ParameterizedTest
    @MethodSource("operations")
    void allOperationsExecuteThroughOriginalOwnerAndPublishOnlyFinalStructure(
            boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy, Operation operation)
            throws Exception {
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var draft = new AtomicInteger();
        var spare = new AtomicInteger();
        var region = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(tasks(factories, calls), "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        List<String> originalDependencies =
                operation == Operation.REMOVE_EDGE
                        ? List.of("draft", "spare")
                        : operation == Operation.COMBINED
                                ? List.of("draft", "spare", "region")
                                : List.of("draft");
        List<String> finalDependencies = originalDependencies;
        int answer = 11, generated = 0, retired = 0;
        var patch = GraphPatch.builder();
        switch (operation) {
            case ADD_NODE -> {
                patch.addNode(node("review", List.of("planner"), 31));
                generated = 1;
            }
            case REMOVE_NODE -> {
                patch.removeNode("spare");
                retired = 1;
            }
            case REPLACE_NODE -> {
                patch.replaceNode(node("draft", List.of("planner"), 42));
                generated = 1;
                retired = 1;
                answer = 42;
            }
            case ADD_EDGE -> {
                patch.addEdge("spare", "deliver");
                finalDependencies = List.of("draft", "spare");
                retired = 1;
            }
            case REMOVE_EDGE -> {
                patch.removeEdge("spare", "deliver");
                finalDependencies = List.of("draft");
                retired = 1;
            }
            case UPDATE_BINDINGS -> {
                finalDependencies = List.of("draft", "spare");
                patch.updateBindings("deliver", bindings(finalDependencies, "spare"));
                answer = 13;
                retired = 1;
            }
            case REPLACE_REGION -> {
                patch.replaceRegion(
                        Set.of("draft"),
                        List.of(
                                node("review", List.of("planner"), 31),
                                node("compose", List.of("review"), 42)),
                        Map.of("deliver", bindings(List.of("compose"), "compose")));
                finalDependencies = List.of("compose");
                answer = 42;
                generated = 2;
                retired = 2;
            }
            case COMBINED -> {
                var review =
                        new LinkedHashMap<>(
                                node("review", List.of("history", "planner"), 31).asMap());
                review.put(
                        "inputBindings",
                        Map.of("history", output("history"), "source", output("planner")));
                patch.removeNode("spare")
                        .removeEdge("spare", "deliver")
                        .addNode(Values.copyOf(review))
                        .replaceNode(node("draft", List.of("review"), 42))
                        .removeEdge("draft", "deliver")
                        .addEdge("review", "deliver")
                        .updateBindings("deliver", bindings(List.of("region", "review"), "review"))
                        .replaceRegion(
                                Set.of("region"),
                                List.of(node("piece", List.of("draft"), 73)),
                                Map.of("deliver", bindings(List.of("piece", "review"), "piece")));
                finalDependencies = List.of("piece", "review");
                answer = 73;
                generated = 3;
                retired = 4;
            }
        }
        var request =
                GraphEvolutionRequest.patch("operations", 0, patch.build())
                        .withFailurePolicy(failurePolicy);
        var expectedInputs = Set.copyOf(finalDependencies);
        int expectedAnswer = answer;
        var originalBindings =
                NodeBindings.builder()
                        .input("answer", ValueBinding.required(ValueReference.output("draft", "x")))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("history", List.of(), () -> context -> context.setOutput("x", 5))
                        .evolvingNode(
                                "planner", List.of("history"), policy, planner(async, request))
                        .node("draft", List.of("planner"), old(draft, 11))
                        .node("spare", List.of("planner"), old(spare, 13))
                        .node("region", List.of("planner"), old(region, 17))
                        .boundNode(
                                "deliver",
                                originalDependencies,
                                originalBindings,
                                () ->
                                        context -> {
                                            assertEquals(expectedInputs, context.inputs().keySet());
                                            assertEquals(
                                                    expectedAnswer,
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                            context.setResult(
                                                    "answer",
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("patch.operations", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(expectedAnswer, result.result().get("answer", Integer.class).get());
            assertEquals(Boolean.TRUE, result.result().get("planned", Boolean.class).get());
            assertEquals(generated, factories.get());
            assertEquals(generated, calls.get());
            assertEquals(
                    operation == Operation.REPLACE_NODE
                                    || operation == Operation.REPLACE_REGION
                                    || operation == Operation.COMBINED
                            ? 0
                            : 1,
                    draft.get());
            assertEquals(
                    operation == Operation.REMOVE_NODE || operation == Operation.COMBINED ? 0 : 1,
                    spare.get());
            assertEquals(operation == Operation.COMBINED ? 0 : 1, region.get());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(1, topology.revision());
            assertEquals(retired, topology.retired().size());
            assertEquals(
                    expectedInputs,
                    Set.copyOf(topology.plan().nodes().get("deliver").dependencies()));
            for (var instance : topology.retired().values()) {
                assertEquals(NodeState.PENDING, instance.node().state());
                assertEquals(0, instance.node().identity().generation());
                var replacement = topology.active().get(instance.node().identity().nodeId());
                if (replacement != null) {
                    assertNotEquals(instance.instanceId(), replacement.instanceId());
                    assertEquals(1, replacement.node().identity().generation());
                }
            }
            assertEquals(6, graph.nodes().size());
            assertEquals(
                    Set.copyOf(originalDependencies), graph.nodes().get("deliver").dependencies());
            assertSame(graph.plan(), handle.plan().orElseThrow());
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertTrue(receipt.succeeded());
            assertEquals(1L, receipt.result().require("topologyRevision", Long.class));
            if (operation == Operation.ADD_NODE)
                assertEquals(31, result.outputs().get("review").require("x", Integer.class));
            if (operation == Operation.COMBINED)
                assertEquals(43, result.outputs().get("review").require("x", Integer.class));
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            released(engine);
        }
    }

    @ParameterizedTest
    @MethodSource("zeroEdges")
    void zeroEdgeBudgetAllowsEdgelessChangesDespiteExistingBaseEdgesAndRejectsNewEdges(
            boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy, String operation)
            throws Exception {
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxEdgesPerProposal(0)
                        .maxTotalEdges(0)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks(factories, calls), "handlers.zero")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .limits(limits)
                        .build();
        var patch =
                switch (operation) {
                    case "add" -> GraphPatch.builder().addNode(node("new", List.of(), 42)).build();
                    case "remove" -> GraphPatch.builder().removeNode("future").build();
                    case "replace" ->
                            GraphPatch.builder().replaceNode(node("future", List.of(), 42)).build();
                    case "bindings" ->
                            GraphPatch.builder()
                                    .updateBindings("future", Values.of("dependsOn", List.of()))
                                    .build();
                    case "edge" ->
                            GraphPatch.builder()
                                    .addNode(node("new", List.of("planner"), 42))
                                    .build();
                    case "bound-edge" ->
                            GraphPatch.builder()
                                    .updateBindings(
                                            "future",
                                            Values.copyOf(
                                                    Map.of(
                                                            "inputBindings",
                                                            Map.of("answer", output("planner")))))
                                    .build();
                    default -> throw new AssertionError(operation);
                };
        boolean rejected = operation.equals("edge") || operation.equals("bound-edge");
        var request =
                GraphEvolutionRequest.patch("zero", 0, patch).withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .node("history", List.of(), () -> context -> context.setOutput("x", 5))
                        .evolvingNode(
                                "planner", List.of("history"), policy, planner(async, request))
                        .node("future", List.of("planner"), old(oldCalls, 11))
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("patch.zero", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            boolean failed = rejected;
            assertEquals(!failed, result.isSucceed(), () -> String.valueOf(result.cause()));
            var topology = handle.topologySnapshots().get("/");
            assertEquals(rejected ? 0 : 1, topology.revision());
            assertEquals(rejected || operation.equals("add") ? 0 : 1, topology.retired().size());
            assertEquals(
                    operation.equals("add") || operation.equals("replace") ? 1 : 0,
                    factories.get());
            assertEquals(factories.get(), calls.get());
            assertEquals(
                    failed || operation.equals("remove") || operation.equals("replace") ? 0 : 1,
                    oldCalls.get());
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(0, usage.generatedEdges());
            assertEquals(rejected ? 0 : 1, usage.appliedOperations());
            assertEquals(0, usage.reservedCandidateNodes());
            assertEquals(rejected ? 0 : 1, usage.generatedNodes());
            assertEquals(
                    3 + (!rejected && !operation.equals("remove") ? 1 : 0), usage.admittedNodes());
            var fact = handle.graphEvolutions(8, 65536).operations().get(0);
            assertEquals(!rejected, fact.accepted());
            if (rejected) {
                assertEquals(Optional.of(GraphEvolutionException.Reason.LIMIT), fact.reason());
                if (failed)
                    assertEquals(
                            GraphEvolutionException.Reason.LIMIT,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                else
                    assertEquals(
                            Optional.of(GraphEvolutionException.Reason.LIMIT),
                            GraphEvolutionResult.from(result.outputs().get("planner"))
                                    .failureReason());
            }
            assertEquals(Set.of("planner"), graph.nodes().get("future").dependencies());
            released(engine);
        }
    }

    @ParameterizedTest
    @MethodSource("invalidOperations")
    void invalidTransactionNeverInstallsItsOtherwiseValidAddedNodeOrMutatesHistory(
            boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy, String operation)
            throws Exception {
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var delivered = new AtomicInteger();
        var tasks = tasks(factories, calls);
        var denied = new TaskReference("patch.operations.denied", "1");
        tasks.registerVersion(
                new TaskDescriptor(
                        denied,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored -> {
                    fail("Forbidden factory created");
                    return context -> {};
                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.invalid")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch = GraphPatch.builder().addNode(node("candidate", List.of("planner"), 42));
        var expected = GraphEvolutionException.Reason.INVALID_DOCUMENT;
        switch (operation) {
            case "duplicate" ->
                    patch.replaceNode(node("draft", List.of("planner"), 42))
                            .replaceNode(node("draft", List.of("planner"), 73));
            case "remove-add" ->
                    patch.removeNode("draft").addNode(node("draft", List.of("planner"), 42));
            case "dangling" -> patch.removeNode("draft");
            case "cycle" -> {
                patch.addEdge("deliver", "draft");
                expected = GraphEvolutionException.Reason.CYCLE;
            }
            case "bound-edge" -> patch.removeEdge("draft", "deliver");
            case "unknown-edge" -> patch.addEdge("absent", "deliver");
            case "missing-version", "forbidden" -> {
                var definition = new LinkedHashMap<>(node("draft", List.of("planner"), 42).asMap());
                definition.put(
                        "tasks",
                        operation.equals("missing-version")
                                ? List.of(Map.of("type", LEAF.type()))
                                : List.of(
                                        Map.of(
                                                "type",
                                                denied.type(),
                                                "version",
                                                denied.version())));
                patch.replaceNode(Values.copyOf(definition));
                expected =
                        operation.equals("missing-version")
                                ? GraphEvolutionException.Reason.INVALID_DOCUMENT
                                : GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY;
            }
            case "unknown-field" -> {
                var definition = new LinkedHashMap<>(node("draft", List.of("planner"), 42).asMap());
                definition.put("runtimeClass", "private_secret");
                patch.replaceNode(Values.copyOf(definition));
            }
            case "remove-source" -> {
                patch.removeNode("planner")
                        .replaceNode(node("draft", List.of("history"), 42))
                        .updateBindings("candidate", Values.of("dependsOn", List.of("history")));
                expected = GraphEvolutionException.Reason.INVALID_BOUNDARY;
            }
            case "replace-source" -> {
                patch.replaceNode(node("planner", List.of("history"), 42));
                expected = GraphEvolutionException.Reason.INVALID_BOUNDARY;
            }
            case "replace-history" -> {
                patch.replaceNode(node("history", List.of(), 42));
                expected = GraphEvolutionException.Reason.TARGET_STARTED;
            }
            default -> throw new AssertionError(operation);
        }
        var request =
                GraphEvolutionRequest.patch("invalid", 0, patch.build())
                        .withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .node("history", List.of(), () -> context -> context.setOutput("x", 5))
                        .evolvingNode(
                                "planner", List.of("history"), policy, planner(async, request))
                        .node("draft", List.of("planner"), old(oldCalls, 11))
                        .boundNode(
                                "deliver",
                                List.of("draft"),
                                NodeBindings.builder()
                                        .input(
                                                "answer",
                                                ValueBinding.required(
                                                        ValueReference.output("draft", "x")))
                                        .build(),
                                () ->
                                        context -> {
                                            delivered.incrementAndGet();
                                            assertEquals(
                                                    11,
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                            context.setResult("answer", 11);
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("patch.invalid", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            boolean failed =
                    failurePolicy == GraphEvolutionRequest.FailurePolicy.FAIL_NODE
                            || operation.equals("forbidden");
            assertEquals(!failed, result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(0, factories.get());
            assertEquals(0, calls.get());
            assertEquals(failed ? 0 : 1, oldCalls.get());
            assertEquals(failed ? 0 : 1, delivered.get());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(0, topology.revision());
            assertTrue(topology.retired().isEmpty());
            assertEquals(graph.nodes().keySet(), topology.active().keySet());
            assertEquals(NodeState.SUCCEEDED, topology.active().get("history").node().state());
            topology.active()
                    .values()
                    .forEach(instance -> assertEquals(0, instance.node().identity().generation()));
            var fact = handle.graphEvolutions(8, 65536).operations().get(0);
            assertFalse(fact.accepted());
            assertEquals(GraphEvolutionSnapshot.Phase.REJECTED, fact.phase());
            assertEquals(Optional.of(expected), fact.reason());
            if (failed)
                assertEquals(
                        expected,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            else {
                assertEquals(11, result.result().get("answer", Integer.class).get());
                assertEquals(
                        Optional.of(expected),
                        GraphEvolutionResult.from(result.outputs().get("planner")).failureReason());
            }
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(0, usage.appliedOperations());
            assertEquals(0, usage.generatedNodes());
            assertEquals(0, usage.generatedEdges());
            assertEquals(0, usage.reservedCandidateNodes());
            assertEquals(4, graph.nodes().size());
            assertEquals(Set.of("planner"), graph.nodes().get("draft").dependencies());
            released(engine);
        }
    }
}
