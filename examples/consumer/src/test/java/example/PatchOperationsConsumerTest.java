package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class PatchOperationsConsumerTest {
    private static final TaskReference LEAF = new TaskReference("consumer.patch.leaf", "1");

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

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void installedJarExecutesAllSevenOperationsTogetherInRootOrIsolatedSiblingScopes(
            boolean async, boolean nested) throws Exception {
        assertTrue(GraphPatch.class.getResource("GraphPatch.class").toString().startsWith("jar:"));
        var factories = new AtomicInteger();
        var executions = new AtomicInteger();
        var delivered = new AtomicInteger();
        var tasks =
                new TaskRegistry()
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
                                        executions.incrementAndGet();
                                        int value = config.require("value", Integer.class);
                                        if (context.boundInputs().get("history").isPresent()) {
                                            assertEquals(
                                                    5,
                                                    context.boundInputs()
                                                            .require("history", Integer.class));
                                            assertEquals(
                                                    7,
                                                    context.boundInputs()
                                                            .require("source", Integer.class));
                                            value += 12;
                                        }
                                        context.setOutput("x", value);
                                    };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var review = new LinkedHashMap<>(node("review", List.of("history", "planner"), 31).asMap());
        review.put(
                "inputBindings", Map.of("history", output("history"), "source", output("planner")));
        var patch =
                GraphPatch.builder()
                        .removeNode("spare")
                        .removeEdge("spare", "deliver")
                        .addNode(Values.copyOf(review))
                        .replaceNode(node("draft", List.of("review"), 42))
                        .removeEdge("draft", "deliver")
                        .addEdge("review", "deliver")
                        .updateBindings("deliver", bindings(List.of("region", "review"), "review"))
                        .replaceRegion(
                                Set.of("region"),
                                List.of(node("compose", List.of("draft"), 73)),
                                Map.of(
                                        "deliver",
                                        bindings(List.of("compose", "review"), "compose")))
                        .build();
        var request = GraphEvolutionRequest.patch("all.operations", 0, patch);
        Supplier<Task> planner =
                async
                        ? () ->
                                (AsyncTask)
                                        context ->
                                                CompletableFuture.completedFuture(
                                                        TaskOutcome.evolving(
                                                                Values.of("x", 7),
                                                                Values.empty(),
                                                                request))
                        : () ->
                                context -> {
                                    context.setOutput("x", 7);
                                    context.requestGraphEvolution(request);
                                };
        Supplier<Task> obsolete =
                () -> {
                    fail("An obsolete task factory ran");
                    return context -> {};
                };
        var body =
                ActorAgentGraph.builder()
                        .node("history", List.of(), () -> context -> context.setOutput("x", 5))
                        .evolvingNode("planner", List.of("history"), policy, planner)
                        .node("draft", List.of("planner"), obsolete)
                        .node("spare", List.of("planner"), obsolete)
                        .node("region", List.of("planner"), obsolete)
                        .boundNode(
                                "deliver",
                                List.of("draft", "spare", "region"),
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
                                                    Set.of("compose", "review"),
                                                    context.inputs().keySet());
                                            assertEquals(
                                                    43,
                                                    context.input("review")
                                                            .require("x", Integer.class));
                                            assertEquals(
                                                    73,
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                            context.setResult("answer", 73);
                                        })
                        .build();
        var definition =
                new FanOutDefinition(
                        "children",
                        body,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                nested
                        ? ActorAgentGraph.builder()
                                .fanOutNode(
                                        "outer",
                                        List.of(),
                                        definition,
                                        () ->
                                                context ->
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "children",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "one",
                                                                                        Values
                                                                                                .empty()),
                                                                                new FanOutItem(
                                                                                        "two",
                                                                                        Values
                                                                                                .empty())))))
                                .build()
                        : body;
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("consumer.patch", graph));
            var result = handle.completion().toCompletableFuture().get(15, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            int scopes = nested ? 2 : 1;
            if (nested) {
                var children = FanOutResult.from(result.outputs().get("outer"));
                assertEquals(2, children.items().size());
                children.items()
                        .forEach(
                                child -> {
                                    assertEquals(NodeState.SUCCEEDED, child.state());
                                    assertEquals(
                                            73, child.result().require("answer", Integer.class));
                                });
                var root = handle.topologySnapshots().get("/");
                assertEquals(0, root.revision());
                assertTrue(root.retired().isEmpty());
                assertEquals(Set.of("outer"), root.active().keySet());
            } else assertEquals(73, result.result().get("answer", Integer.class).get());
            assertEquals(scopes * 3, factories.get());
            assertEquals(factories.get(), executions.get());
            assertEquals(scopes, delivered.get());
            var snapshots =
                    handle.topologySnapshots().values().stream()
                            .filter(scope -> scope.active().containsKey("planner"))
                            .toList();
            assertEquals(scopes, snapshots.size());
            for (var topology : snapshots) {
                assertEquals(1, topology.revision());
                assertEquals(4, topology.retired().size());
                assertEquals(
                        Set.of("history", "planner", "draft", "review", "compose", "deliver"),
                        topology.active().keySet());
                assertEquals(
                        Set.of("compose", "review"),
                        Set.copyOf(topology.plan().nodes().get("deliver").dependencies()));
                assertEquals(1, topology.active().get("draft").node().identity().generation());
                assertEquals(1, topology.active().get("deliver").node().identity().generation());
                topology.retired()
                        .values()
                        .forEach(
                                instance ->
                                        assertEquals(NodeState.PENDING, instance.node().state()));
            }
            assertEquals(
                    snapshots.size(),
                    snapshots.stream()
                            .map(scope -> scope.active().get("draft").instanceId())
                            .distinct()
                            .count());
            assertEquals(
                    Set.of("draft", "spare", "region"), body.nodes().get("deliver").dependencies());
            assertEquals(6, body.nodes().size());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (!handle.graphEvolutionUsage()
                                        .map(GraphEvolutionUsage::sealed)
                                        .orElse(false)
                                || engine.activeJobCount() != 0
                                || engine.resourceStatistics().admittedNodes() != 0)
                            Thread.sleep(1);
                    });
            assertEquals(scopes, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes());
        }
    }
}
