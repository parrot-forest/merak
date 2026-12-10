package merak.graph;

import merak.api.Task;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

class GraphPlanTest {
    private static final Supplier<Task> UNCALLED =
            new Supplier<>() {
                public Task get() {
                    throw new AssertionError("Compilation must not initialize tasks");
                }

                @Override
                public String toString() {
                    throw new AssertionError("Do not inspect a business factory");
                }

                @Override
                public boolean equals(Object other) {
                    throw new AssertionError("Do not compare a business factory");
                }

                @Override
                public int hashCode() {
                    throw new AssertionError("Do not hash a business factory");
                }
            };

    @Test
    void planIndexesForwardReferencesAndMultipleRootsWithoutCallingFactories() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("sink", List.of("node.7", "named"), UNCALLED, UNCALLED)
                        .node("node.7", List.of(), UNCALLED)
                        .node("named", List.of(), UNCALLED)
                        .node("isolated", List.of(), UNCALLED)
                        .build();
        var plan = graph.plan();
        assertSame(plan, graph.plan());
        assertEquals(
                List.of("sink", "node.7", "named", "isolated"),
                new ArrayList<>(plan.nodes().keySet()));
        assertEquals(List.of("node.7", "named", "isolated", "sink"), plan.topologicalOrder());
        assertEquals(List.of("node.7", "named", "isolated"), plan.roots());
        assertEquals(List.of("sink", "isolated"), plan.sinks());
        assertEquals(Map.of(7, "node.7"), plan.nodes().get("sink").integerInputs());
        assertEquals(0, plan.nodes().get("sink").declarationIndex());
        assertEquals(2, plan.nodes().get("sink").pipelineSize());
        assertEquals(List.of("sink"), plan.successors().get("node.7"));
        assertEquals(2, plan.edgeCount());
        assertEquals(5, plan.taskCount());
        assertEquals(List.of("node.7", "named"), graph.ancestors("sink"));
        var json = new com.fasterxml.jackson.databind.ObjectMapper().readTree(plan.toJson());
        assertEquals(17, json.get("formatVersion").intValue());
        assertEquals(4, json.get("nodes").size());
        assertEquals("node.7", json.at("/nodes/0/integerInputs/7").textValue());
        assertFalse(plan.toJson().contains("Supplier"));
        assertTrue(plan.toString().contains("nodes=4"));
    }

    @Test
    void planIsDeeplyReadOnlyAndBuilderMutationCannotChangeIt() {
        var inputs = new ArrayList<>(List.of("a"));
        var builder =
                ActorAgentGraph.builder()
                        .node("a", List.of(), UNCALLED)
                        .node("b", inputs, UNCALLED);
        var plan = builder.build().plan();
        inputs.clear();
        builder.node("c", List.of(), UNCALLED);
        assertEquals(2, plan.nodes().size());
        assertEquals(List.of("a"), plan.nodes().get("b").dependencies());
        assertThrows(UnsupportedOperationException.class, () -> plan.nodes().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> plan.nodes().get("b").dependencies().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> plan.nodes().get("b").integerInputs().clear());
        assertThrows(UnsupportedOperationException.class, () -> plan.successors().clear());
        assertThrows(UnsupportedOperationException.class, () -> plan.successors().get("a").clear());
        assertThrows(UnsupportedOperationException.class, () -> plan.topologicalOrder().clear());
        assertThrows(UnsupportedOperationException.class, () -> plan.roots().clear());
        assertThrows(UnsupportedOperationException.class, () -> plan.sinks().clear());
    }

    @Test
    void structuralEqualityIncludesDeclarationOrderDependenciesAndPipelineSize() {
        var first =
                ActorAgentGraph.builder()
                        .node("a", List.of(), UNCALLED)
                        .node("b", List.of("a"), UNCALLED)
                        .build()
                        .plan();
        var same =
                ActorAgentGraph.builder()
                        .node("a", List.of(), () -> context -> {})
                        .node("b", List.of("a"), UNCALLED)
                        .build()
                        .plan();
        assertEquals(first, same);
        assertEquals(first.hashCode(), same.hashCode());
        assertEquals(first.toJson(), same.toJson());
        assertNotEquals(first, null);
        assertNotEquals(first, "plan");
        assertNotEquals(
                first,
                ActorAgentGraph.builder()
                        .node("b", List.of("a"), UNCALLED)
                        .node("a", List.of(), UNCALLED)
                        .build()
                        .plan());
        assertNotEquals(
                first,
                ActorAgentGraph.builder()
                        .node("a", List.of(), UNCALLED)
                        .node("b", List.of(), UNCALLED)
                        .build()
                        .plan());
        assertNotEquals(
                first,
                ActorAgentGraph.builder()
                        .node("a", List.of(), UNCALLED)
                        .node("b", List.of("a"), UNCALLED, UNCALLED)
                        .build()
                        .plan());
    }

    @Test
    void codeAndJsonEnforceTheSameStructuralLimitsAndAliasValidation() {
        var defaults = GraphLimits.defaults();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(defaults.toBuilder().maxNodes(1).build())
                                .node("a", List.of(), UNCALLED)
                                .node("b", List.of(), UNCALLED)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(defaults.toBuilder().maxEdges(0).build())
                                .node("a", List.of(), UNCALLED)
                                .node("b", List.of("a"), UNCALLED)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(defaults.toBuilder().maxTasks(1).build())
                                .node("a", List.of(), UNCALLED)
                                .node("b", List.of(), UNCALLED)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(defaults.toBuilder().maxTasksPerNode(1).build())
                                .node("a", List.of(), UNCALLED, UNCALLED)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(defaults.toBuilder().maxIdentifierLength(1).build())
                                .node("long", List.of(), UNCALLED)
                                .build());
        var parser =
                new JsonGraphParser(
                        new TaskRegistry()
                                .registerVersion(
                                        merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                        config -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser.parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"1","tasks":[{"type":"noop","version":"1"}]},{"id":"node.1","tasks":[{"type":"noop","version":"1"}]},
                {"id":"sink","dependsOn":["1","node.1"],"tasks":[{"type":"noop","version":"1"}]}]}
                """));
        assertEquals(
                1,
                ActorAgentGraph.builder(defaults.toBuilder().maxEdges(0).build())
                        .node("a", List.of(), UNCALLED)
                        .build()
                        .plan()
                        .taskCount());
    }

    @Test
    void invalidLimitsAndManualNodePlanArgumentsAreRejected() {
        var defaults = GraphLimits.defaults();
        assertThrows(
                IllegalArgumentException.class, () -> defaults.toBuilder().maxNodes(0).build());
        assertThrows(
                IllegalArgumentException.class, () -> defaults.toBuilder().maxEdges(-1).build());
        assertThrows(
                IllegalArgumentException.class, () -> defaults.toBuilder().maxTasks(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> defaults.toBuilder().maxTasksPerNode(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> defaults.toBuilder().maxIdentifierLength(0).build());
        assertThrows(NullPointerException.class, () -> ActorAgentGraph.builder(null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphPlan.NodePlan(
                                "a",
                                -1,
                                List.of(),
                                Map.of(),
                                1,
                                java.util.Collections.nCopies(
                                        1, merak.graph.GraphPlan.TaskPlan.opaque()),
                                merak.graph.GraphPlan.BindingPlan.of(
                                        merak.graph.NodeBindings.none()),
                                1,
                                java.util.List.of(),
                                merak.graph.NodeExecutionPolicy.defaults().plan(),
                                merak.graph.NodeControls.defaults(),
                                java.util.Map.of(),
                                java.util.Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphPlan.NodePlan(
                                "a",
                                0,
                                List.of(),
                                Map.of(),
                                0,
                                java.util.Collections.nCopies(
                                        0, merak.graph.GraphPlan.TaskPlan.opaque()),
                                merak.graph.GraphPlan.BindingPlan.of(
                                        merak.graph.NodeBindings.none()),
                                0,
                                java.util.List.of(),
                                merak.graph.NodeExecutionPolicy.defaults().plan(),
                                merak.graph.NodeControls.defaults(),
                                java.util.Map.of(),
                                java.util.Map.of()));
    }
}
