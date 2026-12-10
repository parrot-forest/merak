package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.util.*;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

class GraphPatchTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");
    private static final Supplier<Task> HOST =
            new Supplier<>() {
                @Override
                public Task get() {
                    throw new AssertionError("Compilation invoked host factory");
                }

                @Override
                public int hashCode() {
                    throw new AssertionError("Compilation invoked host hashCode");
                }

                @Override
                public boolean equals(Object other) {
                    throw new AssertionError("Compilation invoked host equals");
                }

                @Override
                public String toString() {
                    throw new AssertionError("Compilation invoked host toString");
                }
            };

    private static GraphEvolutionPolicy policy() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError(
                                            "Compilation created a generated task");
                                });
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static ActorAgentGraph base() {
        return ActorAgentGraph.builder()
                .node("source", List.of(), HOST)
                .node("draft", List.of("source"), HOST)
                .node("deliver", List.of("draft"), HOST)
                .build();
    }

    private static Values node(String id, String dependency) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        List.of(dependency),
                        "tasks",
                        List.of(Map.of("type", "unit", "version", "1"))));
    }

    @Test
    void regionCompilesAgainstRealHostNodesAndRebindsOriginalDownstreamWithoutCreatingFactories() {
        var original = base();
        var patch =
                GraphPatch.builder()
                        .replaceRegion(
                                Set.of("draft"),
                                List.of(node("verify", "source"), node("compose", "verify")),
                                Map.of("deliver", Values.of("dependsOn", List.of("compose"))))
                        .build();
        var compiled = policy().compilePatch(patch, original, false);
        assertEquals(
                List.of("source", "deliver", "verify", "compose"),
                List.copyOf(compiled.graph().nodes().keySet()));
        assertSame(original.nodes().get("source"), compiled.graph().nodes().get("source"));
        assertSame(HOST, compiled.graph().nodes().get("deliver").pipeline().get(0));
        assertEquals(Set.of("compose"), compiled.graph().nodes().get("deliver").dependencies());
        assertEquals(List.of("source", "draft", "deliver"), List.copyOf(original.nodes().keySet()));
        assertEquals(1, compiled.tasks().size());
        assertEquals(Set.of("draft", "verify", "compose", "deliver"), compiled.touchedNodes());
    }

    @Test
    void nodeAndEdgeOperationsPermitIntermediateMissingReferencesAndValidateFinalGraph() {
        var base = base();
        var patch =
                GraphPatch.builder()
                        .addNode(node("review", "source"))
                        .removeEdge("draft", "deliver")
                        .addEdge("review", "deliver")
                        .removeNode("draft")
                        .build();
        var compiled = policy().compilePatch(patch, base, false);
        assertEquals(Set.of("review"), compiled.graph().nodes().get("deliver").dependencies());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder().removeNode("draft").build(),
                                        base,
                                        false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder().addEdge("deliver", "source").build(),
                                        base,
                                        false));
    }

    @Test
    void replacementUsesExactVersionCapabilitiesAndPreservesConfigurationTypes() {
        var data = new LinkedHashMap<>(node("draft", "source").asMap());
        data.put(
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                "unit",
                                "version",
                                "1",
                                "config",
                                Map.of("number", new BigDecimal("1.2500")))));
        var compiled =
                policy().compilePatch(
                                GraphPatch.builder().replaceNode(Values.copyOf(data)).build(),
                                base(),
                                false);
        assertEquals(Set.of("draft"), compiled.replacedNodes());
        var binding = (TaskBinding) compiled.graph().nodes().get("draft").pipeline().get(0);
        assertEquals(new BigDecimal("1.2500"), binding.configuration().get("number").orElseThrow());
        var bad = new LinkedHashMap<>(data);
        bad.put("tasks", List.of(Map.of("type", "forbidden", "version", "1")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder()
                                                .replaceNode(Values.copyOf(bad))
                                                .build(),
                                        base(),
                                        false));
    }

    @Test
    void bindingUpdatesRequireExplicitDependencyRebindingAndNeverReplaceMissingInputWithNull() {
        var bindings =
                NodeBindings.builder()
                        .input("x", ValueBinding.required(ValueReference.output("draft", "x")))
                        .build();
        var base =
                ActorAgentGraph.builder()
                        .node("source", List.of(), HOST)
                        .node("draft", List.of("source"), HOST)
                        .boundNode("deliver", List.of("draft"), bindings, HOST)
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder().removeEdge("draft", "deliver").build(),
                                        base,
                                        false));
        var patch =
                GraphPatch.builder()
                        .addNode(node("review", "source"))
                        .updateBindings(
                                "deliver",
                                Values.copyOf(
                                        Map.of(
                                                "dependsOn",
                                                List.of("review"),
                                                "inputBindings",
                                                Map.of(
                                                        "x",
                                                        Map.of(
                                                                "from", "output", "node", "review",
                                                                "key", "x")))))
                        .removeNode("draft")
                        .build();
        assertEquals(
                Set.of("review"),
                policy().compilePatch(patch, base, false)
                        .graph()
                        .nodes()
                        .get("deliver")
                        .dependencies());
    }

    @Test
    void strictEnvelopeAndOperationsCannotCarryUnknownControlsOrObjects() {
        assertThrows(IllegalArgumentException.class, () -> GraphPatch.builder().build());
        var patch = GraphPatch.builder().removeNode("draft").build();
        assertEquals(patch, GraphPatch.of(patch.toValues()));
        var data = new LinkedHashMap<>(patch.toValues().asMap());
        data.put("unknown", true);
        assertThrows(IllegalArgumentException.class, () -> GraphPatch.of(Values.copyOf(data)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphPatch.parse(
                                "{\"patchVersion\":1,\"operations\":[{\"op\":\"runJava\",\"code\":\"anything\"}]}"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphPatch.builder()
                                .updateBindings("deliver", Values.of("inheritEvolution", true))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphPatch.builder().addNode(Values.of("id", HOST)).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder().removeNode("missing").build(),
                                        base(),
                                        false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy().compilePatch(
                                        GraphPatch.builder()
                                                .removeNode("draft")
                                                .removeNode("draft")
                                                .build(),
                                        base(),
                                        false));
    }

    @Test
    void requestSeparatesPatchFromDocumentAndRetainsExistingDocumentConstructor() {
        var patch = GraphPatch.builder().removeNode("draft").build();
        var request = GraphEvolutionRequest.patch("change", 4, patch);
        assertEquals(patch.contentHash(), request.contentHash());
        assertEquals(4, request.expectedTopologyRevision());
        assertNull(request.document());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphEvolutionRequest(
                                "x",
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                null,
                                Values.of("private", true),
                                patch,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null));
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(node("n", "source").asMap()))));
        assertNotNull(
                new GraphEvolutionRequest(
                        "legacy",
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        0,
                        doc,
                        Values.empty(),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphEvolutionRequest(
                                "x",
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                doc,
                                Values.empty(),
                                patch,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null));
    }
}
