package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.Task;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class GraphTest {
    private static final Supplier<Task> NOOP = () -> context -> {};

    @Test
    void permitsForwardReferencesSparseIdsAndDisconnectedComponents() {
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node("last.999", List.of("first-20"), NOOP)
                        .node("independent", List.of(), NOOP)
                        .node("first-20", List.of(), NOOP)
                        .build();
        assertEquals(3, graph.nodes().size());
        assertEquals(
                List.of("last.999", "independent", "first-20"),
                new ArrayList<>(graph.nodes().keySet()));
        assertThrows(UnsupportedOperationException.class, () -> graph.nodes().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> graph.nodes().get("last.999").dependencies().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> graph.nodes().get("last.999").pipeline().clear());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "a/b", "a:b", "a b", "a\nb"})
    void rejectsInvalidIdentifiers(String id) {
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node(id, List.of(), NOOP));
    }

    @Test
    void rejectsEmptyUnknownDuplicateAndCyclicGraphs() {
        assertThrows(IllegalArgumentException.class, () -> ActorAgentGraph.builder().build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node("x", List.of("missing"), NOOP).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("x", List.of(), NOOP)
                                .node("x", List.of(), NOOP));
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node("x", List.of("y", "y"), NOOP));
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node("x", List.of("x"), NOOP).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("root", List.of(), NOOP)
                                .node("a", List.of("b"), NOOP)
                                .node("b", List.of("a"), NOOP)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node("x", List.of()));
        assertThrows(
                NullPointerException.class, () -> ActorAgentGraph.builder().node("x", null, NOOP));
        assertThrows(
                NullPointerException.class,
                () -> ActorAgentGraph.builder().node("x", List.of(), (Supplier<Task>) null));
    }

    @Test
    void builderAndNodeSnapshotTheirContainers() {
        List<String> dependencies = new ArrayList<>(List.of("a"));
        ActorAgentGraph.Builder builder =
                ActorAgentGraph.builder().node("a", List.of(), NOOP).node("b", dependencies, NOOP);
        dependencies.clear();
        ActorAgentGraph graph = builder.build();
        builder.node("c", List.of(), NOOP);
        assertEquals(2, graph.nodes().size());
        assertEquals(java.util.Set.of("a"), graph.nodes().get("b").dependencies());
        LinkedHashSet<String> nullDependency = new LinkedHashSet<>();
        nullDependency.add(null);
        assertThrows(
                NullPointerException.class,
                () ->
                        new ActorAgentGraph.Node(
                                "x",
                                nullDependency,
                                List.of(NOOP),
                                merak.graph.NodeBindings.none(),
                                merak.graph.NodeExecutionPolicy.defaults(),
                                merak.graph.NodeControls.defaults(),
                                java.util.Map.of(),
                                java.util.Map.of(),
                                java.util.Optional.empty()));
    }

    @Test
    void validatesDeepGraphsWithoutRecursion() {
        ActorAgentGraph.Builder builder = ActorAgentGraph.builder().node("n0", List.of(), NOOP);
        for (int i = 1; i < 10_000; i++) builder.node("n" + i, List.of("n" + (i - 1)), NOOP);
        assertEquals(10_000, builder.build().nodes().size());
    }
}
