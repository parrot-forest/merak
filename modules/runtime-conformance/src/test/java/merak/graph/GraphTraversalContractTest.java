package merak.graph;

import merak.api.Task;
import org.junit.jupiter.api.Test;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

class GraphTraversalContractTest {
    private static final Supplier<Task> NEVER =
            () -> {
                throw new AssertionError("Traversal must not initialize tasks");
            };

    private static List<String> expected(ActorAgentGraph graph, String node) {
        var found = new HashSet<String>();
        var queue = new ArrayDeque<>(graph.nodes().get(node).dependencies());
        while (!queue.isEmpty()) {
            String id = queue.remove();
            if (found.add(id)) queue.addAll(graph.nodes().get(id).dependencies());
        }
        return graph.nodes().keySet().stream().filter(found::contains).toList();
    }

    @Test
    void randomDagsMatchIndependentTraversalInDeclarationOrder() {
        for (int seed = 0; seed < 12; seed++) {
            var random = new Random(seed);
            var order = new ArrayList<Integer>();
            for (int i = 0; i < 96; i++) order.add(i);
            Collections.shuffle(order, random);
            var builder = ActorAgentGraph.builder();
            for (int index : order) {
                var dependencies = new ArrayList<String>();
                for (int i = 0; i < index; i++)
                    if (random.nextInt(8) == 0) dependencies.add("v" + i);
                Collections.shuffle(dependencies, random);
                builder.node("v" + index, dependencies, NEVER);
            }
            var graph = builder.build();
            for (String id : graph.nodes().keySet()) {
                assertEquals(
                        expected(graph, id), graph.ancestors(id), "seed=" + seed + ", node=" + id);
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> graph.ancestors(id).add("foreign"));
            }
            assertThrows(IllegalArgumentException.class, () -> graph.ancestors("missing"));
            assertThrows(IllegalArgumentException.class, () -> graph.ancestors(null));
        }
    }

    @Test
    void iterativeTraversalHandlesDeepAndDenseGraphsAndHighIndexSingleRoot() {
        var chain = ActorAgentGraph.builder();
        for (int i = 4095; i >= 0; i--)
            chain.node("v" + i, i == 0 ? List.of() : List.of("v" + (i - 1)), NEVER);
        var deep = chain.build();
        assertEquals(expected(deep, "v4095"), deep.ancestors("v4095"));
        var dense = ActorAgentGraph.builder();
        for (int i = 0; i < 64; i++) {
            var dependencies = new ArrayList<String>();
            for (int j = 0; j < i; j++) dependencies.add("v" + j);
            dense.node("v" + i, dependencies, NEVER);
        }
        var graph = dense.build();
        assertEquals(expected(graph, "v63"), graph.ancestors("v63"));
        var wide = ActorAgentGraph.builder();
        for (int i = 0; i < 4095; i++) wide.node("leaf" + i, List.of("root"), NEVER);
        var reversed = wide.node("root", List.of(), NEVER).build();
        assertEquals(List.of("root"), reversed.ancestors("leaf0"));
        assertEquals(List.of(), reversed.ancestors("root"));
    }

    @Test
    void sharedPlanTraversalHasNoCrossQueryMutableState() throws Exception {
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 128; i++)
            builder.node("v" + i, i == 0 ? List.of() : List.of("v" + (i - 1)), NEVER);
        var graph = builder.build();
        var executor = Executors.newFixedThreadPool(4);
        try {
            var futures = new ArrayList<java.util.concurrent.Future<?>>();
            for (int repeat = 0; repeat < 12; repeat++)
                futures.add(
                        executor.submit(
                                () -> {
                                    for (String id : graph.nodes().keySet())
                                        assertEquals(expected(graph, id), graph.ancestors(id));
                                }));
            for (var future : futures) future.get();
        } finally {
            executor.shutdownNow();
        }
    }
}
