package merak.internal;

import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import static org.junit.jupiter.api.Assertions.*;

class GraphTopologyTest {
    @Test
    void randomizedGraphsAgreeWithIndependentReachabilityOracle() {
        var random = new Random(73105);
        for (int sample = 0; sample < 100; sample++) {
            int count = 16;
            boolean[][] reachable = new boolean[count][count];
            Map<Integer, List<Integer>> edges = new LinkedHashMap<>();
            for (int from = 0; from < count; from++) {
                var targets = new ArrayList<Integer>();
                for (int to = 0; to < count; to++) {
                    if ((sample % 2 == 0 || to > from) && random.nextInt(12) == 0) {
                        targets.add(to);
                        reachable[from][to] = true;
                    }
                }
                edges.put(from, targets);
            }
            // 测试oracle采用传递闭包，与被测Kahn/DFS实现不同。
            for (int middle = 0; middle < count; middle++)
                for (int from = 0; from < count; from++)
                    for (int to = 0; to < count; to++) {
                        reachable[from][to] |= reachable[from][middle] && reachable[middle][to];
                    }
            boolean cycle = false;
            for (int node = 0; node < count; node++) cycle |= reachable[node][node];
            var result = GraphTopology.analyze(edges);
            assertEquals(cycle, !result.cycleEdges().isEmpty(), "sample=" + sample);
            if (!cycle) {
                assertEquals(count, result.topologicalOrder().size());
                edges.forEach(
                        (from, targets) ->
                                targets.forEach(
                                        to ->
                                                assertTrue(
                                                        result.topologicalOrder().indexOf(from)
                                                                < result.topologicalOrder()
                                                                        .indexOf(to))));
            }
        }
    }

    @Test
    void analysisFreezesCollectionsAndRejectsUnknownAndDuplicateEdges() {
        var targets = new ArrayList<>(List.of("b"));
        var edges = new LinkedHashMap<String, List<String>>();
        edges.put("a", targets);
        edges.put("b", List.of());
        var result = GraphTopology.analyze(edges);
        targets.clear();
        edges.clear();
        assertEquals(List.of("a", "b"), result.topologicalOrder());
        assertEquals(List.of("b"), result.successors().get("a"));
        assertThrows(UnsupportedOperationException.class, () -> result.topologicalOrder().clear());
        assertThrows(UnsupportedOperationException.class, () -> result.successors().clear());
        assertThrows(
                UnsupportedOperationException.class, () -> result.successors().get("a").clear());
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphTopology.analyze(Map.of("a", List.of("missing"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphTopology.analyze(Map.of("a", List.of("a", "a"))));
    }
}
