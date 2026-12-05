package merak.internal;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** 纯拓扑分析，Kahn与迭代DFS均为O(V+E)，不修改调用方节点或颜色。 */
public final class GraphTopology {
    private GraphTopology() {}

    public record Edge<K>(K from, K to) {}

    private record Frame<K>(K node, Iterator<K> edges) {}

    public record Analysis<K>(
            List<K> topologicalOrder, Map<K, List<K>> successors, List<Edge<K>> cycleEdges) {
        public Analysis {
            topologicalOrder = List.copyOf(topologicalOrder);
            cycleEdges = List.copyOf(cycleEdges);
            Map<K, List<K>> copy = new LinkedHashMap<>();
            successors.forEach((key, values) -> copy.put(key, List.copyOf(values)));
            successors = Collections.unmodifiableMap(copy);
        }
    }

    public static <K> Analysis<K> analyze(Map<K, ? extends List<K>> source) {
        Map<K, List<K>> edges = new LinkedHashMap<>();
        source.forEach(
                (node, targets) ->
                        edges.put(Objects.requireNonNull(node, "node"), List.copyOf(targets)));
        Map<K, Integer> degree = new LinkedHashMap<>();
        edges.keySet().forEach(node -> degree.put(node, 0));
        edges.forEach(
                (node, targets) -> {
                    if (new HashSet<>(targets).size() != targets.size())
                        throw new IllegalArgumentException("Duplicate graph edge: " + node);
                    for (K target : targets) {
                        if (!degree.containsKey(target))
                            throw new IllegalArgumentException("Unknown graph node: " + target);
                        degree.compute(target, (key, value) -> value + 1);
                    }
                });
        ArrayDeque<K> ready = new ArrayDeque<>();
        degree.forEach(
                (node, count) -> {
                    if (count == 0) ready.add(node);
                });
        List<K> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            K node = ready.remove();
            order.add(node);
            for (K target : edges.get(node))
                if (degree.compute(target, (key, value) -> value - 1) == 0) ready.add(target);
        }
        List<Edge<K>> cycles = new ArrayList<>();
        if (order.size() != edges.size()) {
            Map<K, Integer> color = new HashMap<>();
            ArrayDeque<Frame<K>> stack = new ArrayDeque<>();
            for (K root : edges.keySet()) {
                if (color.containsKey(root)) continue;
                color.put(root, 1);
                stack.push(new Frame<>(root, edges.get(root).iterator()));
                while (!stack.isEmpty()) {
                    Frame<K> frame = stack.peek();
                    if (!frame.edges().hasNext()) {
                        color.put(frame.node(), 2);
                        stack.pop();
                        continue;
                    }
                    K target = frame.edges().next();
                    int state = color.getOrDefault(target, 0);
                    if (state == 1) cycles.add(new Edge<>(frame.node(), target));
                    else if (state == 0) {
                        color.put(target, 1);
                        stack.push(new Frame<>(target, edges.get(target).iterator()));
                    }
                }
            }
        }
        return new Analysis<>(order, edges, cycles);
    }
}
