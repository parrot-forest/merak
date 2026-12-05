package merak.graph;

import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.Objects;

/** 冻结定义的递归结构成本；模板计一次，实际展开实例仍由原运行资源单独计量。 */
public record GraphStructureCost(long nodes, long edges, int templateDepth) {
    public GraphStructureCost {
        if (nodes < 0 || edges < 0 || templateDepth < 1 || templateDepth > 64)
            throw new IllegalArgumentException("Invalid graph structure cost");
    }

    static GraphStructureCost measure(ActorAgentGraph graph) {
        return measure(graph, graph.nodes().values());
    }

    static GraphStructureCost measure(
            ActorAgentGraph graph, Collection<ActorAgentGraph.Node> selected) {
        var counts = new long[3];
        measure(Objects.requireNonNull(graph), selected, new IdentityHashMap<>(), 1, counts);
        return new GraphStructureCost(counts[0], counts[1], Math.toIntExact(counts[2]));
    }

    private static void measure(
            ActorAgentGraph graph,
            Collection<ActorAgentGraph.Node> selected,
            IdentityHashMap<ActorAgentGraph, Boolean> ancestors,
            int depth,
            long[] counts) {
        if (depth > 64 || ancestors.put(graph, Boolean.TRUE) != null)
            throw new IllegalArgumentException("Graph structure depth exceeded");
        try {
            counts[2] = Math.max(counts[2], depth);
            for (var node : selected) {
                counts[0] = Math.addExact(counts[0], 1);
                counts[1] = Math.addExact(counts[1], node.dependencies().size());
                for (var child : node.fanOuts().values())
                    measure(
                            child.graph(),
                            child.graph().nodes().values(),
                            ancestors,
                            depth + 1,
                            counts);
                for (var child : node.loops().values())
                    measure(
                            child.graph(),
                            child.graph().nodes().values(),
                            ancestors,
                            depth + 1,
                            counts);
            }
        } finally {
            ancestors.remove(graph);
        }
    }
}
