package merak.graph;

/** 代码、JSON与策略适配共享的图结构规模上限，不包含运行时并发额度。 */
@lombok.Builder(toBuilder = true)
public record GraphLimits(
        int maxNodes,
        int maxEdges,
        int maxTasks,
        int maxTasksPerNode,
        int maxIdentifierLength,
        int maxBindings) {
    public GraphLimits(
            int maxNodes,
            int maxEdges,
            int maxTasks,
            int maxTasksPerNode,
            int maxIdentifierLength) {
        this(maxNodes, maxEdges, maxTasks, maxTasksPerNode, maxIdentifierLength, 100_000);
    }

    public static class GraphLimitsBuilder {
        private int maxBindings = 100_000;
    }

    public GraphLimits {
        if (maxNodes < 1
                || maxEdges < 0
                || maxTasks < 1
                || maxTasksPerNode < 1
                || maxIdentifierLength < 1
                || maxBindings < 0)
            throw new IllegalArgumentException(
                    "Graph limits must be positive (edge limit may be zero)");
    }

    public static GraphLimits defaults() {
        return new GraphLimits(10_000, 100_000, 100_000, 128, 256);
    }
}
