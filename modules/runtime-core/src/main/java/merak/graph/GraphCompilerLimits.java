package merak.graph;

/**
 * Format-neutral compilation and structural safety limits shared by {@link GraphDocumentCompiler}
 * and every {@link GraphDocumentCodec} frontend (JSON, Scheme S-Expression, etc.).
 */
@lombok.Builder(toBuilder = true)
public record GraphCompilerLimits(
        int maxDocumentBytes,
        int maxNodes,
        int maxEdges,
        int maxTasks,
        int maxTasksPerNode,
        int maxDepth,
        int maxStringLength,
        int maxNumberLength,
        int maxIdentifierLength,
        int maxBindings) {

    public static class GraphCompilerLimitsBuilder {
        private int maxBindings = 100_000;
    }

    public GraphCompilerLimits {
        if (maxDocumentBytes < 1
                || maxNodes < 1
                || maxEdges < 0
                || maxTasks < 1
                || maxTasksPerNode < 1
                || maxDepth < 1
                || maxStringLength < 1
                || maxNumberLength < 1
                || maxIdentifierLength < 1
                || maxBindings < 0) {
            throw new IllegalArgumentException(
                    "Graph compiler limits must be positive (edge and binding limits may be zero)");
        }
    }

    public static GraphCompilerLimits defaults() {
        return new GraphCompilerLimits(
                1_048_576, 10_000, 100_000, 100_000, 128, 64, 65_536, 128, 256, 100_000);
    }

    public GraphLimits toGraphLimits() {
        return new GraphLimits(
                maxNodes,
                maxEdges,
                maxTasks,
                maxTasksPerNode,
                maxIdentifierLength,
                maxBindings);
    }
}
