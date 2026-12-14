package merak.graph;

/** Structural and cumulative proposal limits; existing engine resource limits still apply. */
@lombok.Builder(toBuilder = true)
public record GraphEvolutionLimits(
        int maxDocumentBytes,
        int maxNodesPerProposal,
        int maxEdgesPerProposal,
        int maxDepth,
        int maxOperationsPerRun,
        int maxTotalNodes,
        int maxTotalEdges,
        int maxTotalDocumentBytes,
        int maxSegments,
        int maxValidationAttempts) {
    public GraphEvolutionLimits {
        if (maxDocumentBytes < 1
                || maxDocumentBytes > GraphCompilerLimits.defaults().maxDocumentBytes()
                || maxNodesPerProposal < 1
                || maxEdgesPerProposal < 0
                || maxDepth < 1
                || maxDepth > 64
                || maxOperationsPerRun < 1
                || maxTotalNodes < maxNodesPerProposal
                || maxTotalEdges < maxEdgesPerProposal
                || maxTotalDocumentBytes < maxDocumentBytes
                || maxSegments < 1
                || maxValidationAttempts < maxOperationsPerRun)
            throw new IllegalArgumentException("Invalid graph evolution limits");
    }

    public static GraphEvolutionLimits defaults() {
        return new GraphEvolutionLimits(
                1_048_576, 1000, 10_000, 8, 64, 10_000, 100_000, 16_777_216, 64, 128);
    }

    GraphCompilerLimits compilerLimits() {
        var defaults = GraphCompilerLimits.defaults();
        return defaults.toBuilder()
                .maxDocumentBytes(maxDocumentBytes)
                .maxNodes(Math.min(maxNodesPerProposal, defaults.maxNodes()))
                .maxEdges(Math.min(maxEdgesPerProposal, defaults.maxEdges()))
                .build();
    }

    JsonGraphParser.Limits parserLimits() {
        return JsonGraphParser.Limits.from(compilerLimits());
    }
}
