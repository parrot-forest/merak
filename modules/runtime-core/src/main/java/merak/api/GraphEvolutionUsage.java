package merak.api;

import java.util.Objects;
import java.util.UUID;

/** 原运行的累计演进计量。结构定义成本包含模板，实际实例与候选预留另列；无图正文。 */
public record GraphEvolutionUsage(
        UUID runId,
        long validationAttempts,
        long proposedOperations,
        long appliedOperations,
        long documentBytes,
        long generatedNodes,
        long generatedEdges,
        long continuationSegments,
        long selfRewrites,
        int deepestScope,
        int deepestTemplate,
        long maxNodeGeneration,
        long admittedNodes,
        long attemptRecords,
        long reservedCandidateNodes,
        boolean sealed) {
    public GraphEvolutionUsage {
        Objects.requireNonNull(runId, "runId");
        if (validationAttempts < 0
                || proposedOperations < 0
                || appliedOperations < 0
                || documentBytes < 0
                || generatedNodes < 0
                || generatedEdges < 0
                || continuationSegments < 0
                || selfRewrites < 0
                || deepestScope < 0
                || deepestTemplate < 0
                || maxNodeGeneration < 0
                || admittedNodes < 0
                || attemptRecords < 0
                || reservedCandidateNodes < 0
                || appliedOperations > proposedOperations
                || proposedOperations > validationAttempts
                || continuationSegments > appliedOperations
                || selfRewrites > appliedOperations - continuationSegments)
            throw new IllegalArgumentException("Invalid graph evolution usage");
    }
}
