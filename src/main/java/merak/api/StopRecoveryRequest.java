package merak.api;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** 原停止目标的只读定位；execution存在时须证明整次原执行退出及全部SDK无效果停止。 */
public record StopRecoveryRequest(
        AttemptIdentity attempt,
        long ownerEpoch,
        int pipelineIndex,
        Instant expiresAt,
        TaskCheckpointView checkpoint,
        Optional<StopExecutionSnapshot> execution) {
    public StopRecoveryRequest(
            AttemptIdentity attempt,
            long ownerEpoch,
            int pipelineIndex,
            Instant expiresAt,
            TaskCheckpointView checkpoint) {
        this(attempt, ownerEpoch, pipelineIndex, expiresAt, checkpoint, Optional.empty());
    }

    public StopRecoveryRequest {
        Objects.requireNonNull(attempt);
        Objects.requireNonNull(expiresAt);
        Objects.requireNonNull(checkpoint);
        Objects.requireNonNull(execution);
        if (ownerEpoch <= attempt.ownerEpoch()
                || ownerEpoch <= checkpoint.ownerEpoch()
                || checkpoint.ownerEpoch() < attempt.ownerEpoch()
                || !checkpoint.restoring()
                || pipelineIndex < 0
                || !attempt.node().runId().equals(checkpoint.runId()))
            throw new IllegalArgumentException("Invalid stop recovery request");
    }
}
