package merak.api;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** 常数空间协议快照；revision只在执行状态改变时增长，sequence也包含拒绝诊断。 */
public record RunIdentitySnapshot(
        UUID runId,
        long revision,
        long lastSequence,
        long acceptedCompletions,
        Optional<AttemptIdentity> lastAttempt,
        Map<CompletionRejection, Long> rejections) {
    public RunIdentitySnapshot {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(lastAttempt, "lastAttempt");
        if (revision < 0 || lastSequence < revision || acceptedCompletions < 0)
            throw new IllegalArgumentException("Invalid protocol counters");
        rejections = Map.copyOf(rejections);
        if (!rejections.isEmpty()) {
            for (long count : rejections.values()) {
                if (count < 0) {
                    throw new IllegalArgumentException("Negative rejection count");
                }
            }
        }
    }

    public static RunIdentitySnapshot empty(UUID runId) {
        return new RunIdentitySnapshot(runId, 0, 0, 0, Optional.empty(), Map.of());
    }

    public long rejected(CompletionRejection reason) {
        return rejections.getOrDefault(Objects.requireNonNull(reason, "reason"), 0L);
    }
}
