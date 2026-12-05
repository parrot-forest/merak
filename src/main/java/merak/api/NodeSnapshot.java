package merak.api;

import java.util.Objects;
import java.util.Optional;

/** 仅保留最近尝试和累计次数，不为每次查询复制全图或保存无界尝试历史。 */
public record NodeSnapshot(
        NodeIdentity identity,
        NodeState state,
        long attemptsStarted,
        Optional<AttemptSnapshot> latestAttempt) {
    public NodeSnapshot {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(latestAttempt, "latestAttempt");
        if (attemptsStarted < 0 || (attemptsStarted == 0) != latestAttempt.isEmpty())
            throw new IllegalArgumentException("Invalid attempt count");
        latestAttempt.ifPresent(
                attempt -> {
                    if (!attempt.identity().node().equals(identity)
                            || attempt.identity().number() != attemptsStarted)
                        throw new IllegalArgumentException(
                                "Attempt does not belong to node snapshot");
                });
    }
}
