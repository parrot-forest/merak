package merak.cluster.api;

import java.util.Map;
import java.util.Optional;

/**
 * Authoritative idempotency ledger storing remote task execution outcomes by {@code operationKey}
 * so {@code Effect.WRITE} reconciliation survives worker restarts and network partitions.
 */
public interface OperationLedger {
    Optional<RemoteTaskResult> find(String operationKey);

    /** Records an authoritative COMPLETED outcome (idempotent if already recorded). */
    void recordCompleted(String operationKey, String workerId, Map<String, Object> output);

    /** Records that execution has begun (optional marker for IN_PROGRESS reconciliation). */
    default void recordInProgress(String operationKey, String workerId) {}
}
