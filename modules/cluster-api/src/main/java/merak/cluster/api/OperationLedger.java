package merak.cluster.api;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Authoritative idempotency ledger storing remote task execution outcomes by {@code operationKey}
 * so {@code Effect.WRITE} reconciliation survives worker restarts and network partitions, and
 * concurrent duplicate dispatches are mutually excluded via {@link #tryBeginInProgress}.
 */
public interface OperationLedger {
    Optional<RemoteTaskResult> find(String operationKey);

    /**
     * Atomically claims execution of {@code operationKey} by inserting an {@code IN_PROGRESS} row.
     *
     * @return {@code true} ONLY to the single worker that won the claim; {@code false} if an entry
     *     already exists (caller must inspect {@link #find(String)} instead of executing again).
     */
    default boolean tryBeginInProgress(String operationKey, String workerId) {
        recordInProgress(operationKey, workerId);
        return true;
    }

    /** Records that execution has begun (legacy non-atomic hook; prefer {@link #tryBeginInProgress}). */
    default void recordInProgress(String operationKey, String workerId) {}

    /** Records an authoritative COMPLETED outcome (idempotent if already recorded). */
    void recordCompleted(String operationKey, String workerId, Map<String, Object> output);

    /** Records a terminal FAILED outcome with error detail so reconciliation does not hang IN_PROGRESS. */
    default void recordFailed(String operationKey, String workerId, String errorMessage) {}

    /**
     * Records a fenced-before-start tombstone ({@code NOT_STARTED} or fenced rejection) when a
     * stale generation or expired deadline is rejected before executing any side effect.
     */
    default void recordFencedNotStarted(String operationKey, String workerId, String reason) {}

    /** Thread-safe in-memory ledger with genuine atomic {@link #tryBeginInProgress} mutual exclusion. */
    static OperationLedger inMemory() {
        Map<String, RemoteTaskResult> mem = new ConcurrentHashMap<>();
        return new OperationLedger() {
            @Override
            public Optional<RemoteTaskResult> find(String operationKey) {
                return Optional.ofNullable(mem.get(operationKey));
            }

            @Override
            public boolean tryBeginInProgress(String operationKey, String workerId) {
                return mem.putIfAbsent(operationKey, RemoteTaskResult.inProgress(operationKey, workerId)) == null;
            }

            @Override
            public void recordInProgress(String operationKey, String workerId) {
                tryBeginInProgress(operationKey, workerId);
            }

            @Override
            public void recordCompleted(String operationKey, String workerId, Map<String, Object> output) {
                mem.put(operationKey, RemoteTaskResult.completed(operationKey, workerId, output));
            }

            @Override
            public void recordFailed(String operationKey, String workerId, String errorMessage) {
                mem.put(operationKey, RemoteTaskResult.failed(operationKey, workerId, errorMessage));
            }

            @Override
            public void recordFencedNotStarted(String operationKey, String workerId, String reason) {
                mem.putIfAbsent(operationKey, RemoteTaskResult.notStarted(operationKey));
            }
        };
    }
}
