package merak.store;

import java.util.*;

/** 同步存储SPI；调用者须放到有界存储执行面，不可在Actor控制线程执行。 */
public interface RunStore extends AutoCloseable {
    enum WriteResult {
        APPLIED,
        CONFLICT,
        DUPLICATE_EVENT
    }

    void initialize();

    boolean create(StoredRun initial);

    Optional<StoredRun> load(UUID runId);

    Optional<StoredRun> claim(UUID runId, long expectedRevision, long expectedOwnerEpoch);

    /** initial(expectedRevision=-1)须原子插入状态及事件；已有run时返回CONFLICT。 */
    WriteResult commit(StoreCommit commit);

    default boolean supportsTerminalStateReconciliation() {
        return false;
    }

    /** 可选终态单键对账；实现须原子校验只读执行结果、修订/epoch及审计增量。 */
    default WriteResult reconcile(StateReconciliation reconciliation) {
        throw new UnsupportedOperationException("Terminal state reconciliation is not supported");
    }

    boolean hasReceived(UUID runId, UUID eventId);

    List<StoredEvent> pendingEvents(UUID runId, long afterSequence, int limit);

    boolean acknowledge(UUID runId, long ownerEpoch, UUID eventId);

    int pruneAcknowledged(UUID runId, long ownerEpoch, long throughSequence, int limit);

    default boolean supportsRetention() {
        return false;
    }

    /** 按runId字典序keyset扫描，页数及字节有界；空页结束，不包含已清除的墓碑。 */
    default List<StoredRun> scanRuns(Optional<UUID> afterExclusive, int limit) {
        throw new UnsupportedOperationException("Run retention is not supported");
    }

    default Optional<RunArchive> prepareArchive(UUID runId, long revision, long ownerEpoch) {
        throw new UnsupportedOperationException("Run retention is not supported");
    }

    /** 调用者已可靠保存归档；冻结后只分页清理，不能再修改业务状态或重建同一runId。 */
    default RunRetirement retire(
            RunArchiveReceipt receipt, java.time.Instant touchedBefore, int maxEntries) {
        throw new UnsupportedOperationException("Run retention is not supported");
    }

    default boolean isRetired(UUID runId) {
        throw new UnsupportedOperationException("Run retention is not supported");
    }

    @Override
    void close();
}
