package merak.store;

/** 字节是编码后的UTF-8字节；去重记录满额时拒绝新提交，不静默淘汰幂等依据。 */
public record StoreLimits(
        int maxCheckpointBytes,
        int maxEventBytes,
        int maxTransactionBytes,
        int maxEventsPerCommit,
        int maxRetainedEventsPerRun,
        int maxDeduplicationIdsPerRun,
        int maxPageSize,
        int queryTimeoutSeconds) {
    public StoreLimits {
        if (maxCheckpointBytes < 256
                || maxCheckpointBytes > 16_777_216
                || maxEventBytes < 64
                || maxEventBytes > 1_048_576
                || maxTransactionBytes < maxCheckpointBytes
                || maxTransactionBytes < maxEventBytes
                || maxTransactionBytes > 67_108_864
                || maxEventsPerCommit < 1
                || maxEventsPerCommit > 4096
                || maxRetainedEventsPerRun < maxEventsPerCommit
                || maxRetainedEventsPerRun > 1_000_000
                || maxDeduplicationIdsPerRun < 1
                || maxDeduplicationIdsPerRun > 1_000_000
                || maxPageSize < 1
                || maxPageSize > 4096
                || queryTimeoutSeconds < 1
                || queryTimeoutSeconds > 300)
            throw new IllegalArgumentException("Invalid store limits");
    }

    public static StoreLimits defaults() {
        return new StoreLimits(1_048_576, 65_536, 8_388_608, 128, 65_536, 65_536, 128, 5);
    }
}
