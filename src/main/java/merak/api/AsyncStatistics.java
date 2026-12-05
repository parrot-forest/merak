package merak.api;

/** 异步尝试和续跑的有界登记；不是底层网络操作确实停止的证明。 */
public record AsyncStatistics(
        int capacity,
        int liveOperations,
        int waitingOperations,
        int queuedContinuations,
        long accepted,
        long rejected,
        long resumptions,
        long abandoned,
        boolean closing) {
    public static AsyncStatistics empty() {
        return new AsyncStatistics(0, 0, 0, 0, 0, 0, 0, 0, false);
    }
}
