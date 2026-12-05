package merak.api;

/** 有界取消执行面的累计量与瞬时负载，各字段不是事务快照。 */
public record CancellationStatistics(
        long registrations,
        long rejected,
        long dispatched,
        long completed,
        long failures,
        int liveRegistrations,
        int runningActions,
        int queuedActions) {
    public static CancellationStatistics empty() {
        return new CancellationStatistics(0, 0, 0, 0, 0, 0, 0, 0);
    }
}
