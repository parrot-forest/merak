package merak.api;

/**
 * 控制消息与唤醒义务的实际占用。每个邮箱及调度账本分别在自己的锁内读取，跨邮箱汇总不是事务快照。
 * 已预留但未发布的消息和唤醒同样占用容量，不能只用队列长度估算可接受负载。
 */
public record ControlTrafficStatistics(
        long messageCapacity,
        long reservedMessages,
        long queuedMessages,
        long processingMessages,
        int reservedWakeups,
        int queuedWakeups,
        int runningWakeups) {
    public long occupiedMessages() {
        return reservedMessages + queuedMessages + processingMessages;
    }

    public int occupiedWakeups() {
        return reservedWakeups + queuedWakeups + runningWakeups;
    }
}
