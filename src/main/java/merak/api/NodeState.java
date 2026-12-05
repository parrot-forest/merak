package merak.api;

/** 节点的协调状态；等待/退避均不是终态。 */
public enum NodeState {
    PENDING,
    READY,
    QUEUED,
    RUNNING,
    ASYNC_WAIT,
    CHILD_WAIT,
    RETRY_WAIT,
    WAITING_EVENT,
    SUCCEEDED,
    FAILED,
    SKIPPED,
    CANCELLED,
    TIMED_OUT;

    public boolean terminal() {
        return this == SUCCEEDED
                || this == FAILED
                || this == SKIPPED
                || this == CANCELLED
                || this == TIMED_OUT;
    }
}
