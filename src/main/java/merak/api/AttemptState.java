package merak.api;

/** 尝试与节点分开终结；失败尝试不能因节点重试变为RUNNING。 */
public enum AttemptState {
    QUEUED,
    RUNNING,
    ASYNC_WAIT,
    CHILD_WAIT,
    WAITING_EVENT,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    TIMED_OUT;

    public boolean terminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED || this == TIMED_OUT;
    }
}
