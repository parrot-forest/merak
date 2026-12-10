package merak.api;

/** WAITING表示尚未完成的运行；四种终态不可恢复为活动状态。 */
public enum RunState {
    ACCEPTED,
    COMPILING,
    RUNNING,
    WAITING,
    SUCCEEDED,
    FAILED,
    TIMED_OUT,
    CANCELLED;

    public boolean terminal() {
        return this == SUCCEEDED || this == FAILED || this == TIMED_OUT || this == CANCELLED;
    }
}
