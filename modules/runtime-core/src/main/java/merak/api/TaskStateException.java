package merak.api;

/** No state payload or host cause is exposed by rejected state operations. */
public final class TaskStateException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        UNAVAILABLE,
        CLOSED,
        STALE_ATTEMPT,
        LIMIT,
        DATA
    }

    private final Reason reason;

    public TaskStateException(Reason reason) {
        super("Task state request rejected: " + java.util.Objects.requireNonNull(reason));
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
