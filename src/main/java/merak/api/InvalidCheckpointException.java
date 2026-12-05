package merak.api;

/** 不携带checkpoint正文或底层解析异常，损坏状态不得退化为重新执行。 */
public final class InvalidCheckpointException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        DATA,
        GRAPH,
        IDENTITY,
        STATE,
        LIMIT
    }

    private final Reason reason;

    public InvalidCheckpointException(Reason reason) {
        super("Invalid execution checkpoint: " + java.util.Objects.requireNonNull(reason));
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
