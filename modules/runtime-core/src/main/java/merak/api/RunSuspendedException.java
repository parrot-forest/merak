package merak.api;

/** The local handle ended after a durable suspension, not a terminal run transition. */
public final class RunSuspendedException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final java.util.UUID runId;

    public RunSuspendedException(java.util.UUID runId) {
        super("Run suspended");
        this.runId = java.util.Objects.requireNonNull(runId);
    }

    public java.util.UUID runId() {
        return runId;
    }
}
