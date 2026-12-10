package merak.api;

import java.util.Objects;
import java.util.UUID;

/** Storage/codec failures carry no host exception, credentials or payload. */
public final class DurabilityException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        PREFLIGHT,
        OVERLOADED,
        CONFLICT,
        UNAVAILABLE,
        UNKNOWN_COMMIT,
        INVALID_CHECKPOINT,
        MISSING_RUN,
        TERMINAL_RUN,
        NON_TERMINAL_RUN
    }

    private final UUID runId;
    private final Reason reason;

    public DurabilityException(UUID runId, Reason reason) {
        super("Durable execution failed: " + Objects.requireNonNull(reason));
        this.runId = Objects.requireNonNull(runId);
        this.reason = reason;
    }

    public UUID runId() {
        return runId;
    }

    public Reason reason() {
        return reason;
    }
}
