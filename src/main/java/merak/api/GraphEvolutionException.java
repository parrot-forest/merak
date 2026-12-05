package merak.api;

import java.util.Objects;

/** Bounded structural rejection without model response, task configuration or credentials. */
public final class GraphEvolutionException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        DISABLED,
        INVALID_DOCUMENT,
        UNKNOWN_TASK,
        FORBIDDEN_CAPABILITY,
        REVISION_CONFLICT,
        TARGET_STARTED,
        INVALID_BOUNDARY,
        CYCLE,
        INPUT_CONTRACT,
        LIMIT,
        STALE_ATTEMPT,
        CANCELLED,
        DEADLINE,
        IDEMPOTENCY_CONFLICT,
        STORAGE_UNCERTAIN,
        HOLD_CONFLICT,
        HOLD_EXPIRED,
        STOP_UNSUPPORTED,
        STOP_NOT_CONFIRMED,
        EXECUTION_FAILED
    }

    private final Reason reason;

    public GraphEvolutionException(Reason reason) {
        super("Graph evolution rejected: " + Objects.requireNonNull(reason));
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
