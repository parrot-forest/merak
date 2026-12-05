package merak.api;

import java.util.Objects;

public record AttemptSnapshot(AttemptIdentity identity, AttemptState state) {
    public AttemptSnapshot {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(state, "state");
    }
}
