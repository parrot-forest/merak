package merak.api;

import java.time.Instant;
import java.util.*;

/** owner发布的等待身份及终态；内存等待不声明跨进程恢复。 */
public record WaitSnapshot(
        UUID waitId,
        AttemptIdentity attempt,
        WaitRequest request,
        Instant expiresAt,
        Phase phase,
        Optional<UUID> acceptedEventId) {
    public enum Phase {
        WAITING,
        RESUMED,
        TIMED_OUT,
        CANCELLED,
        FAILED
    }

    public WaitSnapshot {
        Objects.requireNonNull(waitId);
        Objects.requireNonNull(attempt);
        Objects.requireNonNull(request);
        Objects.requireNonNull(expiresAt);
        Objects.requireNonNull(phase);
        Objects.requireNonNull(acceptedEventId);
        if ((phase == Phase.RESUMED) != acceptedEventId.isPresent())
            throw new IllegalArgumentException("Invalid wait acceptance state");
    }

    public WaitEvent event(UUID eventId, Values payload) {
        return new WaitEvent(eventId, waitId, attempt, request.key(), expiresAt, payload);
    }
}
