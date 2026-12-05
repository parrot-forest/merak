package merak.api;

import java.time.Instant;
import java.util.*;

/** 外部事件必须绑定具体run/path/轮次/attempt/owner、waitId、key及有限有效期。 */
public record WaitEvent(
        UUID eventId,
        UUID waitId,
        AttemptIdentity attempt,
        String key,
        Instant expiresAt,
        Values payload) {
    public WaitEvent {
        Objects.requireNonNull(eventId);
        Objects.requireNonNull(waitId);
        Objects.requireNonNull(attempt);
        Objects.requireNonNull(expiresAt);
        if (key == null || key.length() > 256 || !key.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid event key");
        payload = merak.internal.JsonConfiguration.freeze(payload);
    }

    @Override
    public String toString() {
        return "WaitEvent{eventId=" + eventId + ", waitId=" + waitId + "}";
    }
}
