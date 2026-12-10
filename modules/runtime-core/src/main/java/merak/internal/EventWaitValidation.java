package merak.internal;

import merak.api.*;
import java.time.Instant;
import java.util.UUID;

/** 同一不可变身份规则用于调用方预检及owner最终裁定，不执行用户schema或SDK。 */
final class EventWaitValidation {
    private EventWaitValidation() {}

    static EventReceipt.Status identity(UUID run, WaitSnapshot wait, WaitEvent event) {
        if (!run.equals(event.attempt().node().runId())) return EventReceipt.Status.WRONG_IDENTITY;
        if (wait == null) return EventReceipt.Status.UNKNOWN_WAIT;
        if (!wait.attempt().equals(event.attempt())
                || !wait.waitId().equals(event.waitId())
                || !wait.request().key().equals(event.key())
                || !wait.expiresAt().equals(event.expiresAt()))
            return EventReceipt.Status.WRONG_IDENTITY;
        if (wait.acceptedEventId().filter(event.eventId()::equals).isPresent())
            return EventReceipt.Status.DUPLICATE;
        if (wait.phase() != WaitSnapshot.Phase.WAITING)
            return wait.phase() == WaitSnapshot.Phase.TIMED_OUT
                    ? EventReceipt.Status.EXPIRED
                    : EventReceipt.Status.TERMINAL;
        if (!event.expiresAt().isAfter(Instant.now())) return EventReceipt.Status.EXPIRED;
        return null;
    }
}
