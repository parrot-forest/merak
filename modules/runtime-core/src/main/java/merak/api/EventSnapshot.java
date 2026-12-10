package merak.api;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

public record EventSnapshot(
        UUID runId,
        long lastSequence,
        long droppedHistory,
        long droppedDeliveries,
        long observerFailures,
        boolean terminal,
        List<RunEvent> events) {
    public EventSnapshot {
        Objects.requireNonNull(runId, "runId");
        events = List.copyOf(events);
        if (lastSequence < 0 || droppedHistory < 0 || droppedDeliveries < 0 || observerFailures < 0)
            throw new IllegalArgumentException("Negative event counters");
        long previous = 0;
        for (var event : events) {
            if (!runId.equals(event.runId())
                    || event.sequence() <= previous
                    || event.sequence() > lastSequence)
                throw new IllegalArgumentException("Invalid event ordering or run");
            previous = event.sequence();
        }
    }

    public static EventSnapshot empty(UUID runId) {
        return new EventSnapshot(runId, 0, 0, 0, 0, false, List.of());
    }
}
