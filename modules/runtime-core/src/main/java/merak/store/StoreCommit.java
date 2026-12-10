package merak.store;

import java.util.*;

/** expectedRevision到next.revision的事务；-1表示原子创建revision=0的新运行。 */
public record StoreCommit(
        long expectedRevision,
        StoredRun next,
        List<StoredEvent> outbox,
        Set<UUID> receivedEventIds) {
    public StoreCommit {
        Objects.requireNonNull(next);
        Objects.requireNonNull(outbox);
        Objects.requireNonNull(receivedEventIds);
        if (outbox.size() > 4096 || receivedEventIds.size() > 4096)
            throw new IllegalArgumentException("Store commit batch too large");
        outbox = List.copyOf(outbox);
        receivedEventIds = Set.copyOf(receivedEventIds);
        if (expectedRevision < -1
                || expectedRevision == Long.MAX_VALUE
                || next.revision() != expectedRevision + 1
                || expectedRevision == -1 && next.ownerEpoch() != 1)
            throw new IllegalArgumentException("Invalid store revision transition");
        var ids = new HashSet<UUID>();
        long previous = 0;
        for (var event : outbox) {
            if (!event.runId().equals(next.runId())
                    || event.revision() != next.revision()
                    || event.sequence() <= previous
                    || !ids.add(event.eventId()))
                throw new IllegalArgumentException("Invalid commit outbox");
            previous = event.sequence();
        }
    }

    public static StoreCommit initial(
            StoredRun run, List<StoredEvent> outbox, Set<UUID> receivedEventIds) {
        return new StoreCommit(-1, run, outbox, receivedEventIds);
    }

    @Override
    public String toString() {
        return "StoreCommit{runId="
                + next.runId()
                + ", expectedRevision="
                + expectedRevision
                + ", outboxCount="
                + outbox.size()
                + ", receivedCount="
                + receivedEventIds.size()
                + "}";
    }
}
