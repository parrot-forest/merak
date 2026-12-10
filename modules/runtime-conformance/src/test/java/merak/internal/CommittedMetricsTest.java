package merak.internal;

import merak.api.*;
import merak.metrics.Metrics;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class CommittedMetricsTest {
    @Test
    void durableCandidatesDoNotChangeCountersUntilPublishedAndRestoredHistoryIsNotRecounted()
            throws Exception {
        var metrics = Metrics.create();
        var id = UUID.randomUUID();
        var hub = new EventHub(1, 2, 8, "committed-metrics", metrics);
        try {
            var publication = new EventJournal(id, hub, 8);
            var candidate = new EventJournal(id, hub, 8, Optional.empty(), publication, 8);
            var identity = new NodeIdentity(id, "/", "node", 0, 0);
            for (var state :
                    List.of(NodeState.RETRY_WAIT, NodeState.SKIPPED, NodeState.WAITING_EVENT))
                candidate.nodeState(new NodeSnapshot(identity, state, 0, Optional.empty()), 1);
            candidate.rejected(CompletionRejection.WRONG_OWNER_EPOCH, 1);
            var before = metrics.snapshot();
            assertEquals(0, before.control().retries());
            assertEquals(0, before.control().skippedNodes());
            assertEquals(0, before.control().waits().get(NodeState.WAITING_EVENT));
            assertEquals(0, hub.snapshot().published());
            publication.publishCommitted(candidate.stagedEvents());
            candidate.confirm(publication.sequence());
            var after = metrics.snapshot();
            assertEquals(1, after.control().retries());
            assertEquals(1, after.control().skippedNodes());
            assertEquals(1, after.control().waits().get(NodeState.WAITING_EVENT));
            assertEquals(
                    1,
                    after.control()
                            .completionRejections()
                            .get(CompletionRejection.WRONG_OWNER_EPOCH));
            assertEquals(4, hub.snapshot().published());
            assertTrue(candidate.stagedEvents().isEmpty());
            var restored = new EventJournal(id, hub, 8);
            restored.restore(publication.checkpoint());
            assertEquals(after, metrics.snapshot());
            assertEquals(0, before.control().retries());
            assertThrows(
                    UnsupportedOperationException.class, () -> after.control().waits().clear());
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> after.control().completionRejections().clear());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> publication.publishCommitted(publication.snapshot().events()));
            assertEquals(after, metrics.snapshot());
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void completeSnapshotPreservesExplicitSupplementalCountersAndImmutableMaps() {
        var control =
                new Metrics.ControlSnapshot(
                        3,
                        2,
                        Map.of(NodeState.WAITING_EVENT, 4L),
                        Map.of(CompletionRejection.WRONG_OWNER_EPOCH, 1L),
                        5,
                        6);
        var storage =
                new Metrics.StorageSnapshot(
                        7, 8, 9, 10, 11, 12, Map.of(DurabilityException.Reason.UNAVAILABLE, 13L));
        var snapshot =
                new Metrics.Snapshot(
                        1,
                        0,
                        0,
                        Map.of(MerakJobResult.Status.SUCCEEDED, 1L),
                        1,
                        0,
                        1,
                        2,
                        3,
                        0,
                        0,
                        control,
                        storage);
        assertEquals(1, snapshot.submissions());
        assertEquals(control, snapshot.control());
        assertEquals(storage, snapshot.storage());
        assertEquals(3, snapshot.control().retries());
        assertEquals(7, snapshot.storage().accepted());
        assertEquals(
                13,
                snapshot.storage().failuresByReason().get(DurabilityException.Reason.UNAVAILABLE));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.storage().failuresByReason().clear());
    }
}
