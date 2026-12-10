package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class EventJournalTest {
    private static void ended(EventSubscription subscription) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!subscription.isClosed()) Thread.sleep(1);
                });
    }

    @Test
    void replayThenLiveEventsHaveOneOrderedSerialDeliveryAndFixedHistoryBound() throws Exception {
        var hub = new EventHub(2, 4, 128, "test-observer");
        var id = UUID.randomUUID();
        var journal = new EventJournal(id, hub, 8);
        var events = new CopyOnWriteArrayList<RunEvent>();
        var inCallback = new AtomicInteger();
        var maximum = new AtomicInteger();
        try {
            journal.runState(RunSnapshot.accepted(id), 0);
            var before = journal.snapshot();
            var subscription =
                    journal.observe(
                            event -> {
                                int active = inCallback.incrementAndGet();
                                maximum.accumulateAndGet(active, Math::max);
                                try {
                                    assertTrue(
                                            Thread.currentThread()
                                                    .getName()
                                                    .startsWith("test-observer-"));
                                    events.add(event);
                                } finally {
                                    inCallback.decrementAndGet();
                                }
                            });
            for (int index = 0; index < 30; index++)
                journal.nodeState(
                        new NodeSnapshot(
                                NodeIdentity.root(id, "node" + index),
                                NodeState.READY,
                                0,
                                Optional.empty()),
                        index);
            journal.runState(new RunSnapshot(id, RunState.SUCCEEDED, 3), 31);
            ended(subscription);
            assertEquals(32, events.size());
            assertEquals(1, maximum.get());
            for (int index = 0; index < events.size(); index++)
                assertEquals(index + 1L, events.get(index).sequence());
            var snapshot = journal.snapshot();
            assertEquals(8, snapshot.events().size());
            assertEquals(24, snapshot.droppedHistory());
            assertEquals(
                    snapshot.lastSequence(), snapshot.droppedHistory() + snapshot.events().size());
            assertTrue(snapshot.terminal());
            assertEquals(1, before.events().size());
            assertFalse(before.terminal());
            assertEquals(0, before.droppedHistory());
            assertThrows(UnsupportedOperationException.class, () -> snapshot.events().clear());
            var replay = new CopyOnWriteArrayList<RunEvent>();
            var late = journal.observe(replay::add);
            ended(late);
            assertEquals(snapshot.events(), replay);
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void unsubscribeRemovesQueuedMailboxWithoutWaitingForAnotherBlockedObserver() throws Exception {
        var hub = new EventHub(1, 2, 8, "test-observer-close");
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var firstId = UUID.randomUUID();
        var secondId = UUID.randomUUID();
        var thirdId = UUID.randomUUID();
        var calls = new AtomicInteger();
        var first = new EventJournal(firstId, hub, 8);
        var second = new EventJournal(secondId, hub, 8);
        var third = new EventJournal(thirdId, hub, 8);
        try {
            first.runState(RunSnapshot.accepted(firstId), 0);
            var blocking =
                    first.observe(
                            event -> {
                                entered.countDown();
                                await(release);
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            second.runState(RunSnapshot.accepted(secondId), 0);
            var queued = second.observe(event -> calls.incrementAndGet());
            assertEquals(1, hub.snapshot().queued());
            queued.close();
            queued.close();
            assertTrue(queued.isClosed());
            assertEquals(1, hub.snapshot().activeObservers());
            assertEquals(0, calls.get());
            assertEquals(1, queued.droppedEvents());
            third.runState(RunSnapshot.accepted(thirdId), 0);
            var next = third.observe(event -> calls.incrementAndGet());
            third.runState(new RunSnapshot(thirdId, RunState.SUCCEEDED, 3), 1);
            blocking.close();
            release.countDown();
            ended(next);
            assertEquals(2, calls.get());
            assertTrue(second.snapshot().droppedDeliveries() > 0);
        } finally {
            release.countDown();
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void coordinatorRejectionsAreObservableWithoutRetainingForeignIdentityOrPayload()
            throws Exception {
        var hub = new EventHub(1, 2, 32, "test-observer-protocol");
        var id = UUID.randomUUID();
        var journal = new EventJournal(id, hub, 32);
        var identities = new AtomicReference<>(RunIdentitySnapshot.empty(id));
        var index = new NodeSnapshotIndex(journal, identities);
        try {
            index.runState(RunSnapshot.accepted(id));
            var state =
                    new ExecutionCoordinator(
                            id,
                            ActorAgentGraph.builder()
                                    .node(
                                            "node",
                                            List.of(),
                                            () -> context -> fail("No task execution"))
                                    .build(),
                            identities,
                            index);
            var issued = state.takeReady(1).get(0).attempt();
            long revision = identities.get().revision();
            long sequence = identities.get().lastSequence();
            String foreign = "foreign-" + "x".repeat(100_000);
            var forged =
                    new AttemptIdentity(
                            new NodeIdentity(UUID.randomUUID(), foreign, foreign, 0, 0),
                            1,
                            UUID.randomUUID(),
                            0,
                            1);
            assertEquals(
                    CompletionRejection.WRONG_RUN,
                    state.complete(UUID.randomUUID(), forged, null, null, null)
                            .rejection()
                            .orElseThrow());
            assertEquals(revision, identities.get().revision());
            assertEquals(sequence + 1, identities.get().lastSequence());
            var rejection = journal.snapshot().events().get(journal.snapshot().events().size() - 1);
            assertEquals(RunEvent.Kind.COMPLETION_REJECTED, rejection.kind());
            assertEquals(Optional.of(CompletionRejection.WRONG_RUN), rejection.rejection());
            assertTrue(rejection.node().isEmpty());
            assertTrue(rejection.attempt().isEmpty());
            assertFalse(rejection.toString().contains("foreign-"));
            var payload =
                    new Object() {
                        @Override
                        public String toString() {
                            throw new AssertionError("Payload rendered");
                        }
                    };
            state.complete(
                    UUID.randomUUID(),
                    issued,
                    Values.of("secret", payload),
                    Values.of("secret", payload),
                    null);
            index.runState(new RunSnapshot(id, RunState.SUCCEEDED, 3));
            assertDoesNotThrow(() -> journal.snapshot().toString());
            assertEquals(journal.sequence(), identities.get().lastSequence());
            assertEquals(1, identities.get().acceptedCompletions());
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void publicMetadataContractsRejectInvalidCountersAndOrdering() {
        var id = UUID.randomUUID();
        var event =
                new RunEvent(
                        id,
                        1,
                        0,
                        RunEvent.Kind.RUN_STATE,
                        Optional.empty(),
                        Optional.empty(),
                        "ACCEPTED",
                        Optional.empty(),
                        java.util.Optional.empty(),
                        java.util.Optional.empty());
        assertEquals(0, EventSnapshot.empty(id).lastSequence());
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, -1, 0, 0, 0, false, List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, 1, -1, 0, 0, false, List.of(event)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, 1, 0, -1, 0, false, List.of(event)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, 1, 0, 0, -1, false, List.of(event)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, 0, 0, 0, 0, false, List.of(event)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(id, 1, 0, 0, 0, false, List.of(event, event)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new EventSnapshot(UUID.randomUUID(), 1, 0, 0, 0, false, List.of(event)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RunEvent(
                                id,
                                0,
                                0,
                                RunEvent.Kind.RUN_STATE,
                                Optional.empty(),
                                Optional.empty(),
                                "",
                                Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RunEvent(
                                id,
                                1,
                                -1,
                                RunEvent.Kind.RUN_STATE,
                                Optional.empty(),
                                Optional.empty(),
                                "",
                                Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RunEvent(
                                id,
                                1,
                                0,
                                RunEvent.Kind.RUN_STATE,
                                Optional.empty(),
                                Optional.empty(),
                                "x".repeat(33),
                                Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> new EventHub(0, 1, 1, "invalid"));
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new AssertionError("Latch timed out");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError(error);
        }
    }
}
