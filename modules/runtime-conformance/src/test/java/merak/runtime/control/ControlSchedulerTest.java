package merak.runtime.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** 业务准入前的全局唤醒预留、单owner、公平时间片及强制交错。 */
@Timeout(30)
class ControlSchedulerTest {
    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(5, TimeUnit.SECONDS));
    }

    private static void counts(ControlScheduler scheduler, int reserved, int queued, int running) {
        var snapshot = scheduler.snapshot();
        assertEquals(reserved, snapshot.reserved());
        assertEquals(queued, snapshot.queued());
        assertEquals(running, snapshot.running());
        assertEquals(reserved + queued + running, snapshot.occupied());
        assertTrue(snapshot.occupied() <= snapshot.capacity());
    }

    @Test
    void firstNotificationReservesBothCapacitiesBeforeAnyBusinessEffect() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var accepted = scheduler.<String>inbox(1, received::add);
        var notification = accepted.reserve();
        counts(scheduler, 1, 0, 0);
        var rejected = scheduler.<String>inbox(1, received::add);
        var effects = new AtomicInteger();
        assertThrows(
                RejectedExecutionException.class,
                () -> {
                    var completion = rejected.reserve();
                    effects.incrementAndGet();
                    completion.publish("unreachable");
                });
        assertEquals(0, effects.get());
        assertEquals(0, rejected.snapshot().occupied());
        assertTrue(notification.publish("accepted"));
        counts(scheduler, 0, 1, 0);
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of("accepted"), received);
        counts(scheduler, 0, 0, 0);
        rejected.reserve().close();
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void failedMailboxBatchDoesNotLeakGlobalWakeCapacity() {
        var scheduler = new ControlScheduler(1, 1);
        var inbox = scheduler.inbox(1, message -> fail("No message admitted"));
        assertThrows(RejectedExecutionException.class, () -> inbox.reserve(2));
        counts(scheduler, 0, 0, 0);
        assertEquals(0, inbox.snapshot().occupied());
        var other = scheduler.inbox(1, message -> {});
        other.reserve().close();
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void manyMessagesShareOneWakeEntryAndAreNeverHandledOnPublication() throws Exception {
        var scheduler = new ControlScheduler(1, 2);
        var received = new ArrayList<Integer>();
        var inbox = scheduler.<Integer>inbox(3, received::add);
        var notifications = inbox.reserve(3);
        assertThrows(UnsupportedOperationException.class, notifications::clear);
        for (int index = 0; index < notifications.size(); index++) {
            assertTrue(notifications.get(index).publish(index));
        }
        assertTrue(received.isEmpty());
        counts(scheduler, 0, 1, 0);
        assertEquals(2, scheduler.poll().run());
        counts(scheduler, 0, 1, 0);
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of(0, 1, 2), received);
        counts(scheduler, 0, 0, 0);
        assertNull(scheduler.poll());
    }

    @Test
    void occupiedSlotsReturnOnlyAfterUnpublishedCompletionsAlsoFinish() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var inbox = scheduler.<String>inbox(2, received::add);
        var notifications = inbox.reserve(2);
        notifications.get(0).publish("first");
        assertEquals(1, scheduler.poll().run());
        counts(scheduler, 1, 0, 0);
        assertNull(scheduler.poll());
        var other = scheduler.<String>inbox(1, received::add);
        assertThrows(RejectedExecutionException.class, other::reserve);
        assertTrue(notifications.get(1).publish("late"));
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of("first", "late"), received);
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void timeSliceYieldRequeuesAtTheTailWithoutNewAdmission() throws Exception {
        var scheduler = new ControlScheduler(2, 1);
        var received = new ArrayList<String>();
        var first = scheduler.<String>inbox(2, received::add);
        var second = scheduler.<String>inbox(2, received::add);
        first.reserve().publish("first-1");
        first.reserve().publish("first-2");
        second.reserve().publish("second-1");
        second.reserve().publish("second-2");
        scheduler.seal();
        for (int index = 0; index < 4; index++) {
            assertEquals(1, scheduler.poll().run());
        }
        assertEquals(List.of("first-1", "second-1", "first-2", "second-2"), received);
        assertTrue(scheduler.snapshot().drained());
    }

    @Test
    void aClaimedTurnKeepsItsOwnerAndQuotaEvenIfItsMessageIsRetracted() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var inbox = scheduler.<String>inbox(1, received::add);
        var notification = inbox.reserve();
        notification.publish("retractable");
        var turn = scheduler.poll();
        assertTrue(notification.cancel());
        counts(scheduler, 0, 0, 1);
        assertNull(scheduler.poll());
        assertThrows(
                RejectedExecutionException.class,
                () -> scheduler.<String>inbox(1, received::add).reserve());
        assertEquals(0, turn.run());
        counts(scheduler, 0, 0, 0);
        assertTrue(received.isEmpty());
    }

    @Test
    void cancellingLastQueuedMessageRetainsOnlyTheOutstandingReservation() {
        var scheduler = new ControlScheduler(1, 1);
        var inbox = scheduler.inbox(2, message -> fail("Retracted"));
        var outstanding = inbox.reserve();
        var queued = inbox.reserve();
        queued.publish("retracted");
        assertTrue(queued.cancel());
        counts(scheduler, 1, 0, 0);
        assertNull(scheduler.poll());
        outstanding.close();
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void repeatedRetractionDoesNotAccumulateReadyQueueTombstones() throws Exception {
        var scheduler = new ControlScheduler(2, 1);
        var received = new ArrayList<Integer>();
        var original = scheduler.<Integer>inbox(1, received::add);
        original.reserve().publish(-1);
        var transientInbox = scheduler.<Integer>inbox(1, received::add);
        for (int index = 0; index < 10_000; index++) {
            var notification = transientInbox.reserve();
            notification.publish(index);
            assertTrue(notification.cancel());
            counts(scheduler, 0, 1, 0);
        }
        scheduler.poll().run();
        assertEquals(List.of(-1), received);
        assertNull(scheduler.poll());
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void sealStopsNewAdmissionButAcceptedPublicationsRemainDeliverable() throws Exception {
        var scheduler = new ControlScheduler(1, 2);
        var received = new ArrayList<String>();
        var inbox = scheduler.<String>inbox(2, received::add);
        var notifications = inbox.reserve(2);
        inbox.seal();
        scheduler.seal();
        scheduler.seal();
        assertThrows(RejectedExecutionException.class, inbox::reserve);
        assertTrue(notifications.get(0).publish("late completion"));
        notifications.get(1).close();
        assertFalse(scheduler.snapshot().drained());
        assertEquals(1, scheduler.take().run());
        assertNull(scheduler.take());
        assertTrue(inbox.snapshot().drained());
        assertTrue(scheduler.snapshot().drained());
    }

    @Test
    void individualInboxSealingDoesNotSealOtherInboxes() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var first = scheduler.<String>inbox(1, received::add);
        first.seal();
        assertThrows(RejectedExecutionException.class, first::reserve);
        scheduler.<String>inbox(1, received::add).reserve().publish("other inbox");
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of("other inbox"), received);
    }

    @Test
    void handlerFailureReturnsTheProcessingFrameAndPreservesOtherAcceptedMessages()
            throws Exception {
        var scheduler = new ControlScheduler(1, 2);
        var received = new ArrayList<String>();
        var inbox =
                scheduler.<String>inbox(
                        2,
                        message -> {
                            if (message.equals("failure")) {
                                throw new IllegalStateException("Injected handler failure");
                            }
                            received.add(message);
                        });
        inbox.reserve().publish("failure");
        inbox.reserve().publish("cleanup");
        var failed = scheduler.poll();
        assertThrows(IllegalStateException.class, failed::run);
        assertEquals(1, inbox.snapshot().occupied());
        assertEquals(0, inbox.snapshot().processing());
        counts(scheduler, 0, 1, 0);
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of("cleanup"), received);
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void staleTurnAndNotificationCannotReleaseTheNextGenerationOfAdmission() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var inbox = scheduler.<String>inbox(1, received::add);
        var old = inbox.reserve();
        old.publish("old");
        var previous = scheduler.poll();
        previous.run();
        var current = inbox.reserve();
        assertFalse(old.cancel());
        assertFalse(old.publish("duplicate"));
        assertThrows(IllegalStateException.class, previous::run);
        counts(scheduler, 1, 0, 0);
        current.publish("current");
        scheduler.poll().run();
        assertEquals(List.of("old", "current"), received);
    }

    @Test
    void publicationDuringTheLastHandlerCannotLoseTheNextWake() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var received = new ArrayList<Integer>();
        var inbox =
                scheduler.<Integer>inbox(
                        2,
                        message -> {
                            received.add(message);
                            if (message == 1) {
                                entered.countDown();
                                await(release);
                            }
                        });
        var first = inbox.reserve();
        var late = inbox.reserve();
        first.publish(1);
        var worker = Executors.newSingleThreadExecutor();
        try {
            var running = worker.submit(() -> scheduler.poll().run());
            await(entered);
            assertFalse(first.cancel());
            assertTrue(late.publish(2));
            counts(scheduler, 0, 0, 1);
            assertNull(scheduler.poll());
            release.countDown();
            assertEquals(1, running.get(5, TimeUnit.SECONDS));
            counts(scheduler, 0, 1, 0);
            assertEquals(1, scheduler.poll().run());
            assertEquals(List.of(1, 2), received);
            counts(scheduler, 0, 0, 0);
        } finally {
            release.countDown();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void completionOfAnEmptyTurnAndPublicationRaceCannotLoseOrDuplicateAMessage() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                var scheduler = new ControlScheduler(1, 1);
                var received = new ArrayList<Integer>();
                var inbox = scheduler.<Integer>inbox(1, received::add);
                var retracted = inbox.reserve();
                retracted.publish(-1);
                var turn = scheduler.poll();
                retracted.cancel();
                var late = inbox.reserve();
                var start = new CountDownLatch(1);
                var finishing =
                        racers.submit(
                                () -> {
                                    await(start);
                                    return turn.run();
                                });
                var publishing =
                        racers.submit(
                                () -> {
                                    await(start);
                                    return late.publish(1);
                                });
                start.countDown();
                int processed = finishing.get(5, TimeUnit.SECONDS);
                assertTrue(publishing.get(5, TimeUnit.SECONDS));
                var next = scheduler.poll();
                if (next != null) {
                    processed += next.run();
                }
                assertEquals(1, processed);
                assertEquals(List.of(1), received);
                counts(scheduler, 0, 0, 0);
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void workersShareTheQueueWithoutConcurrentOwnersOrPerInboxThreads() throws Exception {
        int inboxCount = 16;
        int messagesPerInbox = 24;
        var scheduler = new ControlScheduler(inboxCount, 3);
        var received = new ArrayList<List<Integer>>();
        var remaining = new CountDownLatch(inboxCount * messagesPerInbox);
        var overlap = new AtomicInteger();
        var totalRunning = new AtomicInteger();
        for (int index = 0; index < inboxCount; index++) {
            var activeOwners = new AtomicInteger();
            var messages = new ArrayList<Integer>();
            received.add(messages);
            var inbox =
                    scheduler.<Integer>inbox(
                            messagesPerInbox,
                            message -> {
                                if (activeOwners.incrementAndGet() != 1) {
                                    overlap.incrementAndGet();
                                }
                                int concurrency = totalRunning.incrementAndGet();
                                try {
                                    assertTrue(concurrency <= 4);
                                    messages.add(message);
                                } finally {
                                    totalRunning.decrementAndGet();
                                    activeOwners.decrementAndGet();
                                    remaining.countDown();
                                }
                            });
            for (int message = 0; message < messagesPerInbox; message++) {
                inbox.reserve().publish(message);
            }
        }
        scheduler.seal();
        var workers = Executors.newFixedThreadPool(4);
        try {
            var exits = new ArrayList<Future<Integer>>();
            for (int index = 0; index < 4; index++) {
                exits.add(
                        workers.submit(
                                () -> {
                                    int processed = 0;
                                    ControlScheduler.Turn<?> turn;
                                    while ((turn = scheduler.take()) != null) {
                                        processed += turn.run();
                                    }
                                    return processed;
                                }));
            }
            await(remaining);
            int processed = 0;
            for (var exit : exits) {
                processed += exit.get(5, TimeUnit.SECONDS);
            }
            assertEquals(inboxCount * messagesPerInbox, processed);
            assertEquals(0, overlap.get());
            for (var messages : received) {
                assertEquals(
                        java.util.stream.IntStream.range(0, messagesPerInbox).boxed().toList(),
                        messages);
            }
            assertTrue(scheduler.snapshot().drained());
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void sealingCannotPretendThatAnUnpublishedExternalCompletionHasDrained() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new AtomicReference<String>();
        var inbox = scheduler.inbox(1, received::set);
        var completion = inbox.reserve();
        var entering = new CountDownLatch(1);
        var worker = Executors.newSingleThreadExecutor();
        try {
            var exit =
                    worker.submit(
                            () -> {
                                entering.countDown();
                                var turn = scheduler.take();
                                assertNotNull(turn);
                                turn.run();
                                return scheduler.take();
                            });
            await(entering);
            scheduler.seal();
            assertFalse(scheduler.snapshot().drained());
            assertFalse(exit.isDone());
            assertTrue(completion.publish("settlement"));
            assertNull(exit.get(5, TimeUnit.SECONDS));
            assertEquals("settlement", received.get());
            assertTrue(scheduler.snapshot().drained());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void rollingBackTheFinalReservationWakesSealedWorkersForExit() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var completion = scheduler.inbox(1, message -> fail("Rolled back")).reserve();
        scheduler.seal();
        var worker = Executors.newSingleThreadExecutor();
        try {
            var exit = worker.submit(scheduler::take);
            assertFalse(scheduler.snapshot().drained());
            completion.close();
            assertNull(exit.get(5, TimeUnit.SECONDS));
            assertTrue(scheduler.snapshot().drained());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void automaticCloseCannotRetractAnAcceptedMessageOrItsWakeObligation() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var received = new ArrayList<String>();
        var inbox = scheduler.<String>inbox(1, received::add);
        try (var notification = inbox.reserve()) {
            assertTrue(notification.publish("accepted completion"));
        }
        counts(scheduler, 0, 1, 0);
        assertEquals(1, inbox.snapshot().occupied());
        assertThrows(RejectedExecutionException.class, inbox::reserve);
        assertEquals(1, scheduler.poll().run());
        assertEquals(List.of("accepted completion"), received);
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void repeatedlyClosingAnUnusedOrStaleHandleCannotOverReleaseGlobalCapacity() {
        var scheduler = new ControlScheduler(1, 1);
        var inbox = scheduler.inbox(1, message -> fail("No messages published"));
        var abandoned = inbox.reserve();
        abandoned.close();
        abandoned.close();
        counts(scheduler, 0, 0, 0);
        try (var current = inbox.reserve()) {
            abandoned.close();
            counts(scheduler, 1, 0, 0);
        }
        counts(scheduler, 0, 0, 0);
        abandoned.close();
        counts(scheduler, 0, 0, 0);
    }

    @Test
    void publicationAndAutomaticCloseRaceCannotLoseAnAcceptedWake() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                var scheduler = new ControlScheduler(1, 1);
                var received = new AtomicInteger();
                var inbox = scheduler.<Integer>inbox(1, value -> received.addAndGet(value));
                var notification = inbox.reserve();
                var start = new CountDownLatch(1);
                var publication =
                        racers.submit(
                                () -> {
                                    await(start);
                                    return notification.publish(1);
                                });
                var closing =
                        racers.submit(
                                () -> {
                                    await(start);
                                    notification.close();
                                    return null;
                                });
                start.countDown();
                boolean accepted = publication.get(5, TimeUnit.SECONDS);
                closing.get(5, TimeUnit.SECONDS);
                if (accepted) {
                    counts(scheduler, 0, 1, 0);
                    assertEquals(1, scheduler.poll().run());
                } else {
                    assertNull(scheduler.poll());
                }
                assertEquals(accepted ? 1 : 0, received.get());
                counts(scheduler, 0, 0, 0);
                notification.close();
                counts(scheduler, 0, 0, 0);
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void aTurnCanBeStartedOnlyOnceEvenByConcurrentWorkers() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var inbox =
                scheduler.inbox(
                        1,
                        message -> {
                            entered.countDown();
                            await(release);
                        });
        inbox.reserve().publish("message");
        var turn = scheduler.poll();
        var worker = Executors.newSingleThreadExecutor();
        try {
            var running = worker.submit(turn::run);
            await(entered);
            assertThrows(IllegalStateException.class, turn::run);
            assertNull(scheduler.poll());
            release.countDown();
            assertEquals(1, running.get(5, TimeUnit.SECONDS));
            counts(scheduler, 0, 0, 0);
        } finally {
            release.countDown();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void idleAddressesConsumeNoGlobalQuotaAndSchedulersDoNotShareCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new ControlScheduler(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new ControlScheduler(1, 0));
        var first = new ControlScheduler(1, 1);
        assertThrows(IllegalArgumentException.class, () -> first.inbox(0, message -> {}));
        assertThrows(NullPointerException.class, () -> first.inbox(1, null));
        for (int index = 0; index < 10_000; index++) {
            first.inbox(1, message -> {});
        }
        counts(first, 0, 0, 0);
        var reserved = first.inbox(1, message -> {}).reserve();
        var second = new ControlScheduler(1, 1);
        var independent = second.inbox(1, message -> {}).reserve();
        reserved.close();
        counts(first, 0, 0, 0);
        counts(second, 1, 0, 0);
        independent.close();
        counts(second, 0, 0, 0);
    }
}
