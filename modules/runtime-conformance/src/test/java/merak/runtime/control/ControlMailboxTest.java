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

import static org.junit.jupiter.api.Assertions.*;

/** 容量守恒、接受后发布、撤回/领取竞争以及owner真实处理结束的合同。 */
@Timeout(30)
class ControlMailboxTest {
    private static void gate(CountDownLatch gate) {
        try {
            assertTrue(gate.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static void counts(
            ControlMailbox<?> mailbox, int reserved, int queued, int processing) {
        var snapshot = mailbox.snapshot();
        assertEquals(reserved, snapshot.reserved());
        assertEquals(queued, snapshot.queued());
        assertEquals(processing, snapshot.processing());
        assertEquals(reserved + queued + processing, snapshot.occupied());
        assertTrue(snapshot.occupied() <= snapshot.capacity());
    }

    @Test
    void everyStageRetainsItsCapacityUntilActualProcessingFinishes() {
        var mailbox = new ControlMailbox<String>(1);
        var notification = mailbox.reserve();
        counts(mailbox, 1, 0, 0);
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        assertTrue(notification.publish("accepted result"));
        counts(mailbox, 0, 1, 0);
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        var delivery = mailbox.poll();
        counts(mailbox, 0, 0, 1);
        assertEquals("accepted result", delivery.message());
        assertFalse(notification.cancel());
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        delivery.close();
        delivery.close();
        counts(mailbox, 0, 0, 0);
        assertThrows(IllegalStateException.class, delivery::message);
        try (var next = mailbox.reserve()) {
            counts(mailbox, 1, 0, 0);
        }
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void saturatedOrdinaryMessagesCannotRejectAPreviouslyReservedCompletion() {
        var mailbox = new ControlMailbox<String>(3);
        var completion = mailbox.reserve();
        mailbox.reserve().publish("first request");
        mailbox.reserve().publish("second request");
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        assertTrue(completion.publish("completion"));
        counts(mailbox, 0, 3, 0);
        for (var expected : List.of("first request", "second request", "completion")) {
            try (var delivery = mailbox.poll()) {
                assertEquals(expected, delivery.message());
            }
        }
        assertNull(mailbox.poll());
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void admissionCanBeSealedWhileAcceptedOperationsStillFinishAndDrain() {
        var mailbox = new ControlMailbox<String>(3);
        var first = mailbox.reserve();
        var abandoned = mailbox.reserve();
        mailbox.reserve().publish("already queued");
        mailbox.seal();
        mailbox.seal();
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        assertThrows(RejectedExecutionException.class, () -> mailbox.reserve(2));
        assertFalse(mailbox.snapshot().drained());
        assertTrue(first.publish("late result"));
        abandoned.close();
        for (var expected : List.of("already queued", "late result")) {
            try (var delivery = mailbox.poll()) {
                assertEquals(expected, delivery.message());
                assertFalse(mailbox.snapshot().drained());
            }
        }
        assertTrue(mailbox.snapshot().drained());
    }

    @Test
    void batchReservationIsAtomicAndFailedAdmissionCannotRunItsFollowingSideEffect() {
        var mailbox = new ControlMailbox<Integer>(3);
        var first = mailbox.reserve();
        var sideEffects = new AtomicInteger();
        assertThrows(
                RejectedExecutionException.class,
                () -> {
                    var notifications = mailbox.reserve(3);
                    sideEffects.incrementAndGet();
                    notifications.forEach(notification -> notification.close());
                });
        assertEquals(0, sideEffects.get());
        counts(mailbox, 1, 0, 0);
        var pair = mailbox.reserve(2);
        counts(mailbox, 3, 0, 0);
        assertThrows(UnsupportedOperationException.class, pair::clear);
        first.cancel();
        pair.forEach(reservation -> reservation.close());
        counts(mailbox, 0, 0, 0);
        assertThrows(IllegalArgumentException.class, () -> mailbox.reserve(0));
        assertThrows(IllegalArgumentException.class, () -> mailbox.reserve(-1));
        counts(mailbox, 0, 0, 0);
        var tooLarge =
                assertThrows(
                        RejectedExecutionException.class, () -> mailbox.reserve(Integer.MAX_VALUE));
        assertNotNull(tooLarge);
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void staleReservationAndDeliveryCannotReleaseANewerMessagesCapacity() {
        var mailbox = new ControlMailbox<String>(1);
        var old = mailbox.reserve();
        old.publish("old");
        var delivery = mailbox.poll();
        delivery.close();
        var current = mailbox.reserve();
        for (int index = 0; index < 20; index++) {
            delivery.close();
            old.close();
            assertFalse(old.publish("duplicate"));
        }
        counts(mailbox, 1, 0, 0);
        assertTrue(current.publish("new"));
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        try (var next = mailbox.poll()) {
            assertEquals("new", next.message());
        }
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void handlerFailureStillReleasesExactlyTheClaimedMessagesCapacity() {
        var mailbox = new ControlMailbox<String>(2);
        mailbox.reserve().publish("failure");
        mailbox.reserve().publish("next");
        assertThrows(
                IllegalStateException.class,
                () -> {
                    try (var delivery = mailbox.poll()) {
                        assertEquals("failure", delivery.message());
                        throw new IllegalStateException("injected handler failure");
                    }
                });
        counts(mailbox, 0, 1, 0);
        try (var delivery = mailbox.poll()) {
            assertEquals("next", delivery.message());
        }
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void aSecondOwnerCannotClaimBeforeTheFirstDeliveryCompletes() {
        var mailbox = new ControlMailbox<Integer>(2);
        mailbox.reserve().publish(1);
        mailbox.reserve().publish(2);
        try (var first = mailbox.poll()) {
            assertThrows(IllegalStateException.class, mailbox::poll);
            assertEquals(1, first.message());
            counts(mailbox, 0, 1, 1);
        }
        try (var second = mailbox.poll()) {
            assertEquals(2, second.message());
        }
    }

    @Test
    void cancelledQueuedMessagesDoNotRemainAsUnboundedQueueTombstones() {
        var mailbox = new ControlMailbox<Integer>(2);
        var original = mailbox.reserve();
        original.publish(-1);
        for (int index = 0; index < 10_000; index++) {
            var transientMessage = mailbox.reserve();
            transientMessage.publish(index);
            assertTrue(transientMessage.cancel());
            counts(mailbox, 0, 1, 0);
        }
        try (var delivery = mailbox.poll()) {
            assertEquals(-1, delivery.message());
        }
        assertNull(mailbox.poll());
    }

    @Test
    void nullPayloadDoesNotConsumeTheReservedPublicationRight() {
        assertThrows(IllegalArgumentException.class, () -> new ControlMailbox<>(0));
        var mailbox = new ControlMailbox<String>(1);
        var slot = mailbox.reserve();
        assertThrows(NullPointerException.class, () -> slot.publish(null));
        counts(mailbox, 1, 0, 0);
        assertTrue(slot.publish("valid"));
        assertFalse(slot.publish("duplicate"));
        assertTrue(slot.cancel());
        assertNull(mailbox.poll());
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void sealingBetweenAdmissionAndPublicationPreservesTheAcceptedCompletion() throws Exception {
        var mailbox = new ControlMailbox<String>(1);
        var admitted = new CountDownLatch(1);
        var sealed = new CountDownLatch(1);
        var producer = Executors.newSingleThreadExecutor();
        try {
            var completion =
                    producer.submit(
                            () -> {
                                var notification = mailbox.reserve();
                                admitted.countDown();
                                gate(sealed);
                                return notification.publish("late completion");
                            });
            gate(admitted);
            mailbox.seal();
            assertThrows(RejectedExecutionException.class, mailbox::reserve);
            sealed.countDown();
            assertTrue(completion.get(5, TimeUnit.SECONDS));
            try (var delivery = mailbox.poll()) {
                assertEquals("late completion", delivery.message());
                assertFalse(mailbox.snapshot().drained());
            }
            assertTrue(mailbox.snapshot().drained());
        } finally {
            sealed.countDown();
            producer.shutdownNow();
            assertTrue(producer.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancellationAndClaimingHaveBothDeterministicOwnershipOutcomes() {
        var mailbox = new ControlMailbox<String>(1);
        var cancelled = mailbox.reserve();
        cancelled.publish("retractable request");
        assertTrue(cancelled.cancel());
        assertNull(mailbox.poll());
        var claimed = mailbox.reserve();
        claimed.publish("accepted completion");
        try (var delivery = mailbox.poll()) {
            assertFalse(claimed.cancel());
            assertEquals("accepted completion", delivery.message());
            counts(mailbox, 0, 0, 1);
            assertThrows(RejectedExecutionException.class, mailbox::reserve);
        }
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void automaticCloseRollsBackOnlyUnpublishedReservations() {
        var mailbox = new ControlMailbox<String>(1);
        try (var unused = mailbox.reserve()) {
            counts(mailbox, 1, 0, 0);
        }
        counts(mailbox, 0, 0, 0);
        try (var notification = mailbox.reserve()) {
            assertTrue(notification.publish("accepted completion"));
        }
        counts(mailbox, 0, 1, 0);
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        try (var delivery = mailbox.poll()) {
            assertEquals("accepted completion", delivery.message());
        }
        counts(mailbox, 0, 0, 0);
    }

    @Test
    void publicationAndAutomaticCloseRacePreservesEveryAcceptedNotification() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                var mailbox = new ControlMailbox<String>(1);
                var notification = mailbox.reserve();
                var start = new CountDownLatch(1);
                var publication =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    return notification.publish("accepted completion");
                                });
                var closing =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    notification.close();
                                });
                start.countDown();
                boolean accepted = publication.get(5, TimeUnit.SECONDS);
                closing.get(5, TimeUnit.SECONDS);
                if (accepted) {
                    counts(mailbox, 0, 1, 0);
                    try (var delivery = mailbox.poll()) {
                        assertEquals("accepted completion", delivery.message());
                    }
                } else {
                    assertNull(mailbox.poll());
                }
                counts(mailbox, 0, 0, 0);
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void publishAndCancelRaceHasOnlyAQueuedMessageOrAnEmptyReleasedSlot() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                var mailbox = new ControlMailbox<String>(1);
                var slot = mailbox.reserve();
                var start = new CountDownLatch(1);
                var published =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    return slot.publish("result");
                                });
                var cancelled =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    return slot.cancel();
                                });
                start.countDown();
                published.get(5, TimeUnit.SECONDS);
                assertTrue(cancelled.get(5, TimeUnit.SECONDS));
                counts(mailbox, 0, 0, 0);
                assertNull(mailbox.poll());
                assertFalse(slot.publish("late"));
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancelAndClaimRaceCannotReleaseProcessingCapacity() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 300; round++) {
                var mailbox = new ControlMailbox<String>(1);
                var slot = mailbox.reserve();
                slot.publish("result");
                var start = new CountDownLatch(1);
                var claimed =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    return mailbox.poll();
                                });
                var cancelled =
                        racers.submit(
                                () -> {
                                    gate(start);
                                    return slot.cancel();
                                });
                start.countDown();
                var delivery = claimed.get(5, TimeUnit.SECONDS);
                if (cancelled.get(5, TimeUnit.SECONDS)) {
                    assertNull(delivery);
                } else {
                    assertNotNull(delivery);
                    counts(mailbox, 0, 0, 1);
                    assertThrows(RejectedExecutionException.class, mailbox::reserve);
                    delivery.close();
                }
                counts(mailbox, 0, 0, 0);
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentSendersPublishExactlyOneMessageForEachReservation() throws Exception {
        var mailbox = new ControlMailbox<Integer>(64);
        var slots = mailbox.reserve(64);
        var racers = Executors.newFixedThreadPool(8);
        try {
            List<Future<Boolean>> results = new ArrayList<>();
            var start = new CountDownLatch(1);
            for (int index = 0; index < 64; index++) {
                int value = index;
                var slot = slots.get(index);
                for (int duplicate = 0; duplicate < 3; duplicate++) {
                    results.add(
                            racers.submit(
                                    () -> {
                                        gate(start);
                                        return slot.publish(value);
                                    }));
                }
            }
            start.countDown();
            int winners = 0;
            for (var result : results) {
                if (result.get(5, TimeUnit.SECONDS)) winners++;
            }
            assertEquals(64, winners);
            counts(mailbox, 0, 64, 0);
            var messages = new java.util.HashSet<Integer>();
            ControlMailbox<Integer>.Delivery delivery;
            while ((delivery = mailbox.poll()) != null) {
                assertTrue(messages.add(delivery.message()));
                delivery.close();
            }
            assertEquals(64, messages.size());
            counts(mailbox, 0, 0, 0);
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void separateMailboxesAndOldHandlesCannotChangeEachOthersBudget() {
        var left = new ControlMailbox<String>(1);
        var right = new ControlMailbox<String>(1);
        var leftSlot = left.reserve();
        var rightSlot = right.reserve();
        leftSlot.close();
        counts(left, 0, 0, 0);
        counts(right, 1, 0, 0);
        left.seal();
        assertTrue(rightSlot.publish("right"));
        try (var delivery = right.poll()) {
            assertEquals("right", delivery.message());
            assertTrue(left.snapshot().drained());
        }
    }
}
