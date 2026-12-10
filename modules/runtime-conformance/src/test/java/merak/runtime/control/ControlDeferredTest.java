package merak.runtime.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ControlDeferredTest {
    @Test
    void deferredFrameHoldsCapacityAndOldPublisherCannotWithdrawItsContinuation() {
        var mailbox = new ControlMailbox<Integer>(1);
        var publisher = mailbox.reserve();
        publisher.publish(1);
        var delivery = mailbox.poll();
        var held = delivery.defer(2);
        delivery.close();
        assertEquals(1, mailbox.snapshot().reserved());
        assertEquals(0, mailbox.snapshot().processing());
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
        assertFalse(publisher.cancel());
        assertTrue(held.requeue(3));
        held.close();
        assertFalse(held.requeue(4));
        assertFalse(publisher.cancel());
        try (var resumed = mailbox.poll()) {
            assertEquals(3, resumed.message());
        }
        assertEquals(0, mailbox.snapshot().occupied());
    }

    @Test
    void oldDeliveryAndDeferredHandlesCannotReleaseNewReservationsOrProcessingFrames() {
        var mailbox = new ControlMailbox<Integer>(1);
        mailbox.reserve().publish(1);
        var original = mailbox.poll();
        var held = original.defer(2);
        held.close();
        held.close();
        var next = mailbox.reserve();
        next.publish(42);
        var processing = mailbox.poll();
        original.close();
        held.close();
        assertEquals(1, mailbox.snapshot().processing());
        assertEquals(42, processing.message());
        processing.close();
        assertEquals(0, mailbox.snapshot().occupied());
    }

    @Test
    void acceptedDeferredWorkCanRequeueAfterSealButCannotResurrectAfterRetirement() {
        var mailbox = new ControlMailbox<Integer>(1);
        mailbox.reserve().publish(1);
        var first = mailbox.poll();
        var held = first.defer(2);
        first.close();
        mailbox.seal();
        assertTrue(held.requeue(3));
        var resumed = mailbox.poll();
        var next = resumed.defer(4);
        resumed.close();
        assertEquals(1, mailbox.retirePending());
        assertFalse(next.requeue(5));
        next.close();
        assertThrows(IllegalStateException.class, next::message);
        assertTrue(mailbox.snapshot().drained());
    }

    @Test
    void heldMessageKeepsItsGlobalWakeCreditAndRequeuesWithoutNewAdmission() throws Exception {
        var scheduler = new ControlScheduler(1, 1);
        var address = new AtomicReference<ControlScheduler.Inbox<Integer>>();
        var held = new AtomicReference<ControlScheduler.Inbox<Integer>.Deferred>();
        var received = new ArrayList<Integer>();
        address.set(
                scheduler.inbox(
                        1,
                        message -> {
                            if (message == 1) {
                                held.set(address.get().deferCurrent(2));
                                assertThrows(
                                        IllegalStateException.class,
                                        () -> address.get().deferCurrent(3));
                            } else received.add(message);
                        }));
        address.get().reserve().publish(1);
        scheduler.poll().run();
        assertEquals(1, scheduler.snapshot().reserved());
        assertEquals(0, scheduler.snapshot().queued());
        assertThrows(
                RejectedExecutionException.class,
                () -> scheduler.inbox(1, ignored -> {}).reserve());
        assertThrows(IllegalStateException.class, () -> address.get().deferCurrent(4));
        scheduler.seal();
        assertTrue(held.get().requeue(42));
        scheduler.poll().run();
        assertEquals(List.of(42), received);
        assertTrue(scheduler.snapshot().drained());
    }

    @Test
    void closeAndRequeueRaceReturnsExactlyOneCreditAndNeverTouchesItsSuccessor() throws Exception {
        var callers = Executors.newFixedThreadPool(2);
        try {
            for (int iteration = 0; iteration < 300; iteration++) {
                var mailbox = new ControlMailbox<Integer>(1);
                var publisher = mailbox.reserve();
                publisher.publish(1);
                var delivery = mailbox.poll();
                var held = delivery.defer(2);
                delivery.close();
                var start = new CyclicBarrier(2);
                var requeue =
                        callers.submit(
                                () -> {
                                    start.await(5, TimeUnit.SECONDS);
                                    return held.requeue(3);
                                });
                var close =
                        callers.submit(
                                () -> {
                                    start.await(5, TimeUnit.SECONDS);
                                    held.close();
                                    return null;
                                });
                boolean queued = requeue.get(5, TimeUnit.SECONDS);
                close.get(5, TimeUnit.SECONDS);
                assertFalse(publisher.cancel());
                assertEquals(queued ? 1 : 0, mailbox.snapshot().queued());
                if (queued) mailbox.poll().close();
                var successor = mailbox.reserve();
                held.close();
                delivery.close();
                assertEquals(1, mailbox.snapshot().reserved());
                successor.close();
                assertEquals(0, mailbox.snapshot().occupied());
            }
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
