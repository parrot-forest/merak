package merak.runtime.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ControlRetirementTest {
    @Test
    void retirementInvalidatesOldUnpublishedAndQueuedHandlesWithoutReleasingTheProcessingFrame() {
        var mailbox = new ControlMailbox<String>(3);
        var processing = mailbox.reserve();
        var queued = mailbox.reserve();
        var late = mailbox.reserve();
        processing.publish("processing");
        queued.publish("queued");
        var delivery = mailbox.poll();
        assertEquals(2, mailbox.retirePending());
        assertEquals(0, mailbox.retirePending());
        assertEquals("processing", delivery.message());
        assertEquals(1, mailbox.snapshot().processing());
        assertFalse(mailbox.snapshot().drained());
        assertFalse(late.publish("late"));
        assertFalse(queued.cancel());
        late.close();
        assertEquals(1, mailbox.snapshot().occupied());
        delivery.close();
        delivery.close();
        assertTrue(mailbox.snapshot().drained());
        assertThrows(RejectedExecutionException.class, mailbox::reserve);
    }

    @Test
    void aClaimedNativeTurnStillOwnsItsPumpShareUntilTheCarrierFinishesAfterRetirement()
            throws Exception {
        var transported = new ArrayDeque<ControlPump.Dispatch>();
        var pump = new ControlPump(1, 1, 1, () -> {}, transported::addLast);
        var received = new ArrayList<Integer>();
        var address = new ControlAddress<Integer>(new Object(), pump, 2, received::add);
        var late = address.reserve();
        address.reserve().publish(1);
        pump.dispatchReady();
        var nativeTurn = transported.removeFirst();
        assertEquals(2, address.retirePending());
        assertTrue(address.snapshot().drained());
        assertEquals(1, pump.snapshot().inFlight());
        assertEquals(1, pump.scheduler().snapshot().running());
        assertThrows(
                RejectedExecutionException.class,
                () -> pump.scheduler().<Integer>inbox(1, received::add).reserve());
        nativeTurn.run();
        assertTrue(received.isEmpty());
        assertEquals(0, pump.snapshot().inFlight());
        assertEquals(0, pump.scheduler().snapshot().occupied());
        assertFalse(late.publish(2));
        var next = pump.scheduler().<Integer>inbox(1, received::add);
        next.reserve().publish(3);
        pump.dispatchReady();
        transported.removeFirst().run();
        assertEquals(List.of(3), received);
    }

    @Test
    void retirementRemovesReadyEntriesAndDoesNotKeepRetiredAddressesInTheScheduler()
            throws Exception {
        var transported = new ArrayDeque<ControlPump.Dispatch>();
        var pump = new ControlPump(1, 1, 1, () -> {}, transported::addLast);
        var received = new AtomicInteger();
        for (int cell = 0; cell < 1000; cell++) {
            var address =
                    new ControlAddress<Integer>(
                            new Object(), pump, 2, ignored -> received.incrementAndGet());
            address.reserve().publish(cell);
            address.reserve();
            assertEquals(2, address.retirePending());
            assertEquals(0, pump.scheduler().snapshot().occupied());
            assertEquals(0, pump.scheduler().snapshot().queued());
        }
        pump.dispatchReady();
        assertTrue(transported.isEmpty());
        assertEquals(0, received.get());
    }

    @Test
    void retirementRacingWithPublicationCannotReopenOrDoubleReleaseTheOldMailbox()
            throws Exception {
        var worker = Executors.newSingleThreadExecutor();
        try {
            for (int iteration = 0; iteration < 300; iteration++) {
                var mailbox = new ControlMailbox<Integer>(1);
                var notification = mailbox.reserve();
                var start = new CountDownLatch(1);
                var publisher =
                        worker.submit(
                                () -> {
                                    assertTrue(start.await(5, TimeUnit.SECONDS));
                                    return notification.publish(42);
                                });
                start.countDown();
                assertEquals(1, mailbox.retirePending());
                publisher.get(5, TimeUnit.SECONDS);
                assertTrue(mailbox.snapshot().drained());
                assertFalse(notification.cancel());
                assertFalse(notification.publish(43));
                notification.close();
                assertEquals(0, mailbox.snapshot().occupied());
            }
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void addressesFromDifferentRuntimeIdentitiesCannotBeConfusedEvenWhenIdentitiesCompareEqual() {
        var identity = new String("same");
        var another = new String("same");
        var pump = new ControlPump(1, 1, 1, () -> {}, ignored -> {});
        var address = new ControlAddress<Integer>(identity, pump, 1, ignored -> {});
        assertTrue(address.belongsTo(identity));
        assertFalse(address.belongsTo(another));
        assertFalse(address.belongsTo(null));
    }
}
