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
class ControlPumpTest {
    private static final class Carrier implements ControlPump.Carrier {
        private final ArrayDeque<ControlPump.Dispatch> dispatched = new ArrayDeque<>();
        private final AtomicInteger wakes = new AtomicInteger();

        @Override
        public synchronized void dispatch(ControlPump.Dispatch dispatch) {
            dispatched.addLast(dispatch);
        }

        synchronized ControlPump.Dispatch take() {
            return java.util.Objects.requireNonNull(dispatched.pollFirst());
        }

        synchronized int size() {
            return dispatched.size();
        }

        ControlPump pump(int capacity, int events, int parallelism) {
            return new ControlPump(capacity, events, parallelism, wakes::incrementAndGet, this);
        }
    }

    @Test
    void messagesShareOneWakeAndBusinessRunsOnlyOnTheSelectedCellCarrier() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(2, 8, 2);
        var received = new ArrayList<Integer>();
        var inbox = pump.scheduler().<Integer>inbox(8, received::add);
        for (int value = 0; value < 8; value++) {
            inbox.reserve().publish(value);
        }
        assertEquals(1, carrier.wakes.get());
        assertTrue(received.isEmpty());
        pump.dispatchReady();
        assertTrue(received.isEmpty());
        assertEquals(1, carrier.size());
        var dispatch = carrier.take();
        assertSame(inbox, dispatch.inbox());
        dispatch.run();
        assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7), received);
        assertEquals(0, pump.snapshot().inFlight());
        assertEquals(0, pump.scheduler().snapshot().occupied());
    }

    @Test
    void inFlightBoundPreventsNativeCarrierBacklogAndReadyCellsKeepTheirFifoOrder()
            throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(3, 1, 1);
        var received = new ArrayList<String>();
        var first = pump.scheduler().<String>inbox(2, received::add);
        var second = pump.scheduler().<String>inbox(1, received::add);
        var third = pump.scheduler().<String>inbox(1, received::add);
        first.reserve().publish("first.1");
        first.reserve().publish("first.2");
        second.reserve().publish("second");
        third.reserve().publish("third");
        assertThrows(
                RejectedExecutionException.class,
                () -> pump.scheduler().<String>inbox(1, received::add).reserve());
        pump.dispatchReady();
        assertEquals(1, carrier.size());
        assertEquals(1, pump.snapshot().inFlight());
        assertEquals(2, pump.scheduler().snapshot().queued());
        for (int turn = 0; turn < 4; turn++) {
            carrier.take().run();
            pump.dispatchReady();
            assertTrue(carrier.size() <= 1);
        }
        assertEquals(List.of("first.1", "second", "third", "first.2"), received);
        assertEquals(0, pump.snapshot().inFlight());
    }

    @Test
    void reservedUnpublishedCompletionStillRunsAfterSchedulerSeals() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(1, 1, 1);
        var received = new ArrayList<String>();
        var inbox = pump.scheduler().<String>inbox(1, received::add);
        var completion = inbox.reserve();
        pump.scheduler().seal();
        assertThrows(RejectedExecutionException.class, inbox::reserve);
        assertFalse(pump.scheduler().snapshot().drained());
        assertEquals(0, carrier.wakes.get());
        assertTrue(completion.publish("accepted completion"));
        pump.dispatchReady();
        carrier.take().run();
        assertEquals(List.of("accepted completion"), received);
        assertTrue(pump.scheduler().snapshot().drained());
    }

    @Test
    void cancelledReadyEntriesDoNotProduceASecondUnboundedWakeQueue() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(1, 1, 1);
        var received = new ArrayList<Integer>();
        var inbox = pump.scheduler().<Integer>inbox(1, received::add);
        for (int value = 0; value < 1000; value++) {
            var message = inbox.reserve();
            message.publish(value);
            assertTrue(message.cancel());
        }
        assertEquals(1, carrier.wakes.get());
        assertTrue(pump.snapshot().wakePending());
        assertEquals(0, pump.scheduler().snapshot().occupied());
        inbox.reserve().publish(42);
        assertEquals(1, carrier.wakes.get());
        pump.dispatchReady();
        carrier.take().run();
        assertEquals(List.of(42), received);
    }

    @Test
    void duplicateDispatchCannotReleaseAnotherCellsInFlightShare() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(2, 1, 2);
        var inbox = pump.scheduler().<Integer>inbox(2, ignored -> {});
        var other = pump.scheduler().<Integer>inbox(1, ignored -> {});
        inbox.reserve().publish(1);
        inbox.reserve().publish(2);
        other.reserve().publish(3);
        pump.dispatchReady();
        var first = carrier.take();
        first.run();
        assertEquals(1, pump.snapshot().inFlight());
        assertThrows(IllegalStateException.class, first::run);
        assertEquals(1, pump.snapshot().inFlight());
        carrier.take().run();
        pump.dispatchReady();
        carrier.take().run();
        assertEquals(0, pump.snapshot().inFlight());
    }

    @Test
    void failedHandlerReleasesItsTurnAndKeepsAcceptedCleanupAndOtherCellsReady() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(2, 8, 1);
        var received = new ArrayList<String>();
        var broken =
                pump.scheduler()
                        .<String>inbox(
                                2,
                                message -> {
                                    if (message.equals("failure")) {
                                        throw new IllegalStateException("controlled failure");
                                    }
                                    received.add(message);
                                });
        var other = pump.scheduler().<String>inbox(1, received::add);
        broken.reserve().publish("failure");
        broken.reserve().publish("cleanup");
        other.reserve().publish("other");
        pump.dispatchReady();
        assertThrows(IllegalStateException.class, carrier.take()::run);
        assertEquals(0, pump.snapshot().inFlight());
        pump.dispatchReady();
        carrier.take().run();
        pump.dispatchReady();
        carrier.take().run();
        assertEquals(List.of("other", "cleanup"), received);
        assertEquals(0, pump.scheduler().snapshot().occupied());
    }

    @Test
    void differentCellsCanRunConcurrentlyWithoutHoldingTheGlobalSchedulingLock() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(2, 1, 2);
        var entered = new CountDownLatch(2);
        var released = new CountDownLatch(1);
        var processed = new AtomicInteger();
        for (int cell = 0; cell < 2; cell++) {
            pump.scheduler()
                    .<Integer>inbox(
                            1,
                            ignored -> {
                                entered.countDown();
                                assertTrue(released.await(5, TimeUnit.SECONDS));
                                processed.incrementAndGet();
                            })
                    .reserve()
                    .publish(cell);
        }
        pump.dispatchReady();
        var workers = Executors.newFixedThreadPool(2);
        try {
            var first = carrier.take();
            var second = carrier.take();
            var one =
                    workers.submit(
                            () -> {
                                first.run();
                                return null;
                            });
            var two =
                    workers.submit(
                            () -> {
                                second.run();
                                return null;
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(2, pump.snapshot().inFlight());
            assertEquals(2, pump.scheduler().snapshot().running());
            released.countDown();
            one.get(5, TimeUnit.SECONDS);
            two.get(5, TimeUnit.SECONDS);
            assertEquals(2, processed.get());
            assertEquals(0, pump.snapshot().inFlight());
        } finally {
            released.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void publishingWhileLastTurnEndsCannotLoseTheNextWake() throws Exception {
        var carrier = new Carrier();
        var pump = carrier.pump(1, 1, 1);
        var received = new AtomicInteger();
        var inbox = pump.scheduler().<Integer>inbox(2, ignored -> received.incrementAndGet());
        var worker = Executors.newSingleThreadExecutor();
        try {
            for (int iteration = 0; iteration < 300; iteration++) {
                inbox.reserve().publish(1);
                var next = inbox.reserve();
                pump.dispatchReady();
                var dispatch = carrier.take();
                var start = new CountDownLatch(1);
                var completion =
                        worker.submit(
                                () -> {
                                    assertTrue(start.await(5, TimeUnit.SECONDS));
                                    dispatch.run();
                                    return null;
                                });
                start.countDown();
                next.publish(2);
                completion.get(5, TimeUnit.SECONDS);
                assertTrue(pump.snapshot().wakePending());
                pump.dispatchReady();
                carrier.take().run();
                assertEquals(0, pump.snapshot().inFlight());
            }
            assertEquals(600, received.get());
        } finally {
            worker.shutdownNow();
        }
    }
}
