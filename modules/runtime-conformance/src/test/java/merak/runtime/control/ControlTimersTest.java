package merak.runtime.control;

import merak.runtime.spi.ScheduledSignal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ControlTimersTest {
    private static final class Carrier implements ControlTimers.Carrier, ControlPump.Carrier {
        private final List<Timer> scheduled = new ArrayList<>();
        private final ArrayDeque<ControlPump.Dispatch> ready = new ArrayDeque<>();
        private boolean immediate;
        private boolean failRegistration;
        private boolean failCancellation;
        private int wakes;

        private final class Timer implements ScheduledSignal {
            private final Runnable elapsed;
            private int cancellations;

            private Timer(Runnable elapsed) {
                this.elapsed = elapsed;
            }

            @Override
            public boolean cancel() {
                cancellations++;
                if (failCancellation) {
                    throw new IllegalStateException("controlled cancellation failure");
                }
                return true;
            }

            void fireEvenWhenCancelled() {
                elapsed.run();
            }
        }

        @Override
        public ScheduledSignal schedule(Duration delay, Runnable elapsed) {
            var timer = new Timer(elapsed);
            scheduled.add(timer);
            if (immediate) {
                elapsed.run();
            }
            if (failRegistration) {
                throw new RejectedExecutionException("controlled registration rejection");
            }
            return timer;
        }

        @Override
        public void dispatch(ControlPump.Dispatch dispatch) {
            ready.addLast(dispatch);
        }

        private void drain(ControlPump pump) throws Exception {
            pump.dispatchReady();
            while (!ready.isEmpty()) {
                ready.removeFirst().run();
                pump.dispatchReady();
            }
        }
    }

    private record Fixture(
            Carrier carrier,
            ControlPump pump,
            ControlAddress<String> address,
            ControlTimers<String> timers,
            List<String> received) {}

    private static Fixture fixture(int capacity) {
        var carrier = new Carrier();
        var pump = new ControlPump(1, 2, 1, () -> carrier.wakes++, carrier);
        var received = new ArrayList<String>();
        var address = new ControlAddress<String>(new Object(), pump, capacity, received::add);
        var timers = new ControlTimers<>(address, carrier, () -> {});
        return new Fixture(carrier, pump, address, timers, received);
    }

    @Test
    void registrationOwnsCapacityAndTriggerDoesNotCompeteWithAnAlreadyFullMailbox()
            throws Exception {
        var fixture = fixture(2);
        fixture.timers().start("deadline", "timeout", Duration.ofSeconds(1));
        var completion = fixture.address().reserve();
        assertEquals(2, fixture.address().snapshot().occupied());
        assertThrows(RejectedExecutionException.class, fixture.address()::reserve);
        completion.publish("completion");
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("completion", "timeout"), fixture.received());
        assertEquals(0, fixture.address().snapshot().occupied());
        assertEquals(0, fixture.timers().snapshot().registered());
    }

    @Test
    void synchronousZeroDelayCannotRunBusinessBeforeRegistrationAndPublishesOnce()
            throws Exception {
        var fixture = fixture(1);
        fixture.carrier().immediate = true;
        fixture.timers().start("step", "ready", Duration.ZERO);
        assertTrue(fixture.received().isEmpty());
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        assertEquals(1, fixture.address().snapshot().queued());
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("ready"), fixture.received());
        assertEquals(0, fixture.timers().snapshot().registered());
    }

    @Test
    void replacementRetractsAnAlreadyQueuedOldSignalAndIgnoresLateOldCallbacks() throws Exception {
        var fixture = fixture(2);
        fixture.carrier().immediate = true;
        fixture.timers().start("step", "old", Duration.ZERO);
        var previous = fixture.carrier().scheduled.get(0);
        fixture.timers().start("step", "new", Duration.ZERO);
        previous.fireEvenWhenCancelled();
        assertEquals(1, previous.cancellations);
        assertEquals(1, fixture.address().snapshot().queued());
        assertEquals(1, fixture.timers().snapshot().registered());
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("new"), fixture.received());
        previous.fireEvenWhenCancelled();
        assertEquals(0, fixture.address().snapshot().occupied());
    }

    @Test
    void failedReplacementAdmissionPreservesTheExistingTimerAndDoesNotRegisterANewOne()
            throws Exception {
        var fixture = fixture(1);
        fixture.timers().start("step", "old", Duration.ZERO);
        assertThrows(
                RejectedExecutionException.class,
                () -> fixture.timers().start("step", "new", Duration.ZERO));
        assertEquals(1, fixture.carrier().scheduled.size());
        assertEquals(0, fixture.carrier().scheduled.get(0).cancellations);
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("old"), fixture.received());
    }

    @Test
    void registrationFailureAfterSynchronousTriggerRollsBackOnlyTheNewReservation()
            throws Exception {
        var fixture = fixture(2);
        fixture.timers().start("step", "old", Duration.ZERO);
        fixture.carrier().immediate = true;
        fixture.carrier().failRegistration = true;
        assertThrows(
                RejectedExecutionException.class,
                () -> fixture.timers().start("step", "new", Duration.ZERO));
        assertEquals(1, fixture.address().snapshot().occupied());
        assertEquals(1, fixture.timers().snapshot().registered());
        assertEquals(0, fixture.carrier().scheduled.get(0).cancellations);
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        fixture.carrier().scheduled.get(1).fireEvenWhenCancelled();
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("old"), fixture.received());
    }

    @Test
    void cancelRemovesQueuedSignalAndCannotReleaseTheReplacementGeneration() throws Exception {
        var fixture = fixture(2);
        fixture.carrier().immediate = true;
        fixture.timers().start("step", "cancelled", Duration.ZERO);
        var previous = fixture.carrier().scheduled.get(0);
        fixture.timers().cancel("step");
        fixture.timers().cancel("step");
        assertEquals(0, fixture.address().snapshot().occupied());
        fixture.timers().start("step", "new", Duration.ZERO);
        previous.fireEvenWhenCancelled();
        assertEquals(1, fixture.address().snapshot().occupied());
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("new"), fixture.received());
    }

    @Test
    void closeDrainsAllTimerReservationsAndLateCallbacksCannotPublishAfterClose() throws Exception {
        var fixture = fixture(2);
        fixture.timers().start("one", "one", Duration.ZERO);
        fixture.timers().start("two", "two", Duration.ZERO);
        fixture.carrier().scheduled.get(0).fireEvenWhenCancelled();
        fixture.timers().close();
        fixture.timers().close();
        fixture.address().seal();
        for (var timer : fixture.carrier().scheduled) {
            timer.fireEvenWhenCancelled();
            assertEquals(1, timer.cancellations);
        }
        fixture.carrier().drain(fixture.pump());
        assertTrue(fixture.received().isEmpty());
        assertTrue(fixture.address().snapshot().drained());
        assertTrue(fixture.timers().snapshot().closed());
        assertThrows(
                IllegalStateException.class,
                () -> fixture.timers().start("late", "late", Duration.ZERO));
    }

    @Test
    void oneCarrierCancellationFailureCannotLeakOtherTimerNotifications() {
        var fixture = fixture(2);
        fixture.timers().start("one", "one", Duration.ZERO);
        fixture.timers().start("two", "two", Duration.ZERO);
        fixture.carrier().failCancellation = true;
        var failure = assertThrows(IllegalStateException.class, fixture.timers()::close);
        assertEquals(1, failure.getSuppressed().length);
        assertEquals(0, fixture.address().snapshot().occupied());
        assertEquals(0, fixture.timers().snapshot().registered());
        fixture.carrier().scheduled.forEach(Carrier.Timer::fireEvenWhenCancelled);
        assertEquals(0, fixture.address().snapshot().occupied());
    }

    @Test
    void rejectedCancellationOfOldCarrierDoesNotLeaveTheAcceptedReplacementUnarmed()
            throws Exception {
        var fixture = fixture(2);
        fixture.carrier().immediate = true;
        fixture.timers().start("step", "old", Duration.ZERO);
        fixture.carrier().failCancellation = true;
        assertThrows(
                IllegalStateException.class,
                () -> fixture.timers().start("step", "new", Duration.ZERO));
        fixture.carrier().drain(fixture.pump());
        assertEquals(List.of("new"), fixture.received());
        assertEquals(0, fixture.address().snapshot().occupied());
    }

    @Test
    void ownerViolationAndInvalidDelayCannotConsumeAnyCapacity() {
        var fixture = fixture(1);
        var assertions = new AtomicInteger();
        var rejected =
                new ControlTimers<>(
                        fixture.address(),
                        fixture.carrier(),
                        () -> {
                            assertions.incrementAndGet();
                            throw new IllegalStateException("outside owner");
                        });
        assertThrows(
                IllegalStateException.class, () -> rejected.start("key", "message", Duration.ZERO));
        assertThrows(IllegalStateException.class, () -> rejected.cancel("key"));
        assertThrows(IllegalStateException.class, rejected::cancelAll);
        assertThrows(IllegalStateException.class, rejected::close);
        assertEquals(4, assertions.get());
        assertThrows(
                IllegalArgumentException.class,
                () -> fixture.timers().start("key", "message", Duration.ofNanos(-1)));
        assertEquals(0, fixture.address().snapshot().occupied());
        assertTrue(fixture.carrier().scheduled.isEmpty());
    }
}
