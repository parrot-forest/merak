package merak.internal;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import static org.junit.jupiter.api.Assertions.*;

class ContinuationDeadlineTest {
    @Test
    void timelyWorkerStartFreezesQueueBudgetBeforeLateOwnerObservations() {
        var clock = new ContinuationDeadline(100, Duration.ofNanos(10));
        assertTrue(clock.queued());
        assertTrue(clock.limited());
        assertEquals(1, clock.remaining(109));
        clock.start(109);
        assertFalse(clock.queued());
        assertFalse(clock.expire(1000));
        assertEquals(Long.MAX_VALUE, clock.remaining(1000));
        clock.cancel();
        assertFalse(clock.expired());
    }

    @Test
    void expiryWinsAtTheExactBoundaryAndCannotBeUndoneByStartOrCancellation() {
        var clock = new ContinuationDeadline(100, Duration.ofNanos(10));
        assertTrue(clock.expire(110));
        clock.start(111);
        clock.cancel();
        assertTrue(clock.expired());
        assertEquals(0, clock.remaining(112));
        var startedLate = new ContinuationDeadline(100, Duration.ofNanos(10));
        startedLate.start(110);
        assertTrue(startedLate.expired());
    }

    @Test
    void
            cancellationAndSeparateContinuationIdentitiesPreventStaleTimersFromAffectingAnotherQueue() {
        var old = new ContinuationDeadline(100, Duration.ofNanos(10));
        old.cancel();
        assertFalse(old.expire(500));
        old.start(501);
        assertFalse(old.expired());
        var next = new ContinuationDeadline(500, Duration.ofNanos(10));
        assertNotEquals(old.id(), next.id());
        assertEquals(9, next.remaining(501));
        assertFalse(next.expire(509));
        assertTrue(next.expire(510));
    }

    @Test
    void unlimitedNegativeOriginsAndNanoTimeWrapAreHandledWithoutSaturation() {
        var unlimited = new ContinuationDeadline(-100, Duration.ZERO);
        assertFalse(unlimited.limited());
        assertFalse(unlimited.expire(1_000_000));
        unlimited.start(1_000_000);
        assertEquals(Long.MAX_VALUE, unlimited.remaining(2_000_000));
        var negative = new ContinuationDeadline(-100, Duration.ofNanos(10));
        assertEquals(1, negative.remaining(-91));
        assertTrue(negative.expire(-90));
        var wrapped = new ContinuationDeadline(Long.MAX_VALUE - 4, Duration.ofNanos(10));
        assertEquals(3, wrapped.remaining(Long.MIN_VALUE + 2));
        assertTrue(wrapped.expire(Long.MIN_VALUE + 5));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContinuationDeadline(0, Duration.ofNanos(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ContinuationDeadline(0, Duration.ofSeconds(Long.MAX_VALUE)));
    }

    @Test
    void workerStartAndOwnerExpiryHaveOneStableWinnerUnderContention() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 100; i++) {
                var clock = new ContinuationDeadline(100, Duration.ofNanos(10));
                var barrier = new CyclicBarrier(2);
                var worker =
                        executor.submit(
                                () -> {
                                    barrier.await();
                                    clock.start(109);
                                    return null;
                                });
                var owner =
                        executor.submit(
                                () -> {
                                    barrier.await();
                                    return clock.expire(110);
                                });
                worker.get();
                boolean expired = owner.get();
                assertEquals(expired, clock.expired());
                assertFalse(clock.queued());
                assertEquals(expired ? 0 : Long.MAX_VALUE, clock.remaining(1000));
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
