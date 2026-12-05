package merak.internal;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class DeadlineBudgetTest {
    @Test
    void allPhasesShareOneBudgetAndCrossDayWaitNeverRestartsIt() {
        var clock = new AtomicLong(-100);
        var timeout = Duration.ofDays(3);
        var budget = new DeadlineBudget(clock.get(), timeout, clock::get);
        assertEquals(timeout.toNanos(), budget.remainingNanos());
        clock.addAndGet(Duration.ofDays(1).toNanos());
        assertEquals(Duration.ofDays(2).toNanos(), budget.remainingNanos());
        clock.addAndGet(Duration.ofDays(2).toNanos() - 1);
        assertEquals(1, budget.remainingNanos());
        assertFalse(budget.expired());
        clock.incrementAndGet();
        assertTrue(budget.expired());
        assertEquals(0, budget.remainingNanos());
        clock.incrementAndGet();
        assertTrue(budget.expired());
    }

    @Test
    void nanoTimeWrapAndLargestDurationDoNotOverflow() {
        var clock = new AtomicLong(Long.MAX_VALUE - 5);
        var budget = new DeadlineBudget(clock.get(), Duration.ofNanos(10), clock::get);
        clock.addAndGet(6);
        assertEquals(4, budget.remainingNanos());
        clock.addAndGet(4);
        assertTrue(budget.expired());
        clock.set(-100);
        var largest = new DeadlineBudget(-100, Duration.ofNanos(Long.MAX_VALUE), clock::get);
        clock.incrementAndGet();
        assertEquals(Long.MAX_VALUE - 1, largest.remainingNanos());
    }

    @Test
    void unlimitedBudgetIsExplicitAndBackwardClockFailsClosed() {
        var clock = new AtomicLong(10);
        var unlimited = new DeadlineBudget(10, Duration.ZERO, clock::get);
        assertFalse(unlimited.limited());
        clock.set(Long.MAX_VALUE);
        assertEquals(Long.MAX_VALUE, unlimited.remainingNanos());
        assertFalse(unlimited.expired());
        var limited = new DeadlineBudget(10, Duration.ofNanos(100), clock::get);
        clock.set(9);
        assertTrue(limited.expired());
        assertThrows(NullPointerException.class, () -> new DeadlineBudget(0, Duration.ZERO, null));
        assertThrows(
                IllegalArgumentException.class, () -> new DeadlineBudget(0, Duration.ofNanos(-1)));
    }
}
