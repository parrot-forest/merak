package merak.support;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import static org.junit.jupiter.api.Assertions.*;

class ControlledExecutionTest {
    @Test
    void workAndTimeAdvanceOnlyWhenRequested() {
        var execution = new ControlledExecution();
        var effects = new ArrayList<Integer>();
        execution.execute(
                () -> {
                    effects.add(1);
                    execution.execute(() -> effects.add(2));
                });
        assertTrue(effects.isEmpty());
        assertEquals(1, execution.queued());
        assertTrue(execution.step());
        assertEquals(List.of(1), effects);
        execution.drain();
        assertEquals(List.of(1, 2), effects);
        assertFalse(execution.step());
        assertEquals(Instant.EPOCH, execution.clock().instant());
        var zoned = execution.clock().withZone(java.time.ZoneId.of("Asia/Shanghai"));
        execution.advance(Duration.ofMillis(17));
        assertEquals(17_000_000, execution.nanoTime());
        assertEquals(Instant.EPOCH.plusMillis(17), execution.clock().instant());
        assertEquals(execution.clock().instant(), zoned.instant());
        assertThrows(IllegalArgumentException.class, () -> execution.advance(Duration.ofNanos(-1)));
    }

    @Test
    void rejectionIsInjectedAtTheSelectedSubmission() {
        var execution = new ControlledExecution();
        var failure = new RejectedExecutionException("injected");
        execution.rejectNext(failure);
        assertSame(
                failure,
                assertThrows(
                        RejectedExecutionException.class, () -> execution.execute(() -> fail())));
        execution.execute(() -> {});
        assertEquals(1, execution.queued());
        execution.drain();
    }
}
