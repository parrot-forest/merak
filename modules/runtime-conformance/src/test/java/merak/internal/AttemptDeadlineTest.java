package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.AttemptTimeoutException;
import merak.api.NodeIdentity;
import merak.graph.NodeExecutionPolicy;
import merak.graph.RetryPolicy;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class AttemptDeadlineTest {
    private static final AttemptIdentity ID =
            new AttemptIdentity(
                    NodeIdentity.root(UUID.randomUUID(), "n"), 1, UUID.randomUUID(), 0, 1);

    private static NodeExecutionPolicy policy(long execution, long queue) {
        return new NodeExecutionPolicy(
                Duration.ofNanos(execution), Duration.ofNanos(queue), RetryPolicy.none(), null);
    }

    @Test
    void queueAndExecutionUseActualWorkerTimesAndFreezeOnCompletion() {
        var clock = new AttemptDeadline(ID, policy(20, 10), 100);
        assertEquals(10, clock.remaining(100));
        assertNull(clock.start(109));
        assertEquals(20, clock.remaining(109));
        assertEquals(1, clock.remaining(128));
        assertNull(clock.finish(128));
        assertNull(clock.expire(1000));
        assertEquals(Long.MAX_VALUE, clock.remaining(1000));
        assertThrows(IllegalStateException.class, () -> clock.start(1001));
    }

    @Test
    void expiredQueueCannotStartAndExecutionDeadlineCannotBeResurrected() {
        var queued = new AttemptDeadline(ID, policy(20, 10), 100);
        var failure = queued.expire(110);
        assertEquals(AttemptTimeoutException.Phase.QUEUE, failure.phase());
        assertEquals(ID, failure.attempt());
        assertSame(failure, queued.start(111));
        assertSame(failure, queued.finish(112));
        var running = new AttemptDeadline(ID, policy(20, 10), 100);
        assertNull(running.start(105));
        assertNull(running.expire(124));
        assertEquals(AttemptTimeoutException.Phase.EXECUTION, running.finish(125).phase());
        assertEquals(0, running.remaining(126));
    }

    @Test
    void totalNodeRetryBudgetAlsoBoundsTheFirstOrQueuedAttempt() {
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofNanos(12),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var policy = new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null);
        var total = new DeadlineBudget(100, retry.maxElapsed());
        var first = new AttemptDeadline(ID, policy, 100, total);
        assertEquals(12, first.remaining(100));
        assertNull(first.start(101));
        assertEquals(AttemptTimeoutException.Phase.RETRY_BUDGET, first.expire(112).phase());
        var next = new AttemptDeadline(ID, policy, 111, total);
        assertEquals(AttemptTimeoutException.Phase.RETRY_BUDGET, next.start(112).phase());
    }

    @Test
    void zeroUnlimitedWraparoundAndNegativeNanoOriginsAreHandledByDifferences() {
        var unlimited = new AttemptDeadline(ID, policy(0, 0), -100);
        assertEquals(Long.MAX_VALUE, unlimited.remaining(-99));
        assertNull(unlimited.start(-50));
        assertNull(unlimited.finish(5000));
        var wrapped = new AttemptDeadline(ID, policy(20, 10), Long.MAX_VALUE - 4);
        assertNull(wrapped.start(Long.MIN_VALUE + 2));
        assertEquals(20, wrapped.remaining(Long.MIN_VALUE + 2));
        assertEquals(
                AttemptTimeoutException.Phase.EXECUTION,
                wrapped.expire(Long.MIN_VALUE + 22).phase());
    }

    @Test
    void continuationQueueFailureDoesNotResetOrOverrideEarlierAttemptBudgets() {
        var clock = new AttemptDeadline(ID, policy(20, 10), 100);
        assertNull(clock.start(105));
        assertEquals(
                AttemptTimeoutException.Phase.CONTINUATION_QUEUE,
                clock.continuationExpired(110).phase());
        assertEquals(AttemptTimeoutException.Phase.CONTINUATION_QUEUE, clock.finish(200).phase());
        var execution = new AttemptDeadline(ID, policy(20, 10), 100);
        execution.start(105);
        assertEquals(
                AttemptTimeoutException.Phase.EXECUTION,
                execution.continuationExpired(125).phase());
        var finished = new AttemptDeadline(ID, policy(20, 10), 100);
        finished.start(105);
        finished.finish(110);
        assertNull(finished.continuationExpired(1000));
    }

    @Test
    void nodeTotalBudgetTakesPrecedenceWhenContinuationQueueAlsoExpires() {
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofNanos(12),
                                Set.of(RetryPolicy.FailureKind.QUEUE_TIMEOUT)),
                        null);
        var clock = new AttemptDeadline(ID, policy, 100);
        clock.start(101);
        assertEquals(
                AttemptTimeoutException.Phase.RETRY_BUDGET, clock.continuationExpired(112).phase());
    }
}
