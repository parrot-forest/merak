package merak.internal;

import merak.runtime.dispatch.DispatchCounters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ExecutionDomainPressureTest {
    private static ThreadPoolExecutor executor() {
        return new ThreadPoolExecutor(
                1,
                1,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(2),
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Test
    void anotherExecutionDomainCannotTurnOrdinaryRejectionIntoContinuationRetry() throws Exception {
        var first = new ThreadPoolTaskDispatcher(executor(), new DispatchCounters(), true);
        var second = new ThreadPoolTaskDispatcher(executor(), new DispatchCounters(), true);
        var asynchronous = new AsyncContinuations(4, "domain-pressure-test");
        var profiles =
                Map.<String, merak.runtime.spi.TaskDispatcher>of("first", first, "second", second);
        try (var root = new WorkScope(first, profiles, null, asynchronous, null)) {
            var child = root.executionProfile("second");
            var firstGeneration = root.continuationPressureGeneration();
            var secondGeneration = child.continuationPressureGeneration();
            var resumed = new CompletableFuture<Void>();
            var ticket =
                    child.continuation(
                            () -> resumed.complete(null), resumed::completeExceptionally);
            ticket.yield();
            ticket.wake();
            resumed.get(5, TimeUnit.SECONDS);
            assertTrue(child.hadContinuationPressureSince(secondGeneration));
            assertFalse(root.hadContinuationPressureSince(firstGeneration));
            assertSame(child, root.executionProfile("second"));
            assertSame(root, root.executionProfile("first"));
            ticket.close();
            root.close();
            assertTrue(child.isCancelled());
        } finally {
            asynchronous.forceClose();
            first.close();
            second.close();
            assertTrue(first.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertTrue(second.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }
}
