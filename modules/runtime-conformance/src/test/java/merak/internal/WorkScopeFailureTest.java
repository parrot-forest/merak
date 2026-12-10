package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import org.junit.jupiter.api.Test;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class WorkScopeFailureTest {
    @Test
    void executorCannotRunBusinessOnSubmittingControlThread() {
        var counters = new DispatchCounters();
        var effects = new java.util.concurrent.atomic.AtomicInteger();
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1)) {
                    @Override
                    public void execute(Runnable action) {
                        action.run();
                    }
                };
        try (var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, counters, false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            var failure =
                    assertThrows(
                            java.util.concurrent.RejectedExecutionException.class,
                            () -> scope.submit(effects::incrementAndGet));
            assertTrue(failure.getMessage().contains("caller-thread execution"));
            assertEquals(0, effects.get());
            assertEquals(0, counters.runningCount());
            assertEquals(0, counters.queuedCount());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void anExecutorErrorAfterEnqueueDoesNotLeaveRegisteredOrQueuedWork() {
        var failure = new AssertionError("injected executor failure after enqueue");
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1)) {
                    @Override
                    public void execute(Runnable action) {
                        getQueue().add(action);
                        throw failure;
                    }
                };
        try (var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            assertSame(
                    failure,
                    assertThrows(
                            AssertionError.class,
                            () -> scope.submit(() -> fail("Rejected work must not execute"))));
            assertEquals(0, executor.getQueue().size());
            scope.close();
            assertTrue(scope.isCancelled());
        } finally {
            executor.shutdownNow();
        }
    }
}
