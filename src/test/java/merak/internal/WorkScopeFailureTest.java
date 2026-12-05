package merak.internal;

import org.junit.jupiter.api.Test;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class WorkScopeFailureTest {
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
        try (var scope = new WorkScope(executor)) {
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
