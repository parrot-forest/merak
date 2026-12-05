package merak.internal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkCountersTest {
    @Test
    void cancellationDoesNotHidePhysicallyRunningWorkThatIgnoresInterrupts() throws Exception {
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(2));
        var counters = new WorkCounters();
        var scope = new WorkScope(executor, counters);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        try {
            scope.submit(
                    () -> {
                        entered.countDown();
                        while (release.getCount() != 0) {
                            try {
                                release.await();
                            } catch (InterruptedException ignored) {
                                interrupted.countDown();
                            }
                        }
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            scope.submit(() -> fail("Queued action must be cancelled"));
            assertEquals(1, counters.running.get());
            assertEquals(1, counters.queued.get());
            scope.close();
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(0, counters.queued.get());
            assertEquals(1, counters.running.get());
            assertTrue(scope.submit(() -> fail("Closed scope must reject action")).isCancelled());
            assertEquals(0, counters.queued.get());
            release.countDown();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (counters.running.get() != 0) Thread.sleep(1);
                    });
        } finally {
            release.countDown();
            scope.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void queuedRejectionRollsBackCountersAndHostTasksAreNotCounted() throws Exception {
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1));
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var counters = new WorkCounters();
        var scope = new WorkScope(executor, counters);
        try {
            executor.submit(
                    () -> {
                        entered.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                        }
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(0, counters.running.get());
            var queued = scope.submit(() -> {});
            assertEquals(1, counters.queued.get());
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class,
                    () -> scope.submit(() -> fail("Rejected action")));
            assertEquals(1, counters.queued.get());
            queued.cancel(false);
            assertEquals(0, counters.queued.get());
            release.countDown();
            var next = scope.submit(() -> {});
            next.get(5, TimeUnit.SECONDS);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (counters.running.get() != 0) Thread.sleep(1);
                    });
        } finally {
            release.countDown();
            scope.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void startupFailureCannotCloseBorrowedPool() throws Exception {
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(2));
        try {
            var conf =
                    new merak.MerakConfigurator(1, 2, 1)
                            .toBuilder().workerExecutor(executor).build();
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            new ActorRuntime(
                                    conf,
                                    (workers, guardian, name, configuration) -> {
                                        workers.prestartAllCoreThreads();
                                        throw new IllegalStateException("injected startup failure");
                                    }));
            assertFalse(executor.isShutdown());
            assertEquals(42, executor.submit(() -> 42).get(5, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
