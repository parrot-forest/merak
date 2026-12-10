package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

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
        var counters = new DispatchCounters();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, counters, false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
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
            assertEquals(1, counters.runningCount());
            assertEquals(1, counters.queuedCount());
            scope.close();
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(0, counters.queuedCount());
            assertEquals(1, counters.runningCount());
            assertTrue(scope.submit(() -> fail("Closed scope must reject action")).isCancelled());
            assertEquals(0, counters.queuedCount());
            release.countDown();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (counters.runningCount() != 0) Thread.sleep(1);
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
        var counters = new DispatchCounters();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, counters, false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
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
            assertEquals(0, counters.runningCount());
            var queued = scope.submit(() -> {});
            assertEquals(1, counters.queuedCount());
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class,
                    () -> scope.submit(() -> fail("Rejected action")));
            assertEquals(1, counters.queuedCount());
            queued.cancel(false);
            assertEquals(0, counters.queuedCount());
            release.countDown();
            var next = scope.submit(() -> {});
            next.get(5, TimeUnit.SECONDS);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (counters.runningCount() != 0) Thread.sleep(1);
                    });
        } finally {
            release.countDown();
            scope.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void sharedDispatcherKeepsOtherRunQueuedWhenOneRunIsCancelled() throws Exception {
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(2));
        var counters = new DispatchCounters();
        var dispatcher = new ThreadPoolTaskDispatcher(executor, counters, false);
        var first = new WorkScope(dispatcher, java.util.Map.of(), null, null, null);
        var second = new WorkScope(dispatcher, java.util.Map.of(), null, null, null);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var secondEffects = new java.util.concurrent.atomic.AtomicInteger();
        try {
            var running =
                    first.submit(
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
            first.submit(() -> fail("cancelled queued action"));
            var surviving = second.submit(secondEffects::incrementAndGet);
            assertEquals(1, counters.runningCount());
            assertEquals(2, counters.queuedCount());
            first.close();
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertTrue(running.isCancelled());
            assertFalse(surviving.isCancelled());
            assertEquals(1, counters.runningCount());
            assertEquals(1, counters.queuedCount());
            release.countDown();
            surviving.get(5, TimeUnit.SECONDS);
            assertEquals(1, secondEffects.get());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (counters.runningCount() != 0) Thread.sleep(1);
                    });
            assertEquals(0, counters.queuedCount());
        } finally {
            release.countDown();
            first.close();
            second.close();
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
                    merak.RuntimeTestConfiguration.platformBuilder()
                            .workerThreads(1)
                            .queueCapacity(2)
                            .maxActiveJobs(1)
                            .build()
                            .toBuilder()
                            .workerExecutor(executor)
                            .build();
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            new RuntimeManager(
                                    conf,
                                    (backend, workers, guardian, name, controlCapacity) -> {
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
