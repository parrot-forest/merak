package merak.internal;

import merak.runtime.dispatch.DispatchCounters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class TaskDispatcherLifecycleTest {
    private static ThreadPoolExecutor pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
    }

    private static Future<?> submit(
            ThreadPoolTaskDispatcher dispatcher, Runnable action, Runnable exited) {
        return dispatcher.submit(action, () -> true, ticket -> {}, ticket -> {}, exited);
    }

    @Test
    void ownedCloseSettlesQueuedTasksButRetainsRunningCreditUntilTheStackExits() throws Exception {
        var pool = pool();
        var dispatcher = new ThreadPoolTaskDispatcher(pool, new DispatchCounters(), true);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exits = new AtomicInteger();
        var neverCalled = new AtomicInteger();
        try {
            var running =
                    submit(
                            dispatcher,
                            () -> {
                                entered.countDown();
                                boolean interrupted = false;
                                try {
                                    while (release.getCount() != 0) {
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                            interrupted = true;
                                        }
                                    }
                                } finally {
                                    if (interrupted) Thread.currentThread().interrupt();
                                }
                            },
                            exits::incrementAndGet);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var queued = submit(dispatcher, neverCalled::incrementAndGet, exits::incrementAndGet);
            dispatcher.close();
            assertTrue(queued.isCancelled());
            assertEquals(0, dispatcher.statistics().queued());
            assertEquals(1, dispatcher.statistics().running());
            assertEquals(1, exits.get());
            assertTrue(running.cancel(true));
            assertEquals(1, dispatcher.statistics().running());
            release.countDown();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertEquals(0, dispatcher.statistics().running());
            assertEquals(2, exits.get());
            assertEquals(0, neverCalled.get());
        } finally {
            release.countDown();
            dispatcher.close();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void borrowedCloseSealsThisDispatcherAndLeavesTheHostPoolUsable() throws Exception {
        var pool = pool();
        var dispatcher = new ThreadPoolTaskDispatcher(pool, new DispatchCounters(), false);
        try {
            dispatcher.close();
            assertTrue(dispatcher.isShutdown());
            assertFalse(pool.isShutdown());
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class,
                    () ->
                            submit(
                                    dispatcher,
                                    () -> fail("Closed dispatcher executed business"),
                                    () -> {}));
            assertEquals(42, pool.submit(() -> 42).get(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void invalidStartGuardIsRejectedBeforeRegistrationOrAccounting() throws Exception {
        var pool = pool();
        var counters = new DispatchCounters();
        var dispatcher = new ThreadPoolTaskDispatcher(pool, counters, true);
        var registrations = new AtomicInteger();
        try {
            assertThrows(
                    NullPointerException.class,
                    () ->
                            dispatcher.submit(
                                    () -> {},
                                    null,
                                    ticket -> registrations.incrementAndGet(),
                                    ticket -> {},
                                    () -> {}));
            assertEquals(0, registrations.get());
            assertEquals(0, counters.queuedCount());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }
}
