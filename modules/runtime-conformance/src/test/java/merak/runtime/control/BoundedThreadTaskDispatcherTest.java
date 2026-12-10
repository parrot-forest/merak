package merak.runtime.control;

import merak.runtime.dispatch.BoundedThreadTaskDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** 使用Java17平台线程检验共同准入/退出机制；实际虚拟线程由可选模块另验，不据此冒充虚拟模式。 */
@Timeout(20)
class BoundedThreadTaskDispatcherTest {
    private static Future<?> submit(BoundedThreadTaskDispatcher dispatcher, Runnable action) {
        return dispatcher.submit(action, () -> true, ticket -> {}, ticket -> {}, () -> {});
    }

    private static void awaitIgnoringInterrupts(CountDownLatch release) {
        boolean interrupted = false;
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        try {
            while (release.getCount() != 0) {
                assertTrue(System.nanoTime() < until, "Test gate was not released");
                try {
                    release.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @Test
    void threadCreationIsBoundedAndRunningCancellationRetainsThePhysicalSlot() throws Exception {
        var created = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var dispatcher =
                new BoundedThreadTaskDispatcher(
                        action -> {
                            created.incrementAndGet();
                            return new Thread(action);
                        },
                        1,
                        0);
        try {
            var running =
                    submit(
                            dispatcher,
                            () -> {
                                entered.countDown();
                                awaitIgnoringInterrupts(release);
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(running.cancel(true));
            assertEquals(1, dispatcher.capacity().allocated());
            assertEquals(1, dispatcher.statistics().running());
            assertThrows(RejectedExecutionException.class, () -> submit(dispatcher, () -> {}));
            assertEquals(1, created.get());
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
        assertEquals(0, dispatcher.statistics().running());
        assertEquals(0, dispatcher.capacity().allocated());
    }

    @Test
    void queuedCancellationCannotFreeAThreadThatHasNotActuallyExitedItsWrapper() throws Exception {
        var created = new AtomicInteger();
        var firstEntered = new CountDownLatch(1);
        var firstRelease = new CountDownLatch(1);
        var secondEntered = new CountDownLatch(1);
        var secondRelease = new CountDownLatch(1);
        ThreadFactory factory =
                action -> {
                    int index = created.incrementAndGet();
                    return new Thread(
                            () -> {
                                if (index == 2) {
                                    secondEntered.countDown();
                                    awaitIgnoringInterrupts(secondRelease);
                                }
                                action.run();
                            });
                };
        var dispatcher = new BoundedThreadTaskDispatcher(factory, 1, 1);
        try {
            submit(
                    dispatcher,
                    () -> {
                        firstEntered.countDown();
                        awaitIgnoringInterrupts(firstRelease);
                    });
            assertTrue(firstEntered.await(5, TimeUnit.SECONDS));
            var queued = submit(dispatcher, () -> fail("Withdrawn task executed business"));
            assertTrue(secondEntered.await(5, TimeUnit.SECONDS));
            assertTrue(queued.cancel(true));
            assertEquals(2, dispatcher.capacity().allocated());
            assertEquals(0, dispatcher.statistics().queued());
            assertThrows(RejectedExecutionException.class, () -> submit(dispatcher, () -> {}));
            assertEquals(2, created.get());
        } finally {
            secondRelease.countDown();
            firstRelease.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
        assertEquals(0, dispatcher.capacity().allocated());
    }

    @Test
    void startFailureIsReportedInTheSubmissionCallAndRollsBackAllAccounting() throws Exception {
        var failure = new IllegalStateException("Injected thread start failure");
        var dispatcher =
                new BoundedThreadTaskDispatcher(
                        action ->
                                new Thread(action) {
                                    @Override
                                    public synchronized void start() {
                                        throw failure;
                                    }
                                },
                        1,
                        0);
        try {
            assertSame(
                    failure,
                    assertThrows(
                            IllegalStateException.class,
                            () -> submit(dispatcher, () -> fail("Start failed"))));
            assertEquals(0, dispatcher.capacity().allocated());
            assertEquals(0, dispatcher.statistics().queued());
            assertEquals(0, dispatcher.statistics().running());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void registrationCancellationDoesNotCreateAnUnnecessaryThread() throws Exception {
        var created = new AtomicInteger();
        var dispatcher =
                new BoundedThreadTaskDispatcher(
                        action -> {
                            created.incrementAndGet();
                            return new Thread(action);
                        },
                        1,
                        0);
        try {
            var cancelled =
                    dispatcher.submit(
                            () -> fail("Registration cancelled"),
                            () -> true,
                            ticket -> ticket.cancel(false),
                            ticket -> {},
                            () -> {});
            assertTrue(cancelled.isCancelled());
            assertEquals(0, created.get());
            assertEquals(0, dispatcher.capacity().allocated());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }
}
