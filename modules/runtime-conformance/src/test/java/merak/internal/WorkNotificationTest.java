package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.support.MailboxCellRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class WorkNotificationTest {
    private ThreadPoolExecutor executor() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(2));
    }

    private void shutdown(ThreadPoolExecutor executor) throws InterruptedException {
        executor.shutdown();
        if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void missingNotificationCapacityRejectsBeforeAnyWorkerOrBusinessEffect() throws Exception {
        var executor = executor();
        var counters = new DispatchCounters();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, counters, false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        var address = new MailboxCellRef<Integer>(1);
        var occupied = address.reserve();
        AtomicInteger effects = new AtomicInteger();
        try {
            assertThrows(
                    RejectedExecutionException.class,
                    () -> scope.submitNotification(address, effects::incrementAndGet));
            assertEquals(0, effects.get());
            assertEquals(0, counters.queuedCount());
            assertEquals(0, counters.runningCount());
        } finally {
            occupied.close();
            scope.close();
            shutdown(executor);
        }
    }

    @Test
    void cancellationViewCannotReturnCreditBeforeTheActualWorkerExit() throws Exception {
        var executor = executor();
        var counters = new DispatchCounters();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, counters, false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        var address = new MailboxCellRef<Integer>(1);
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            var task =
                    scope.submitNotification(
                            address,
                            () -> {
                                entered.countDown();
                                while (release.getCount() != 0) {
                                    try {
                                        if (!release.await(5, TimeUnit.SECONDS)) {
                                            throw new AssertionError(
                                                    "Worker release deadline exceeded");
                                        }
                                    } catch (InterruptedException cancellation) {
                                        interrupted.countDown();
                                    }
                                }
                                return 7;
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(task.cancel(true));
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertTrue(task.isCancelled());
            assertEquals(1, counters.runningCount());
            assertEquals(1, address.mailbox().snapshot().reserved());
            address.mailbox().seal();
            release.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            assertEquals(0, counters.runningCount());
            assertEquals(1, address.mailbox().snapshot().queued());
            try (var completion = address.mailbox().poll()) {
                assertEquals(7, completion.message());
            }
            assertTrue(address.mailbox().snapshot().drained());
        } finally {
            release.countDown();
            scope.close();
            shutdown(executor);
        }
    }

    @Test
    void queuedCancellationImmediatelyReturnsUnusedCreditWithoutRunningTheOperation()
            throws Exception {
        var executor = executor();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var address = new MailboxCellRef<Integer>(1);
        AtomicInteger effects = new AtomicInteger();
        try {
            executor.execute(
                    () -> {
                        entered.countDown();
                        try {
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            throw new AssertionError(failure);
                        }
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var task = scope.submitNotification(address, effects::incrementAndGet);
            assertEquals(1, address.mailbox().snapshot().reserved());
            assertTrue(task.cancel(false));
            task.cancel(false);
            assertEquals(0, address.mailbox().snapshot().occupied());
            assertEquals(0, effects.get());
            assertTrue(executor.getQueue().isEmpty());
        } finally {
            release.countDown();
            scope.close();
            shutdown(executor);
        }
    }

    @Test
    void closedScopeAndWorkerRejectionReturnUnpublishedNotifications() throws Exception {
        var executor = executor();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        var address = new MailboxCellRef<Integer>(1);
        try {
            executor.shutdown();
            assertThrows(
                    RejectedExecutionException.class,
                    () -> scope.submitNotification(address, () -> 1));
            assertEquals(0, address.mailbox().snapshot().occupied());
            scope.close();
            assertTrue(scope.submitNotification(address, () -> 2).isCancelled());
            assertEquals(0, address.mailbox().snapshot().occupied());
        } finally {
            scope.close();
            shutdown(executor);
        }
    }

    @Test
    void exceptionalOperationReturnsItsUnusedNotificationOnlyAfterItExits() throws Exception {
        var executor = executor();
        var scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(executor, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        var address = new MailboxCellRef<Integer>(1);
        try {
            var task =
                    scope.submitNotification(
                            address,
                            () -> {
                                throw new IllegalStateException("injected operation failure");
                            });
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> task.get(5, TimeUnit.SECONDS));
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            assertEquals(0, address.mailbox().snapshot().occupied());
        } finally {
            scope.close();
            shutdown(executor);
        }
    }
}
