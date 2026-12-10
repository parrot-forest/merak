package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class WorkScopeTest {
    private ThreadPoolExecutor workers() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(10));
    }

    private void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(3, TimeUnit.SECONDS));
    }

    @Test
    void cancelledScopeNeverEnqueuesLateWork() {
        var workers = workers();
        try (WorkScope scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            scope.close();
            scope.close();
            AtomicBoolean ran = new AtomicBoolean();
            assertTrue(scope.submit(() -> ran.set(true)).isCancelled());
            assertTrue(scope.isCancelled());
            assertFalse(ran.get());
            assertEquals(0, workers.getQueue().size());
            assertEquals(0, workers.getPoolSize());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void cancellationInterruptsRegisteredWorkAndRemovesQueuedTasks() throws Exception {
        var workers = workers();
        CountDownLatch started = new CountDownLatch(1), interrupted = new CountDownLatch(1);
        AtomicBoolean queuedRan = new AtomicBoolean();
        try (WorkScope scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            Future<?> running =
                    scope.submit(
                            () -> {
                                started.countDown();
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException expected) {
                                    interrupted.countDown();
                                }
                            });
            await(started);
            Future<?> queued = scope.submit(() -> queuedRan.set(true));
            scope.close();
            await(interrupted);
            assertTrue(running.isCancelled());
            assertTrue(queued.isCancelled());
            assertFalse(queuedRan.get());
            assertEquals(0, workers.getQueue().size());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void cancellationCannotOvertakeRegistrationAndMissItsFuture() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        CountDownLatch closeEntered = new CountDownLatch(1), closed = new CountDownLatch(1);
        ThreadPoolExecutor workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(10)) {
                    @Override
                    public void execute(Runnable task) {
                        entered.countDown();
                        try {
                            assertTrue(release.await(3, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            throw new AssertionError(failure);
                        }
                        super.execute(task);
                    }
                };
        WorkScope scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null);
        AtomicReference<Future<?>> submitted = new AtomicReference<>();
        Thread submitter =
                new Thread(
                        () ->
                                submitted.set(
                                        scope.submit(
                                                () -> {
                                                    try {
                                                        new CountDownLatch(1).await();
                                                    } catch (InterruptedException expected) {
                                                    }
                                                })));
        Thread closer =
                new Thread(
                        () -> {
                            closeEntered.countDown();
                            scope.close();
                            closed.countDown();
                        });
        try {
            submitter.start();
            await(entered);
            closer.start();
            await(closeEntered);
            assertEquals(1, closed.getCount());
            release.countDown();
            submitter.join(3000);
            closer.join(3000);
            assertFalse(submitter.isAlive());
            assertFalse(closer.isAlive());
            assertNotNull(submitted.get());
            assertTrue(submitted.get().isCancelled());
            assertTrue(scope.submit(() -> fail("不应执行迟到任务")).isCancelled());
        } finally {
            release.countDown();
            scope.close();
            workers.shutdownNow();
            submitter.join(3000);
            closer.join(3000);
        }
    }

    @Test
    void rejectedSubmissionDoesNotLeaveRegisteredWork() {
        var workers = workers();
        workers.shutdownNow();
        try (WorkScope scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            assertThrows(RejectedExecutionException.class, () -> scope.submit(() -> {}));
        }
    }

    @Test
    void individualFutureCancellationAlsoRemovesQueuedWork() throws Exception {
        var workers = workers();
        CountDownLatch started = new CountDownLatch(1);
        try (WorkScope scope =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            scope.submit(
                    () -> {
                        started.countDown();
                        try {
                            new CountDownLatch(1).await();
                        } catch (InterruptedException expected) {
                        }
                    });
            await(started);
            Future<?> queued = scope.submit(() -> fail("不应运行已取消的排队工作"));
            assertTrue(queued.cancel(true));
            assertEquals(0, workers.getQueue().size());
        } finally {
            workers.shutdownNow();
        }
    }
}
