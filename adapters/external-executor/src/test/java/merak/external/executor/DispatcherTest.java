package merak.external.executor;

import merak.external.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

public class DispatcherTest {
    protected BlockingDispatcher create(int concurrency, int capacity) {
        return BoundedBlockingDispatcher.platform(concurrency, capacity);
    }

    @Test
    protected void terminationWaitsForOwnedThreadCallbacksAndExecutorExit() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var dispatcher = BoundedBlockingDispatcher.owned(executor, 1, 0);
        var releaseOperation = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var callbackEntered = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var call =
                dispatcher.submit(
                        () -> {
                            entered.countDown();
                            releaseOperation.await();
                            return 42;
                        },
                        LONG);
        await(entered);
        call.completion()
                .thenRun(
                        () -> {
                            callbackEntered.countDown();
                            try {
                                releaseCallback.await();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
        try {
            releaseOperation.countDown();
            await(callbackEntered);
            dispatcher.close();
            assertFalse(executor.isTerminated());
            assertFalse(dispatcher.termination().toCompletableFuture().isDone());
        } finally {
            releaseCallback.countDown();
            dispatcher.close();
        }
        dispatcher.termination().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(executor.isTerminated());
    }

    static final CallOptions LONG = CallOptions.within(Duration.ofSeconds(5));

    static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(3, TimeUnit.SECONDS));
    }

    @Test
    protected void cancellationKeepsCapacityUntilAnIgnoringMethodActuallyExits() throws Exception {
        try (var dispatcher = create(1, 1)) {
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var calls = new AtomicInteger();
            var first =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                return 1;
                            },
                            LONG);
            try {
                await(entered);
                var queued =
                        dispatcher.submit(
                                () -> {
                                    calls.incrementAndGet();
                                    return 2;
                                },
                                LONG);
                assertThrows(
                        RejectedExecutionException.class, () -> dispatcher.submit(() -> 3, LONG));
                assertTrue(first.cancel());
                assertFalse(first.settled().toCompletableFuture().isDone());
                assertEquals(1, dispatcher.snapshot().active());
                assertEquals(0, calls.get());
                assertTrue(queued.cancel());
                queued.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals(0, calls.get());
                assertEquals(0, dispatcher.snapshot().queued());
            } finally {
                release.countDown();
            }
            first.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(
                    4,
                    dispatcher
                            .submit(() -> 4, LONG)
                            .result()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    protected void timeoutAndCloseDoNotClaimPhysicalExit() throws Exception {
        var dispatcher = create(1, 0);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var call =
                dispatcher.submit(
                        () -> {
                            entered.countDown();
                            while (release.getCount() != 0)
                                try {
                                    release.await();
                                } catch (InterruptedException ignored) {
                                }
                            return 1;
                        },
                        CallOptions.within(Duration.ofMillis(100)));
        try {
            await(entered);
            var error =
                    assertThrows(
                            ExecutionException.class,
                            () -> call.result().toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertInstanceOf(TimeoutException.class, error.getCause());
            dispatcher.close();
            assertFalse(dispatcher.termination().toCompletableFuture().isDone());
            assertThrows(RejectedExecutionException.class, () -> dispatcher.submit(() -> 2, LONG));
        } finally {
            release.countDown();
            dispatcher.close();
        }
        call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
        dispatcher.termination().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertEquals(0, dispatcher.snapshot().active());
    }

    @Test
    protected void exceptionalAndSuccessfulCallsSettleAndCannotBeExternallyCompleted()
            throws Exception {
        try (var dispatcher = create(1, 2)) {
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var call =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                await(release);
                                return 42;
                            },
                            LONG);
            await(entered);
            call.result().toCompletableFuture().complete(999);
            release.countDown();
            assertEquals(42, call.result().toCompletableFuture().get(3, TimeUnit.SECONDS));
            call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            var bad =
                    dispatcher.submit(
                            () -> {
                                throw new IllegalStateException("test");
                            },
                            LONG);
            assertInstanceOf(
                    IllegalStateException.class,
                    assertThrows(
                                    ExecutionException.class,
                                    () -> bad.result().toCompletableFuture().get())
                            .getCause());
            bad.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    protected void concurrentAdmissionsNeverExceedActiveAndQueueLimit() throws Exception {
        try (var dispatcher = create(2, 3);
                var callers = new AutoPool()) {
            var gate = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var accepted = new AtomicInteger();
            var tasks = new java.util.ArrayList<Future<?>>();
            for (int i = 0; i < 40; i++)
                tasks.add(
                        callers.pool.submit(
                                () -> {
                                    try {
                                        gate.await();
                                        dispatcher.submit(
                                                () -> {
                                                    release.await();
                                                    return 1;
                                                },
                                                LONG);
                                        accepted.incrementAndGet();
                                    } catch (RejectedExecutionException expected) {
                                    } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                    }
                                }));
            try {
                gate.countDown();
                for (var f : tasks) f.get(3, TimeUnit.SECONDS);
                assertEquals(5, accepted.get());
                assertEquals(2, dispatcher.snapshot().active());
                assertEquals(3, dispatcher.snapshot().queued());
            } finally {
                release.countDown();
            }
        }
    }

    static class AutoPool implements AutoCloseable {
        final ExecutorService pool = Executors.newFixedThreadPool(8);

        public void close() {
            pool.shutdownNow();
        }
    }

    @Test
    protected void queuedTimeoutNeverEntersBusinessCode() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var count = new AtomicInteger();
        try (var dispatcher = create(1, 1)) {
            var first =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                release.await();
                                return 1;
                            },
                            LONG);
            try {
                await(entered);
                var queued =
                        dispatcher.submit(
                                () -> count.incrementAndGet(),
                                CallOptions.within(Duration.ofMillis(30)));
                assertInstanceOf(
                        TimeoutException.class,
                        assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                queued.result()
                                                        .toCompletableFuture()
                                                        .get(3, TimeUnit.SECONDS))
                                .getCause());
                queued.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals(0, count.get());
                assertEquals(1, dispatcher.snapshot().active());
                assertEquals(0, dispatcher.snapshot().queued());
            } finally {
                release.countDown();
            }
            first.completion().toCompletableFuture().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    protected void cancellationAtDispatchBoundaryNeverRunsMoreThanOnceAndAlwaysSettles()
            throws Exception {
        try (var dispatcher = create(2, 128);
                var pool = new AutoPool()) {
            var calls = new java.util.ArrayList<ExternalCall<Integer>>();
            var count = new AtomicInteger();
            for (int i = 0; i < 100; i++) {
                var call = dispatcher.submit(() -> count.incrementAndGet(), LONG);
                calls.add(call);
                pool.pool.submit(call::cancel);
            }
            for (var call : calls) call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertTrue(count.get() <= 100);
            assertEquals(0, dispatcher.snapshot().active());
            assertEquals(0, dispatcher.snapshot().queued());
        }
    }

    @Test
    protected void lateSuccessIsAvailableForAccountingAfterResultTimeout() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var dispatcher = create(1, 0)) {
            var call =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                return 42;
                            },
                            CallOptions.within(Duration.ofMillis(100)));
            try {
                await(entered);
                assertThrows(
                        ExecutionException.class,
                        () -> call.result().toCompletableFuture().get(3, TimeUnit.SECONDS));
                assertFalse(call.completion().toCompletableFuture().isDone());
            } finally {
                release.countDown();
            }
            assertEquals(42, call.completion().toCompletableFuture().get(3, TimeUnit.SECONDS));
            call.settled().toCompletableFuture().get(3, TimeUnit.SECONDS);
        }
    }
}
