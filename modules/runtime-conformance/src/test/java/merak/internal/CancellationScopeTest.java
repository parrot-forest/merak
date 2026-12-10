package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CancellationScopeTest {
    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "node"), 1, UUID.randomUUID(), 0, 1);
    }

    private static void idle(CancellationDispatcher dispatcher) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (dispatcher.snapshot().liveRegistrations() != 0) Thread.sleep(1);
                });
    }

    @Test
    void normalCompletionAndExplicitUnregisterDismissActionsAndReleaseTheirCapacity()
            throws Exception {
        var dispatcher = new CancellationDispatcher(1, 2, "test-cancel");
        var calls = new AtomicInteger();
        var detached = new AtomicInteger();
        try {
            var scope =
                    new CancellationScope(
                            dispatcher,
                            attempt(),
                            () -> false,
                            ignored -> detached.incrementAndGet());
            var registration = scope.register(calls::incrementAndGet);
            scope.register(calls::incrementAndGet);
            assertEquals(2, dispatcher.snapshot().liveRegistrations());
            registration.close();
            registration.close();
            assertEquals(1, dispatcher.snapshot().liveRegistrations());
            scope.finish();
            scope.cancel();
            assertEquals(0, calls.get());
            assertEquals(0, dispatcher.snapshot().liveRegistrations());
            assertEquals(1, detached.get());
            assertThrows(IllegalStateException.class, () -> scope.register(calls::incrementAndGet));
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void cancelAndDismissRaceNeverExecutesAnActionTwiceOrLeaksAReservation() throws Exception {
        var dispatcher = new CancellationDispatcher(2, 8, "test-cancel-race");
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int index = 0; index < 300; index++) {
                var calls = new AtomicInteger();
                var scope =
                        new CancellationScope(dispatcher, attempt(), () -> false, ignored -> {});
                var registration = scope.register(calls::incrementAndGet);
                var start = new CountDownLatch(1);
                var cancel =
                        racers.submit(
                                () -> {
                                    await(start);
                                    scope.cancel();
                                    scope.cancel();
                                });
                var dismiss =
                        racers.submit(
                                () -> {
                                    await(start);
                                    registration.close();
                                    registration.close();
                                });
                start.countDown();
                cancel.get(5, TimeUnit.SECONDS);
                dismiss.get(5, TimeUnit.SECONDS);
                idle(dispatcher);
                assertTrue(calls.get() == 0 || calls.get() == 1);
            }
            var snapshot = dispatcher.snapshot();
            assertEquals(300, snapshot.registrations());
            assertEquals(snapshot.dispatched(), snapshot.completed());
            assertEquals(0, snapshot.failures());
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void everyReservedActionCanBeDispatchedWhileTheFirstActionBlocks() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 3, "test-cancel-capacity");
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        try {
            var scope = new CancellationScope(dispatcher, attempt(), () -> false, ignored -> {});
            var calls = new AtomicInteger();
            scope.register(
                    () -> {
                        entered.countDown();
                        await(release);
                    });
            scope.register(calls::incrementAndGet);
            scope.register(calls::incrementAndGet);
            assertThrows(
                    RejectedExecutionException.class,
                    () -> scope.register(() -> fail("Unreserved action")));
            scope.cancel();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(3, dispatcher.snapshot().liveRegistrations());
            assertEquals(2, dispatcher.snapshot().queuedActions());
            dispatcher.close();
            assertFalse(dispatcher.awaitTermination(TimeUnit.MILLISECONDS.toNanos(10)));
            release.countDown();
            idle(dispatcher);
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertEquals(2, calls.get());
            assertEquals(3, dispatcher.snapshot().completed());
            assertEquals(0, dispatcher.snapshot().failures());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> dispatcher.register(() -> {}, UUID.randomUUID(), "node"));
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void cancellationErrorIsCountedAndDoesNotStopOtherActionsOrLeakCapacity() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 2, "test-cancel-failure");
        var completed = new CountDownLatch(1);
        try {
            var scope = new CancellationScope(dispatcher, attempt(), () -> false, ignored -> {});
            scope.register(
                    () -> {
                        throw new AssertionError("cancel error");
                    });
            scope.register(completed::countDown);
            scope.cancel();
            assertTrue(completed.await(5, TimeUnit.SECONDS));
            idle(dispatcher);
            assertEquals(1, dispatcher.snapshot().failures());
            assertEquals(1, dispatcher.snapshot().completed());
            assertThrows(CancellationException.class, () -> scope.register(() -> {}));
            assertThrows(NullPointerException.class, () -> scope.register(null));
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void parentCloseAndRegistrationRaceAlwaysSealTheScope() throws Exception {
        var executor =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1));
        var dispatcher = new CancellationDispatcher(1, 4, "test-cancel-parent");
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int index = 0; index < 200; index++) {
                var parent =
                        new WorkScope(
                                new ThreadPoolTaskDispatcher(
                                        executor, new DispatchCounters(), false),
                                java.util.Map.of(),
                                dispatcher,
                                null,
                                null);
                var scope = parent.newCancellationScope(attempt());
                var calls = new AtomicInteger();
                var start = new CountDownLatch(1);
                var register =
                        racers.submit(
                                () -> {
                                    await(start);
                                    try {
                                        scope.register(calls::incrementAndGet);
                                        return true;
                                    } catch (CancellationException expected) {
                                        return false;
                                    }
                                });
                var close =
                        racers.submit(
                                () -> {
                                    await(start);
                                    parent.close();
                                });
                start.countDown();
                boolean registered = register.get(5, TimeUnit.SECONDS);
                close.get(5, TimeUnit.SECONDS);
                idle(dispatcher);
                assertEquals(registered ? 1 : 0, calls.get());
                assertTrue(scope.isCancelled());
                assertThrows(
                        CancellationException.class, () -> scope.register(calls::incrementAndGet));
                var late = parent.newCancellationScope(attempt());
                assertTrue(late.isCancelled());
                assertThrows(
                        CancellationException.class, () -> late.register(calls::incrementAndGet));
            }
        } finally {
            racers.shutdownNow();
            executor.shutdownNow();
            dispatcher.close();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void manualUnsupportedScopeAndInvalidDispatcherLimitsAreExplicit() {
        var scope = new CancellationScope(null, attempt(), () -> false, ignored -> {});
        assertThrows(UnsupportedOperationException.class, () -> scope.register(() -> {}));
        assertThrows(
                IllegalArgumentException.class, () -> new CancellationDispatcher(0, 1, "invalid"));
        assertThrows(
                IllegalArgumentException.class, () -> new CancellationDispatcher(1, 0, "invalid"));
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new AssertionError("Latch timed out");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }
}
