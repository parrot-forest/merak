package merak.runtime;

import merak.runtime.control.ControlCapacity;
import merak.runtime.executor.ExecutorBackend;
import merak.runtime.spi.CellHandler;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/** 初始化和首个时间片可能同时就绪；它们必须始终由同一cell的串行承载处理。 */
@Timeout(15)
class ExecutorBackendBoundaryTest {
    private static RuntimeConfiguration configuration() {
        return new RuntimeConfiguration(BackendId.EXECUTOR, Set.of(BackendId.EXECUTOR), 2, 8, 1, 1);
    }

    @RepeatedTest(10)
    void acceptedTurnWaitsForInitializationToActuallyExit() throws Exception {
        var capacity = new ControlCapacity(1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var received = new CountDownLatch(1);
        var initialized = new AtomicBoolean();
        var cleaned = new AtomicBoolean();
        var completed = new CompletableFuture<Void>();
        var caller = Thread.currentThread();
        var system =
                new ExecutorBackend()
                        .<Integer>start(
                                context -> {
                                    context.assertOwner();
                                    assertNotSame(caller, Thread.currentThread());
                                    entered.countDown();
                                    try {
                                        assertTrue(release.await(5, TimeUnit.SECONDS));
                                    } catch (InterruptedException failure) {
                                        Thread.currentThread().interrupt();
                                        throw new IllegalStateException(failure);
                                    }
                                    initialized.set(true);
                                    return new CellHandler<Integer>() {
                                        @Override
                                        public void onMessage(Integer message) {
                                            context.assertOwner();
                                            assertTrue(initialized.get());
                                            assertNotSame(caller, Thread.currentThread());
                                            received.countDown();
                                            completed.complete(null);
                                        }

                                        @Override
                                        public void onStop() {
                                            assertTrue(initialized.get());
                                            cleaned.set(true);
                                        }
                                    };
                                },
                                "initialization-" + UUID.randomUUID(),
                                configuration(),
                                capacity);
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            system.tell(1);
            assertFalse(received.await(100, TimeUnit.MILLISECONDS));
            release.countDown();
            completed.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertTrue(cleaned.get());
        assertEquals(0, capacity.snapshot().occupied());
    }

    @RepeatedTest(10)
    void failedInitializationStillConsumesItsStopTurnAndReturnsAllCredit() throws Exception {
        var capacity = new ControlCapacity(1);
        var system =
                new ExecutorBackend()
                        .start(
                                context -> {
                                    throw new IllegalStateException(
                                            "Injected initialization failure");
                                },
                                "failed-initialization-" + UUID.randomUUID(),
                                configuration(),
                                capacity);
        system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(0, capacity.snapshot().occupied());
    }

    @Test
    void startupCannotTakeCreditFromAnAlreadyFullEngine() {
        var capacity = new ControlCapacity(1);
        try (var held = capacity.acquire()) {
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class,
                    () ->
                            new ExecutorBackend()
                                    .start(context -> null, "full", configuration(), capacity));
            assertEquals(1, capacity.snapshot().occupied());
        }
        assertEquals(0, capacity.snapshot().occupied());
    }
}
