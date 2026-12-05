package merak.internal;

import merak.metrics.Metrics;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CallbackFutureTest {
    private record Operation(
            String name, Function<CallbackFuture<Integer>, CompletableFuture<?>> apply) {}

    private static void mark(AtomicReference<String> thread) {
        thread.set(Thread.currentThread().getName());
    }

    private static void idle(BoundedDispatcher dispatcher) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (dispatcher.snapshot().reserved() != 0) Thread.sleep(1);
                });
    }

    @Test
    void allDefaultSuccessContinuationFamiliesExecuteOffTheCompletingThread() throws Exception {
        var dispatcher = new BoundedDispatcher(1, 64, "test-callback");
        var metrics = Metrics.create();
        var thread = new AtomicReference<String>();
        var other = CompletableFuture.completedFuture(3);
        List<Operation> operations =
                List.of(
                        new Operation(
                                "apply",
                                f ->
                                        f.thenApply(
                                                v -> {
                                                    mark(thread);
                                                    return v + 1;
                                                })),
                        new Operation(
                                "applyAsync",
                                f ->
                                        f.thenApplyAsync(
                                                v -> {
                                                    mark(thread);
                                                    return v + 1;
                                                })),
                        new Operation("accept", f -> f.thenAccept(v -> mark(thread))),
                        new Operation("acceptAsync", f -> f.thenAcceptAsync(v -> mark(thread))),
                        new Operation("run", f -> f.thenRun(() -> mark(thread))),
                        new Operation("runAsync", f -> f.thenRunAsync(() -> mark(thread))),
                        new Operation(
                                "combine",
                                f ->
                                        f.thenCombine(
                                                other,
                                                (a, b) -> {
                                                    mark(thread);
                                                    return a + b;
                                                })),
                        new Operation(
                                "combineAsync",
                                f ->
                                        f.thenCombineAsync(
                                                other,
                                                (a, b) -> {
                                                    mark(thread);
                                                    return a + b;
                                                })),
                        new Operation(
                                "acceptBoth", f -> f.thenAcceptBoth(other, (a, b) -> mark(thread))),
                        new Operation(
                                "acceptBothAsync",
                                f -> f.thenAcceptBothAsync(other, (a, b) -> mark(thread))),
                        new Operation("afterBoth", f -> f.runAfterBoth(other, () -> mark(thread))),
                        new Operation(
                                "afterBothAsync",
                                f -> f.runAfterBothAsync(other, () -> mark(thread))),
                        new Operation(
                                "either",
                                f ->
                                        f.applyToEither(
                                                other,
                                                a -> {
                                                    mark(thread);
                                                    return a;
                                                })),
                        new Operation(
                                "eitherAsync",
                                f ->
                                        f.applyToEitherAsync(
                                                other,
                                                a -> {
                                                    mark(thread);
                                                    return a;
                                                })),
                        new Operation(
                                "acceptEither", f -> f.acceptEither(other, a -> mark(thread))),
                        new Operation(
                                "acceptEitherAsync",
                                f -> f.acceptEitherAsync(other, a -> mark(thread))),
                        new Operation(
                                "afterEither", f -> f.runAfterEither(other, () -> mark(thread))),
                        new Operation(
                                "afterEitherAsync",
                                f -> f.runAfterEitherAsync(other, () -> mark(thread))),
                        new Operation(
                                "compose",
                                f ->
                                        f.thenCompose(
                                                a -> {
                                                    mark(thread);
                                                    return CompletableFuture.completedFuture(a);
                                                })),
                        new Operation(
                                "composeAsync",
                                f ->
                                        f.thenComposeAsync(
                                                a -> {
                                                    mark(thread);
                                                    return CompletableFuture.completedFuture(a);
                                                })),
                        new Operation(
                                "handle",
                                f ->
                                        f.handle(
                                                (a, e) -> {
                                                    mark(thread);
                                                    return a;
                                                })),
                        new Operation(
                                "handleAsync",
                                f ->
                                        f.handleAsync(
                                                (a, e) -> {
                                                    mark(thread);
                                                    return a;
                                                })),
                        new Operation("complete", f -> f.whenComplete((a, e) -> mark(thread))),
                        new Operation(
                                "completeAsync", f -> f.whenCompleteAsync((a, e) -> mark(thread))));
        try {
            for (var operation : operations) {
                thread.set(null);
                var future = new CallbackFuture<Integer>(dispatcher, UUID.randomUUID(), metrics);
                var child = operation.apply().apply(future);
                future.complete(2);
                child.get(5, TimeUnit.SECONDS);
                assertInstanceOf(CallbackFuture.class, child, operation.name());
                assertNotNull(thread.get(), operation.name());
                assertTrue(thread.get().startsWith("test-callback-"), operation.name());
                idle(dispatcher);
            }
            assertEquals(0, metrics.snapshot().callbackFailures());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void errorRecoveryAndFailureCallbacksPreserveTheirCauseAndAffinity() throws Exception {
        var dispatcher = new BoundedDispatcher(1, 8, "test-recovery");
        var metrics = Metrics.create();
        var thread = new AtomicReference<String>();
        var cause = new IllegalStateException("source");
        List<Function<CallbackFuture<Integer>, CompletableFuture<Integer>>> operations =
                List.of(
                        f ->
                                f.exceptionally(
                                        e -> {
                                            assertSame(cause, e);
                                            mark(thread);
                                            return 7;
                                        }),
                        f ->
                                f.exceptionallyAsync(
                                        e -> {
                                            assertSame(cause, e);
                                            mark(thread);
                                            return 7;
                                        }),
                        f ->
                                f.exceptionallyCompose(
                                        e -> {
                                            assertSame(cause, e);
                                            mark(thread);
                                            return CompletableFuture.completedFuture(7);
                                        }),
                        f ->
                                f.exceptionallyComposeAsync(
                                        e -> {
                                            assertSame(cause, e);
                                            mark(thread);
                                            return CompletableFuture.completedFuture(7);
                                        }));
        try {
            for (var operation : operations) {
                var future = new CallbackFuture<Integer>(dispatcher, UUID.randomUUID(), metrics);
                var child = operation.apply(future);
                future.completeExceptionally(cause);
                assertEquals(7, child.get(5, TimeUnit.SECONDS));
                assertTrue(thread.get().startsWith("test-recovery-"));
                idle(dispatcher);
            }
            var future = new CallbackFuture<Integer>(dispatcher, UUID.randomUUID(), metrics);
            var failure = new AssertionError("callback");
            var child =
                    future.thenApply(
                            v -> {
                                throw failure;
                            });
            future.complete(2);
            assertSame(
                    failure,
                    assertThrows(ExecutionException.class, () -> child.get(5, TimeUnit.SECONDS))
                            .getCause());
            idle(dispatcher);
            assertEquals(1, metrics.snapshot().callbackFailures());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void unusedCancelledAndInvalidContinuationsReleaseTheirReservations() throws Exception {
        var dispatcher = new BoundedDispatcher(1, 1, "test-reservation");
        try {
            var future =
                    new CallbackFuture<Integer>(dispatcher, UUID.randomUUID(), Metrics.create());
            var child = future.thenApply(v -> v + 1);
            assertEquals(1, dispatcher.snapshot().reserved());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> future.thenAccept(v -> fail("Capacity full")));
            child.cancel(false);
            idle(dispatcher);
            future.complete(2);
            assertTrue(child.isCancelled());
            var failed =
                    new CallbackFuture<Integer>(dispatcher, UUID.randomUUID(), Metrics.create());
            var unused = failed.thenApply(v -> fail("Source failed"));
            failed.completeExceptionally(new IllegalStateException());
            assertThrows(ExecutionException.class, () -> unused.get(5, TimeUnit.SECONDS));
            idle(dispatcher);
            assertThrows(NullPointerException.class, () -> future.thenApply(null));
            assertEquals(0, dispatcher.snapshot().reserved());
            assertEquals(
                    2,
                    future.exceptionally(error -> fail("Recovery must not run on success"))
                            .get(5, TimeUnit.SECONDS));
            idle(dispatcher);
            assertThrows(
                    NullPointerException.class,
                    () -> dispatcher.execute(UUID.randomUUID(), "callback", null));
            assertEquals(0, dispatcher.snapshot().reserved());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void explicitExecutorIsPreservedAndLateReadDoesNotRequireAnOpenDispatcher() throws Exception {
        var dispatcher = new BoundedDispatcher(1, 2, "test-default");
        var host = Executors.newSingleThreadExecutor(r -> new Thread(r, "host-callback"));
        try {
            var canonical = new CompletableFuture<Integer>();
            var views =
                    new CompletionViews<>(
                            canonical, UUID.randomUUID(), dispatcher, dispatcher, Metrics.create());
            var first = views.get().toCompletableFuture();
            canonical.complete(42);
            assertEquals(42, first.get(5, TimeUnit.SECONDS));
            idle(dispatcher);
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            var late = views.get().toCompletableFuture();
            assertEquals(42, late.get());
            assertThrows(RejectedExecutionException.class, () -> late.thenApply(v -> v));
            assertEquals(
                    "host-callback",
                    late.thenApplyAsync(v -> Thread.currentThread().getName(), host)
                            .get(5, TimeUnit.SECONDS));
        } finally {
            dispatcher.close();
            host.shutdownNow();
            assertTrue(host.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
