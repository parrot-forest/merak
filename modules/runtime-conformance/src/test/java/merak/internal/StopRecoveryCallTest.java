package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class StopRecoveryCallTest {
    @Test
    void acceptedQueryPublishesIntoItsReservedSlotAfterOrdinaryCapacityIsExhausted()
            throws Exception {
        try (var runtime = new Runtime()) {
            var request = request();
            var address = new merak.support.MailboxCellRef<StopRecoveryCall.Result>(1);
            var notification = address.reserve();
            assertThrows(RejectedExecutionException.class, address::reserve);
            var sdk = new CompletableFuture<StopRecoveryStatus>();
            var called = new CountDownLatch(1);
            var call = new StopRecoveryCall(runtime.work, request, notification);
            call.start(
                    binding(
                            context -> {
                                called.countDown();
                                return sdk;
                            },
                            () -> {}),
                    request);
            assertTrue(called.await(5, TimeUnit.SECONDS));
            address.mailbox().seal();
            sdk.complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
            eventually(() -> address.mailbox().snapshot().queued() == 1);
            try (var delivery = address.mailbox().poll()) {
                assertEquals(StopRecoveryStatus.STOPPED_NO_EFFECT, delivery.message().status());
                assertNull(delivery.message().failure());
            }
            assertTrue(address.mailbox().snapshot().drained());
        }
    }

    @Test
    void cancellingTheQueryObserverDetachesItsSlotButDoesNotClaimSdkCompletion() throws Exception {
        try (var runtime = new Runtime()) {
            var request = request();
            var address = new merak.support.MailboxCellRef<StopRecoveryCall.Result>(1);
            var sdk = new CompletableFuture<StopRecoveryStatus>();
            var called = new CountDownLatch(1);
            var call = new StopRecoveryCall(runtime.work, request, address.reserve());
            call.start(
                    binding(
                            context -> {
                                called.countDown();
                                return sdk;
                            },
                            () -> {}),
                    request);
            assertTrue(called.await(5, TimeUnit.SECONDS));
            eventually(() -> runtime.workers.getActiveCount() == 0);
            call.cancel();
            assertEquals(0, address.mailbox().snapshot().occupied());
            assertEquals(1, runtime.operations.snapshot().inFlight());
            sdk.complete(StopRecoveryStatus.PENDING);
            eventually(() -> runtime.operations.snapshot().inFlight() == 0);
            assertEquals(0, address.mailbox().snapshot().occupied());
        }
    }

    private static merak.runtime.spi.CellNotification<StopRecoveryCall.Result> recording(
            java.util.function.BiConsumer<StopRecoveryStatus, Throwable> receiver) {
        return merak.support.RecordingCellRef.<StopRecoveryCall.Result>receiving(
                        result -> receiver.accept(result.status(), result.failure()))
                .reserve();
    }

    private static StopRecoveryRequest request() {
        var id = UUID.randomUUID();
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(id, "/", "sdk", 0, 0), 1, UUID.randomUUID(), 0, 1);
        return new StopRecoveryRequest(
                attempt,
                1,
                0,
                Instant.now().plusSeconds(10),
                new TaskCheckpointView(
                        id,
                        0,
                        true,
                        Values.empty(),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        java.util.Map.of()),
                java.util.Optional.empty());
    }

    private static TaskBinding binding(
            java.util.function.Function<StopRecoveryContext, CompletionStage<StopRecoveryStatus>>
                    recovery,
            Runnable category) {
        return binding(recovery, category, () -> {});
    }

    private static TaskBinding binding(
            java.util.function.Function<StopRecoveryContext, CompletionStage<StopRecoveryStatus>>
                    recovery,
            Runnable category,
            Runnable validator) {
        var reference = new TaskReference("sdk", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        throw new AssertionError("Stop recovery invoked normal Task creation");
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        validator.run();
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        return recovery.apply(context);
                    }

                    @Override
                    public String stopRecoveryCategory() {
                        category.run();
                        return "stopRecovery";
                    }
                };
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                reference,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.RECONCILE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        factory)
                .bind(reference, Values.empty());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"cancel", "expired", "invalid"})
    void validationRunsOnTheWorkerAndCannotStartSdkAfterCancellationExpiryOrFailure(String scenario)
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sdkCalls = new AtomicInteger();
        try (var runtime = new Runtime()) {
            var original = request();
            var deadline =
                    scenario.equals("expired")
                            ? Instant.now().plusMillis(250)
                            : original.expiresAt();
            var request =
                    new StopRecoveryRequest(
                            original.attempt(),
                            original.ownerEpoch(),
                            original.pipelineIndex(),
                            deadline,
                            original.checkpoint(),
                            java.util.Optional.empty());
            var reply = new CompletableFuture<StopRecoveryStatus>();
            var call =
                    new StopRecoveryCall(
                            runtime.work,
                            request,
                            merak.support.RecordingCellRef.<StopRecoveryCall.Result>receiving(
                                            result -> {
                                                if (result.failure() != null)
                                                    reply.completeExceptionally(result.failure());
                                                else reply.complete(result.status());
                                            })
                                    .reserve());
            call.start(
                    binding(
                            context -> {
                                sdkCalls.incrementAndGet();
                                return CompletableFuture.completedFuture(
                                        StopRecoveryStatus.STOPPED_NO_EFFECT);
                            },
                            () -> {},
                            () -> {
                                assertTrue(runtime.workers.getActiveCount() > 0);
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                if (scenario.equals("invalid"))
                                    throw new IllegalArgumentException("Invalid saved intent");
                            }),
                    request);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals(0, runtime.operations.snapshot().accepted());
                if (scenario.equals("cancel")) call.cancel();
                if (scenario.equals("expired")) {
                    long remaining = Duration.between(Instant.now(), deadline).toMillis();
                    if (remaining >= 0) Thread.sleep(remaining + 20);
                }
            } finally {
                release.countDown();
            }
            eventually(() -> runtime.workers.getActiveCount() == 0);
            if (scenario.equals("cancel")) assertFalse(reply.isDone());
            else if (scenario.equals("expired"))
                assertThrows(CancellationException.class, () -> reply.get(5, TimeUnit.SECONDS));
            else
                assertInstanceOf(
                        IllegalArgumentException.class,
                        assertThrows(ExecutionException.class, () -> reply.get(5, TimeUnit.SECONDS))
                                .getCause());
            assertEquals(0, sdkCalls.get());
            assertEquals(0, runtime.operations.snapshot().inFlight());
            assertEquals(0, runtime.operations.snapshot().accepted());
        } finally {
            release.countDown();
        }
    }

    private static void eventually(java.util.function.BooleanSupplier condition) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(1);
        }
    }

    private static final class Runtime implements AutoCloseable {
        final ThreadPoolExecutor workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(8));
        final CancellationDispatcher cancellations =
                new CancellationDispatcher(1, 8, "stop-recovery-test");
        final AsyncOperations operations = new AsyncOperations(1, Map.of());
        final WorkScope work =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        cancellations,
                        null,
                        operations);

        @Override
        public void close() throws Exception {
            work.close();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            cancellations.close();
            operations.close();
            assertTrue(cancellations.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void cancellationBeforeSdkInvocationReturnsTheReservedQuotaWithoutCallingTheHandler()
            throws Exception {
        var categoryEntered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var receipts = new AtomicInteger();
        try (var runtime = new Runtime()) {
            var request = request();
            var call =
                    new StopRecoveryCall(
                            runtime.work,
                            request,
                            recording((status, failure) -> receipts.incrementAndGet()));
            call.start(
                    binding(
                            context -> {
                                calls.incrementAndGet();
                                return CompletableFuture.completedFuture(
                                        StopRecoveryStatus.STOPPED_NO_EFFECT);
                            },
                            () -> {
                                categoryEntered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                            }),
                    request);
            assertTrue(categoryEntered.await(5, TimeUnit.SECONDS));
            call.cancel();
            release.countDown();
            eventually(() -> runtime.workers.getActiveCount() == 0);
            assertEquals(0, runtime.operations.snapshot().inFlight());
            assertEquals(0, calls.get());
            assertEquals(0, receipts.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void cancellingTheQueryFutureDoesNotAcknowledgeItsSdkOperationOrDeliverALateResult()
            throws Exception {
        var entered = new CountDownLatch(1);
        var sdk = new CompletableFuture<StopRecoveryStatus>();
        var control = new AtomicReference<StopRecoveryContext>();
        var receipts = new AtomicInteger();
        try (var runtime = new Runtime()) {
            var request = request();
            var call =
                    new StopRecoveryCall(
                            runtime.work,
                            request,
                            recording((status, failure) -> receipts.incrementAndGet()));
            call.start(
                    binding(
                            context -> {
                                control.set(context);
                                entered.countDown();
                                return sdk;
                            },
                            () -> {}),
                    request);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            eventually(() -> runtime.workers.getActiveCount() == 0);
            call.cancel();
            sdk.cancel(true);
            assertEquals(1, runtime.operations.snapshot().inFlight());
            assertEquals(0, receipts.get());
            assertTrue(control.get().acknowledgeCancellation());
            assertEquals(0, runtime.operations.snapshot().inFlight());
        }
    }

    @Test
    void completedQueriesPublishExactlyOnceAndUseTheConfiguredSdkCapacity() throws Exception {
        try (var runtime = new Runtime()) {
            var reply = new CompletableFuture<StopRecoveryStatus>();
            var request = request();
            var call =
                    new StopRecoveryCall(
                            runtime.work,
                            request,
                            recording(
                                    (status, failure) -> {
                                        if (failure != null) reply.completeExceptionally(failure);
                                        else reply.complete(status);
                                    }));
            call.start(
                    binding(
                            context ->
                                    CompletableFuture.completedFuture(StopRecoveryStatus.PENDING),
                            () -> {}),
                    request);
            assertEquals(StopRecoveryStatus.PENDING, reply.get(5, TimeUnit.SECONDS));
            eventually(() -> runtime.operations.snapshot().inFlight() == 0);
            assertEquals(1, runtime.operations.snapshot().accepted());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void expiredQueryNeverInvokesSdkAfterWorkerOrCategoryQueue(boolean category) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        Runnable block =
                () -> {
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        throw new IllegalStateException(failure);
                    }
                };
        try (var runtime = new Runtime()) {
            if (!category) runtime.workers.submit(block);
            var original = request();
            var request =
                    new StopRecoveryRequest(
                            original.attempt(),
                            original.ownerEpoch(),
                            original.pipelineIndex(),
                            Instant.now().plusSeconds(1),
                            original.checkpoint(),
                            java.util.Optional.empty());
            var reply = new CompletableFuture<StopRecoveryStatus>();
            var call =
                    new StopRecoveryCall(
                            runtime.work,
                            request,
                            recording(
                                    (status, failure) -> {
                                        if (failure != null) reply.completeExceptionally(failure);
                                        else reply.complete(status);
                                    }));
            call.start(
                    binding(
                            context -> {
                                calls.incrementAndGet();
                                return CompletableFuture.completedFuture(
                                        StopRecoveryStatus.PENDING);
                            },
                            category ? block : () -> {}),
                    request);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                long remaining = Duration.between(Instant.now(), request.expiresAt()).toMillis();
                if (remaining > 0) Thread.sleep(remaining + 30);
            } finally {
                release.countDown();
            }
            assertThrows(CancellationException.class, () -> reply.get(5, TimeUnit.SECONDS));
            eventually(() -> runtime.workers.getActiveCount() == 0);
            assertEquals(0, calls.get());
            assertEquals(0, runtime.operations.snapshot().inFlight());
        } finally {
            release.countDown();
        }
    }
}
