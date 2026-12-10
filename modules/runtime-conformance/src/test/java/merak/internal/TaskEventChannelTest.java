package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.*;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TaskEventChannelTest {
    @Test
    void fullOwnerMailboxRejectsBeforeRegisteringAnyDiagnosticCleanup() throws Exception {
        var capacity = new TaskEventChannel.Capacity(2, () -> {});
        var owner = new merak.support.MailboxCellRef<TaskEventChannel.Delivery>(1);
        var held = owner.reserve();
        var dispatcher = new CancellationDispatcher(1, 2, "metadata-notification");
        var cleanup = new AtomicInteger();
        try (var channel = new TaskEventChannel(capacity, owner, dispatcher, attempt())) {
            assertFalse(channel.registerDiagnostic("key", diagnostic(), cleanup::incrementAndGet));
            assertEquals(0, dispatcher.snapshot().liveRegistrations());
            assertEquals(0, cleanup.get());
            assertEquals(0, capacity.pending());
            held.close();
            assertTrue(channel.emit(new TaskEvent("test", "ADMITTED", Values.empty())));
            try (var delivery = owner.mailbox().poll()) {
                delivery.message().ticket().close();
            }
            assertEquals(0, capacity.pending());
            assertEquals(0, owner.mailbox().snapshot().occupied());
        } finally {
            held.close();
            capacity.close();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "node"), 1, UUID.randomUUID(), 0, 1);
    }

    private static TaskDiagnostic diagnostic() {
        return new TaskDiagnostic("test", Values.of("value", 1));
    }

    private static void idle(CancellationDispatcher dispatcher) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(3),
                () -> {
                    while (dispatcher.snapshot().liveRegistrations() != 0) Thread.sleep(1);
                });
    }

    @Test
    void boundedPendingDeliveriesAreReusedAndDetachedSinksRejectLateEvents() {
        var dropped = new AtomicInteger();
        var capacity = new TaskEventChannel.Capacity(2, dropped::incrementAndGet);
        var pending = new ArrayList<TaskEventChannel.Delivery>();
        var channel =
                new TaskEventChannel(
                        capacity,
                        merak.support.RecordingCellRef.receiving(pending::add),
                        null,
                        attempt());
        var event = new TaskEvent("test", "STEP", Values.empty());
        assertTrue(channel.emit(event));
        assertTrue(channel.emit(event));
        assertFalse(channel.emit(event));
        assertEquals(1, dropped.get());
        assertEquals(2, capacity.pending());
        pending.get(0).ticket().close();
        assertTrue(channel.emit(event));
        assertEquals(2, capacity.pending());
        channel.close();
        assertFalse(channel.emit(event));
        assertFalse(channel.registerDiagnostic("key", diagnostic()));
        capacity.close();
        capacity.close();
        pending.forEach(delivery -> delivery.ticket().close());
        assertEquals(0, capacity.pending());
    }

    @Test
    void unacceptedRegistrationIsFinalizedWhenRunClosesEvenIfItsMailboxIsDiscarded()
            throws Exception {
        var dispatcher = new CancellationDispatcher(1, 2, "test-finalizer");
        var calls = new AtomicInteger();
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        try {
            var channel =
                    new TaskEventChannel(
                            capacity,
                            merak.support.RecordingCellRef.receiving(ignored -> {}),
                            dispatcher,
                            attempt());
            assertTrue(channel.registerDiagnostic("key", diagnostic(), calls::incrementAndGet));
            assertEquals(1, dispatcher.snapshot().liveRegistrations());
            channel.close();
            capacity.close();
            capacity.close();
            idle(dispatcher);
            assertEquals(1, calls.get());
            assertEquals(0, capacity.pending());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void rejectedCancellationRegistrationReturnsItsMetadataCapacityWithoutStartingCleanup()
            throws Exception {
        var dispatcher = new CancellationDispatcher(1, 1, "test-finalizer-reject");
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var occupied = dispatcher.register(() -> {}, UUID.randomUUID(), "other");
        try {
            var channel =
                    new TaskEventChannel(
                            capacity,
                            merak.support.RecordingCellRef.receiving(
                                    ignored -> fail("No delivery")),
                            dispatcher,
                            attempt());
            assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            channel.registerDiagnostic(
                                    "key", diagnostic(), () -> fail("Not registered")));
            assertEquals(0, capacity.pending());
            assertEquals(1, dispatcher.snapshot().liveRegistrations());
        } finally {
            occupied.dismiss();
            capacity.close();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void ownerTransfersFinalizerOnceAndSameDiagnosticReregistrationIsIdempotent() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 4, "test-finalizer-owner");
        var index = new NodeSnapshotIndex(null, null, 2);
        var attempt = attempt();
        var diagnostic = diagnostic();
        var calls = new AtomicInteger();
        var channel =
                index.eventChannel(
                        merak.support.RecordingCellRef.receiving(
                                delivery -> {
                                    var registration = delivery.registration().orElseThrow();
                                    assertTrue(
                                            delivery.ticket()
                                                    .accept(
                                                            slot ->
                                                                    index.registerDiagnostic(
                                                                            registration.key(),
                                                                            attempt,
                                                                            registration
                                                                                    .diagnostic(),
                                                                            slot)));
                                    delivery.ticket().close();
                                }),
                        dispatcher,
                        attempt);
        try {
            assertTrue(channel.registerDiagnostic("key", diagnostic, calls::incrementAndGet));
            assertTrue(channel.registerDiagnostic("key", diagnostic, calls::incrementAndGet));
            assertEquals(0, calls.get());
            assertEquals(1, dispatcher.snapshot().liveRegistrations());
            index.closeTaskEvents();
            index.closeTaskEvents();
            idle(dispatcher);
            assertEquals(1, calls.get());
            assertEquals(1, index.taskDiagnostics().size());
            diagnostic.update(Values.of("value", 2));
            assertEquals(2, index.taskDiagnostics().get("key").require("value", Integer.class));
        } finally {
            index.closeTaskEvents();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void duplicateKeysAndDiagnosticLimitFailWithoutLeakingRejectedFinalizers() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 4, "test-finalizer-bounds");
        var index = new NodeSnapshotIndex(null, null, 1);
        var attempt = attempt();
        var calls = new AtomicInteger();
        var channel =
                index.eventChannel(
                        merak.support.RecordingCellRef.receiving(
                                delivery -> {
                                    try {
                                        var registration = delivery.registration().orElseThrow();
                                        delivery.ticket()
                                                .accept(
                                                        slot ->
                                                                index.registerDiagnostic(
                                                                        registration.key(),
                                                                        attempt,
                                                                        registration.diagnostic(),
                                                                        slot));
                                    } finally {
                                        delivery.ticket().close();
                                    }
                                }),
                        dispatcher,
                        attempt);
        try {
            assertTrue(channel.registerDiagnostic("key", diagnostic(), calls::incrementAndGet));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> channel.registerDiagnostic("key", diagnostic(), calls::incrementAndGet));
            assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            channel.registerDiagnostic(
                                    "other", diagnostic(), calls::incrementAndGet));
            index.closeTaskEvents();
            idle(dispatcher);
            assertEquals(3, calls.get());
            assertEquals(1, index.taskDiagnostics().size());
        } finally {
            index.closeTaskEvents();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void registrationTransferRacingRunCloseNeverLosesOrRepeatsFinalizers() throws Exception {
        var dispatcher = new CancellationDispatcher(2, 4, "test-finalizer-race");
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 150; i++) {
                var index = new NodeSnapshotIndex(null, null, 1);
                var attempt = attempt();
                var pending = new AtomicReference<TaskEventChannel.Delivery>();
                var calls = new AtomicInteger();
                var channel =
                        index.eventChannel(
                                merak.support.RecordingCellRef.receiving(pending::set),
                                dispatcher,
                                attempt);
                var diagnostic = diagnostic();
                assertTrue(channel.registerDiagnostic("key", diagnostic, calls::incrementAndGet));
                var start = new CountDownLatch(1);
                var accept =
                        racers.submit(
                                () -> {
                                    await(start);
                                    var delivery = pending.get();
                                    try {
                                        delivery.ticket()
                                                .accept(
                                                        slot ->
                                                                index.registerDiagnostic(
                                                                        "key",
                                                                        attempt,
                                                                        diagnostic,
                                                                        slot));
                                    } finally {
                                        delivery.ticket().close();
                                    }
                                });
                var close =
                        racers.submit(
                                () -> {
                                    await(start);
                                    index.closeTaskEvents();
                                });
                start.countDown();
                accept.get(3, TimeUnit.SECONDS);
                close.get(3, TimeUnit.SECONDS);
                idle(dispatcher);
                assertEquals(1, calls.get());
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(3, TimeUnit.SECONDS));
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void closedSinkDoesNotKeepItsReceiverOrIndexAlive() {
        var sink = detached();
        assertTimeoutPreemptively(
                Duration.ofSeconds(3),
                () -> {
                    while (sink.reference().get() != null) {
                        System.gc();
                        Thread.sleep(10);
                    }
                });
        assertFalse(sink.channel().emit(new TaskEvent("test", "LATE", Values.empty())));
    }

    @Test
    void pendingAcquisitionIsFailedAndFinalizedWhenMetadataIsDiscarded() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 2, "test-acquire-discard");
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var calls = new AtomicInteger();
        try {
            var channel =
                    new TaskEventChannel(
                            capacity,
                            merak.support.RecordingCellRef.receiving(ignored -> {}),
                            dispatcher,
                            attempt(),
                            TaskStateAccess.unavailable(),
                            reply -> reply);
            var receipt = channel.acquireDiagnostic("key", diagnostic(), calls::incrementAndGet);
            assertFalse(receipt.toCompletableFuture().isDone());
            capacity.close();
            assertThrows(
                    ExecutionException.class,
                    () -> receipt.toCompletableFuture().get(3, TimeUnit.SECONDS));
            idle(dispatcher);
            assertEquals(1, calls.get());
            assertEquals(0, capacity.pending());
        } finally {
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    void acquiringSameKeyReturnsExistingSourceAndDismissesTheUnneededFinalizer() throws Exception {
        var dispatcher = new CancellationDispatcher(1, 4, "test-acquire-share");
        var capacity = new TaskEventChannel.Capacity(2, () -> {});
        var index = new NodeSnapshotIndex(null, null, 2);
        var attempt = attempt();
        var first = new AtomicInteger();
        var duplicate = new AtomicInteger();
        var channel =
                new TaskEventChannel(
                        capacity,
                        merak.support.RecordingCellRef.receiving(
                                delivery -> {
                                    try {
                                        var request = delivery.registration().orElseThrow();
                                        delivery.ticket()
                                                .accept(
                                                        slot ->
                                                                request.acquisition()
                                                                        .complete(
                                                                                index
                                                                                        .acquireDiagnostic(
                                                                                                request
                                                                                                        .key(),
                                                                                                attempt,
                                                                                                request
                                                                                                        .diagnostic(),
                                                                                                slot)));
                                    } finally {
                                        delivery.ticket().close();
                                    }
                                }),
                        dispatcher,
                        attempt,
                        TaskStateAccess.unavailable(),
                        reply -> reply);
        try {
            var initial = diagnostic();
            assertSame(
                    initial,
                    channel.acquireDiagnostic("key", initial, first::incrementAndGet)
                            .toCompletableFuture()
                            .get());
            assertSame(
                    initial,
                    channel.acquireDiagnostic("key", diagnostic(), duplicate::incrementAndGet)
                            .toCompletableFuture()
                            .get());
            assertEquals(1, dispatcher.snapshot().liveRegistrations());
            index.closeTaskEvents();
            idle(dispatcher);
            assertEquals(1, first.get());
            assertEquals(0, duplicate.get());
        } finally {
            index.closeTaskEvents();
            capacity.close();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(3)));
        }
    }

    private record Detached(TaskEventChannel channel, WeakReference<NodeSnapshotIndex> reference) {}

    private static Detached detached() {
        var index = new NodeSnapshotIndex();
        var channel =
                index.eventChannel(
                        merak.support.RecordingCellRef.receiving(
                                delivery -> index.taskDiagnostics()),
                        null,
                        attempt());
        channel.close();
        return new Detached(channel, new WeakReference<>(index));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(3, TimeUnit.SECONDS));
        } catch (InterruptedException failure) {
            throw new AssertionError(failure);
        }
    }
}
