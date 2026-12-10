package merak.internal;

import merak.*;
import merak.api.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class TaskStatesTest {
    @Test
    void fullOwnerMailboxRejectsBeforeStatePublicationAndDoesNotLeakRequestCapacity()
            throws Exception {
        try (var dispatch = new Dispatches()) {
            var states =
                    new TaskStates(
                            1,
                            100,
                            dispatch.publications(),
                            dispatch.callbacks(),
                            merak.metrics.Metrics.create());
            var owner = new merak.support.MailboxCellRef<TaskStates.Request>(1);
            var channel = (TaskStates.Channel) states.open(attempt(), owner);
            var held = owner.reserve();
            var rejected = channel.compareAndSet("session.v1", 0, Values.of("value", 1));
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> rejected.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(
                    TaskStateException.Reason.UNAVAILABLE,
                    ((TaskStateException) failure.getCause()).reason());
            assertEquals(0, dispatch.publications().snapshot().accepted());
            held.close();
            var accepted = channel.compareAndSet("session.v1", 0, Values.of("value", 1));
            try (var delivery = owner.mailbox().poll()) {
                var request = delivery.message();
                request.reply().complete(states.apply(request));
            }
            assertTrue(accepted.toCompletableFuture().get(2, TimeUnit.SECONDS).applied());
            channel.close();
        }
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/", "node", 0, 0), 1, UUID.randomUUID(), 1, 1);
    }

    private record Dispatches(BoundedDispatcher publications, BoundedDispatcher callbacks)
            implements AutoCloseable {
        Dispatches() {
            this(
                    new BoundedDispatcher(1, 32, "state-test-publication"),
                    new BoundedDispatcher(1, 32, "state-test-callback"));
        }

        @Override
        public void close() {
            publications.close();
            callbacks.close();
        }
    }

    @Test
    void requestAndEntryLimitsAreIndependentAndConflictReturnsCurrentFrozenValue()
            throws Exception {
        try (var dispatch = new Dispatches()) {
            var states =
                    new TaskStates(
                            1,
                            100,
                            dispatch.publications(),
                            dispatch.callbacks(),
                            merak.metrics.Metrics.create());
            var queued = new AtomicReference<TaskStates.Request>();
            var channel =
                    (TaskStates.Channel)
                            states.open(
                                    attempt(),
                                    merak.support.RecordingCellRef.receiving(queued::set));
            var first = channel.compareAndSet("session.v1", 0, Values.of("n", 1));
            var request = queued.get();
            assertEquals(
                    TaskStateException.Reason.LIMIT,
                    assertThrows(TaskStateException.class, () -> channel.read("other")).reason());
            assertFalse(first.toCompletableFuture().isDone());
            var result = states.apply(request);
            request.reply().complete(result);
            assertTrue(first.toCompletableFuture().get(2, TimeUnit.SECONDS).applied());
            var duplicate = channel.compareAndSet("session.v1", 0, Values.of("n", 999));
            var conflict = states.apply(queued.get());
            queued.get().reply().complete(conflict);
            assertFalse(duplicate.toCompletableFuture().get().applied());
            assertEquals(new TaskStateSnapshot(1, Values.of("n", 1)), conflict.current());
            var another = channel.compareAndSet("second", 0, Values.empty());
            var failure = assertThrows(TaskStateException.class, () -> states.apply(queued.get()));
            assertEquals(TaskStateException.Reason.LIMIT, failure.reason());
            queued.get().reply().completeExceptionally(failure);
            assertThrows(ExecutionException.class, () -> another.toCompletableFuture().get());
            assertEquals(Set.of("session.v1"), states.snapshots().keySet());
            channel.close();
        }
    }

    @Test
    void channelDetachClearsOwnerReferencesAndPendingRepliesBeforeAnyLateApply() throws Exception {
        try (var dispatch = new Dispatches()) {
            var states =
                    new TaskStates(
                            2,
                            100,
                            dispatch.publications(),
                            dispatch.callbacks(),
                            merak.metrics.Metrics.create());
            var queued = new AtomicReference<TaskStates.Request>();
            var channel =
                    (TaskStates.Channel)
                            states.open(
                                    attempt(),
                                    merak.support.RecordingCellRef.receiving(queued::set));
            var pending = channel.compareAndSet("session", 0, Values.empty());
            channel.close();
            assertThrows(
                    ExecutionException.class,
                    () -> pending.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(
                    TaskStateException.Reason.CLOSED,
                    assertThrows(TaskStateException.class, () -> states.apply(queued.get()))
                            .reason());
            var sender = TaskStates.Channel.class.getDeclaredField("sender");
            sender.setAccessible(true);
            assertNull(((AtomicReference<?>) sender.get(channel)).get());
            assertTrue(states.snapshots().isEmpty());
            assertThrows(
                    ExecutionException.class,
                    () -> channel.read("session").toCompletableFuture().get());
        }
    }

    @Test
    void callerDataIsDeepFrozenAndInvalidDataNeverEntersMailbox() throws Exception {
        try (var dispatch = new Dispatches()) {
            var states =
                    new TaskStates(
                            4,
                            100,
                            dispatch.publications(),
                            dispatch.callbacks(),
                            merak.metrics.Metrics.create());
            var queued = new AtomicReference<TaskStates.Request>();
            var channel =
                    states.open(attempt(), merak.support.RecordingCellRef.receiving(queued::set));
            for (String key : List.of("", "a/b", "x".repeat(257)))
                assertThrows(TaskStateException.class, () -> channel.read(key));
            assertThrows(
                    TaskStateException.class,
                    () -> channel.compareAndSet("key", -1, Values.empty()));
            assertThrows(
                    TaskStateException.class,
                    () -> channel.compareAndSet("key", 0, Values.of("private", new Object())));
            assertThrows(
                    TaskStateException.class,
                    () -> channel.compareAndSet("key", 0, Values.of("large", "x".repeat(200))));
            assertNull(queued.get());
            var data = new ArrayList<>(List.of("original"));
            var pending = channel.compareAndSet("key", 0, Values.of("items", data));
            data.set(0, "changed");
            var result = states.apply(queued.get());
            queued.get().reply().complete(result);
            assertEquals(
                    List.of("original"),
                    pending.toCompletableFuture()
                            .get()
                            .current()
                            .data()
                            .require("items", List.class));
            assertThrows(UnsupportedOperationException.class, () -> states.snapshots().clear());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"key", "revision", "zero", "field", "data", "bytes", "count"})
    void invalidRestoreIsAtomicAndRetainsNoPartialEntries(String kind) {
        var states = new TaskStates(2, 100, null, null, null);
        var row = new LinkedHashMap<String, Object>(Map.of("revision", 1L, "data", Map.of("n", 1)));
        var document = new LinkedHashMap<String, Object>();
        document.put("valid", Map.copyOf(row));
        switch (kind) {
            case "key" -> document.put("bad/key", row);
            case "revision" -> row.put("revision", -1);
            case "zero" -> row.put("revision", 0);
            case "field" -> row.put("extra", "private_payload");
            case "data" -> row.put("data", List.of());
            case "bytes" -> row.put("data", Map.of("body", "x".repeat(200)));
            case "count" -> {
                document.put("a", Map.copyOf(row));
                document.put("b", Map.copyOf(row));
            }
            default -> throw new AssertionError(kind);
        }
        if (!kind.equals("key")) document.put("invalid", row);
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> states.restore(Values.copyOf(document)));
        assertNull(failure.getCause());
        assertTrue(states.snapshots().isEmpty());
        states.restore(Values.of("fixed", Map.of("revision", 2L, "data", Map.of("count", 7))));
        assertEquals(
                new TaskStateSnapshot(2, Values.of("count", 7)), states.snapshots().get("fixed"));
    }

    @Test
    void settlementPermitsAreBoundedReleasableAndClearOwnerSendersAtTransfer() throws Exception {
        try (var dispatch = new Dispatches()) {
            var states =
                    new TaskStates(
                            1,
                            100,
                            dispatch.publications(),
                            dispatch.callbacks(),
                            merak.metrics.Metrics.create());
            states.restore(Values.of("key", Map.of("revision", 1L, "data", Map.of("n", 1))));
            var channel =
                    (TaskStates.Channel)
                            states.open(
                                    attempt(),
                                    merak.support.RecordingCellRef.receiving(ignored -> {}));
            var first = channel.settlement();
            assertThrows(TaskStateException.class, channel::settlement);
            first.close();
            var second = channel.settlement();
            states.close(new TaskStateException(TaskStateException.Reason.CLOSED));
            var pending = second.compareAndSet("key", 1, Values.of("n", 2));
            assertFalse(pending.toCompletableFuture().isDone());
            states.transfer(ignored -> states.memoryTerminal(), null);
            assertTrue(pending.toCompletableFuture().get(2, TimeUnit.SECONDS).applied());
            assertTrue(second.isTerminalReconciliation());
            var sender = TaskStates.Channel.class.getDeclaredField("sender");
            sender.setAccessible(true);
            assertNull(((AtomicReference<?>) sender.get(second)).get());
            var permits = TaskStates.class.getDeclaredField("settlements");
            permits.setAccessible(true);
            assertTrue(((Set<?>) permits.get(states)).isEmpty());
            second.close();
            var target = TaskStates.Channel.class.getDeclaredField("target");
            target.setAccessible(true);
            assertNull(((AtomicReference<?>) target.get(second)).get());
            channel.close();
        }
    }

    @Test
    void transferAndExplicitPermitCloseCannotRestoreDetachedReferences() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try (var dispatch = new Dispatches()) {
            var sender = TaskStates.Channel.class.getDeclaredField("sender");
            var target = TaskStates.Channel.class.getDeclaredField("target");
            sender.setAccessible(true);
            target.setAccessible(true);
            for (int i = 0; i < 100; i++) {
                var states =
                        new TaskStates(
                                1,
                                100,
                                dispatch.publications(),
                                dispatch.callbacks(),
                                merak.metrics.Metrics.create());
                var source =
                        (TaskStates.Channel)
                                states.open(
                                        attempt(),
                                        merak.support.RecordingCellRef.receiving(ignored -> {}));
                var permit = source.settlement();
                var start = new CountDownLatch(1);
                var transferred =
                        racers.submit(
                                () -> {
                                    try {
                                        start.await();
                                        states.transfer(ignored -> states.memoryTerminal(), null);
                                    } catch (InterruptedException failure) {
                                        throw new AssertionError(failure);
                                    }
                                });
                var closed =
                        racers.submit(
                                () -> {
                                    try {
                                        start.await();
                                        permit.close();
                                    } catch (InterruptedException failure) {
                                        throw new AssertionError(failure);
                                    }
                                });
                start.countDown();
                transferred.get();
                closed.get();
                assertNull(((AtomicReference<?>) sender.get(permit)).get());
                assertNull(((AtomicReference<?>) target.get(permit)).get());
                source.close();
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
