package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionChannelTest {
    @Test
    void ownerCapacityIsReservedBeforeAnyReplyPublicationOrEvolutionRequest() throws Exception {
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var owner = new merak.support.MailboxCellRef<EvolutionChannel.Request>(1);
        var held = owner.reserve();
        AtomicInteger publications = new AtomicInteger();
        try (var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        owner,
                        reply -> {
                            publications.incrementAndGet();
                            return reply;
                        })) {
            var rejected = channel.release(UUID.randomUUID());
            assertInstanceOf(
                    RejectedExecutionException.class,
                    assertThrows(
                                    ExecutionException.class,
                                    () -> rejected.toCompletableFuture().get(2, TimeUnit.SECONDS))
                            .getCause());
            assertEquals(0, publications.get());
            assertEquals(0, capacity.pending());
            held.close();
            var accepted = channel.release(UUID.randomUUID());
            try (var delivery = owner.mailbox().poll()) {
                delivery.message().accept(() -> new EvolutionChannel.Response(null, null, true));
            }
            assertTrue(accepted.toCompletableFuture().get(2, TimeUnit.SECONDS));
            assertEquals(1, publications.get());
            assertEquals(0, capacity.pending());
        } finally {
            held.close();
            capacity.close();
        }
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "source"), 1, UUID.randomUUID(), 0, 1);
    }

    @Test
    void unusedChannelCanCloseTwiceAndRejectEveryLateActionWithoutReservingCapacity()
            throws Exception {
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var received = new AtomicInteger();
        var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(
                                ignored -> received.incrementAndGet()),
                        CompletableFuture::minimalCompletionStage);
        channel.close();
        channel.close();
        var requests =
                List.of(
                        channel.snapshot(),
                        channel.prepareEvolution(
                                new PrepareEvolutionRequest(
                                        0,
                                        Set.of("target"),
                                        java.time.Duration.ofSeconds(10),
                                        null,
                                        false)),
                        channel.release(UUID.randomUUID()));
        for (var request : requests) {
            var failure =
                    assertThrows(
                            ExecutionException.class, () -> request.toCompletableFuture().get());
            assertEquals(
                    GraphEvolutionException.Reason.STALE_ATTEMPT,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
        }
        assertEquals(0, capacity.pending());
        assertEquals(0, received.get());
        capacity.close();
    }

    @Test
    void requestsShareTheOriginalEventCapacityAndSettlementReleasesItExactlyOnce()
            throws Exception {
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var requests = new ArrayDeque<EvolutionChannel.Request>();
        try (var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(requests::add),
                        CompletableFuture::minimalCompletionStage)) {
            var result = channel.release(UUID.randomUUID()).toCompletableFuture();
            assertEquals(1, capacity.pending());
            assertInstanceOf(
                    RejectedExecutionException.class,
                    assertThrows(
                                    ExecutionException.class,
                                    () -> channel.snapshot().toCompletableFuture().get())
                            .getCause());
            requests.remove().accept(() -> new EvolutionChannel.Response(null, null, true));
            assertTrue(result.get());
            assertEquals(0, capacity.pending());
        }
    }

    @Test
    void closedOrCapacityRevokedRequestsCannotMutateOwnerState() {
        var capacity = new TaskEventChannel.Capacity(2, () -> {});
        var requests = new ArrayDeque<EvolutionChannel.Request>();
        var calls = new AtomicInteger();
        var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(requests::add),
                        CompletableFuture::minimalCompletionStage);
        var pending = channel.snapshot().toCompletableFuture();
        channel.close();
        assertTrue(pending.isCompletedExceptionally());
        assertEquals(0, capacity.pending());
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        requests.remove()
                                .accept(
                                        () -> {
                                            calls.incrementAndGet();
                                            return new EvolutionChannel.Response(null, null, false);
                                        }));
        assertEquals(0, calls.get());
        assertTrue(channel.snapshot().toCompletableFuture().isCompletedExceptionally());
        try (var another =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(requests::add),
                        CompletableFuture::minimalCompletionStage)) {
            var request = another.release(UUID.randomUUID()).toCompletableFuture();
            capacity.close();
            assertTrue(request.isCompletedExceptionally());
            assertThrows(
                    GraphEvolutionException.class,
                    () ->
                            requests.remove()
                                    .accept(
                                            () -> {
                                                calls.incrementAndGet();
                                                return new EvolutionChannel.Response(
                                                        null, null, false);
                                            }));
            assertEquals(0, calls.get());
        }
    }

    @Test
    void publicationRejectionDoesNotLeakARequestTicketOrEnqueueAnOwnerMessage() {
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var calls = new AtomicInteger();
        try (var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(
                                request -> calls.incrementAndGet()),
                        reply -> {
                            throw new RejectedExecutionException("publication");
                        })) {
            assertTrue(channel.snapshot().toCompletableFuture().isCompletedExceptionally());
            assertEquals(0, capacity.pending());
            assertEquals(0, calls.get());
        }
    }

    @Test
    void closeRacingOwnerAcceptanceSettlesEveryReplyAndForbidsMutationAfterClose()
            throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        try {
            for (int iteration = 0; iteration < 100; iteration++) {
                var capacity = new TaskEventChannel.Capacity(1, () -> {});
                var requests = new ArrayDeque<EvolutionChannel.Request>();
                var calls = new AtomicInteger();
                var channel =
                        new EvolutionChannel(
                                attempt(),
                                capacity,
                                merak.support.RecordingCellRef.receiving(requests::add),
                                CompletableFuture::minimalCompletionStage);
                var reply = channel.release(UUID.randomUUID()).toCompletableFuture();
                var request = requests.remove();
                var start = new CountDownLatch(1);
                var accepted =
                        workers.submit(
                                () -> {
                                    start.await();
                                    try {
                                        request.accept(
                                                () -> {
                                                    calls.incrementAndGet();
                                                    return new EvolutionChannel.Response(
                                                            null, null, true);
                                                });
                                    } catch (GraphEvolutionException closed) {
                                        assertEquals(
                                                GraphEvolutionException.Reason.STALE_ATTEMPT,
                                                closed.reason());
                                    }
                                    return null;
                                });
                var closed =
                        workers.submit(
                                () -> {
                                    start.await();
                                    channel.close();
                                    return null;
                                });
                start.countDown();
                accepted.get(5, TimeUnit.SECONDS);
                closed.get(5, TimeUnit.SECONDS);
                int settledCalls = calls.get();
                assertTrue(settledCalls == 0 || settledCalls == 1);
                assertTrue(reply.isDone());
                assertEquals(0, capacity.pending());
                if (settledCalls == 1) assertTrue(reply.get());
                else assertTrue(reply.isCompletedExceptionally());
                assertThrows(
                        GraphEvolutionException.class,
                        () ->
                                request.accept(
                                        () -> {
                                            calls.incrementAndGet();
                                            return new EvolutionChannel.Response(null, null, false);
                                        }));
                assertEquals(settledCalls, calls.get());
                channel.close();
                capacity.close();
            }
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(EvolutionChannel.Action.class)
    void ownerValidationFailureMustReachTheCallerBeforeFinallyClosingItsCapacityTicket(
            EvolutionChannel.Action action) throws Exception {
        var capacity = new TaskEventChannel.Capacity(1, () -> {});
        var requests = new ArrayDeque<EvolutionChannel.Request>();
        try (var channel =
                new EvolutionChannel(
                        attempt(),
                        capacity,
                        merak.support.RecordingCellRef.receiving(requests::add),
                        CompletableFuture::minimalCompletionStage)) {
            var result =
                    switch (action) {
                        case SNAPSHOT -> channel.snapshot().toCompletableFuture();
                        case PREPARE ->
                                channel.prepareEvolution(
                                                new PrepareEvolutionRequest(
                                                        0,
                                                        Set.of("target"),
                                                        java.time.Duration.ofSeconds(10),
                                                        null,
                                                        false))
                                        .toCompletableFuture();
                        case RELEASE -> channel.release(UUID.randomUUID()).toCompletableFuture();
                    };
            var request = requests.remove();
            var failure =
                    new GraphEvolutionException(GraphEvolutionException.Reason.REVISION_CONFLICT);
            try {
                assertSame(
                        failure,
                        assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        request.accept(
                                                () -> {
                                                    throw failure;
                                                })));
            } finally {
                request.ticket().close();
            }
            assertSame(failure, assertThrows(ExecutionException.class, result::get).getCause());
            assertEquals(0, capacity.pending());
            request.ticket().close();
            assertEquals(0, capacity.pending());
            assertThrows(
                    GraphEvolutionException.class,
                    () -> request.accept(() -> fail("Failed request was accepted twice")));
            var next = channel.release(UUID.randomUUID()).toCompletableFuture();
            assertEquals(1, capacity.pending());
            requests.remove().accept(() -> new EvolutionChannel.Response(null, null, true));
            assertTrue(next.get());
            assertEquals(0, capacity.pending());
        }
    }
}
