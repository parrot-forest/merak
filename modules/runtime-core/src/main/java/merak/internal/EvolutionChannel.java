package merak.internal;

import merak.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;

/** Detachable owner request channel, sharing the original task-event capacity and completion dispatch. */
final class EvolutionChannel implements GraphEvolutionAccess, AutoCloseable {
    enum Action {
        SNAPSHOT,
        PREPARE,
        RELEASE
    }

    record Response(ScopeTopologySnapshot topology, PreparedEvolution prepared, boolean released) {}

    record Request(
            EvolutionChannel channel,
            Action action,
            AttemptIdentity attempt,
            PrepareEvolutionRequest prepare,
            UUID leaseId,
            CompletableFuture<Response> reply,
            TaskEventChannel.Capacity.Ticket ticket) {
        void accept(Supplier<Response> operation) {
            synchronized (channel) {
                if (channel.sender == null || reply.isDone())
                    throw new GraphEvolutionException(GraphEvolutionException.Reason.STALE_ATTEMPT);
                if (!ticket.accept(
                        ignored -> {
                            try {
                                reply.complete(operation.get());
                            } catch (RuntimeException | Error failure) {
                                reply.completeExceptionally(failure);
                                throw failure;
                            }
                        }))
                    throw new GraphEvolutionException(GraphEvolutionException.Reason.STALE_ATTEMPT);
            }
        }

        void defer(Runnable operation) {
            synchronized (channel) {
                if (channel.sender == null
                        || reply.isDone()
                        || !ticket.accept(ignored -> operation.run()))
                    throw new GraphEvolutionException(GraphEvolutionException.Reason.STALE_ATTEMPT);
            }
        }
    }

    private record Sender(
            AttemptIdentity attempt,
            TaskEventChannel.Capacity capacity,
            merak.runtime.spi.CellRef<Request> receiver,
            Function<CompletableFuture<Response>, CompletionStage<Response>> publications) {}

    private Sender sender;
    private Set<Request> pending;

    EvolutionChannel(
            AttemptIdentity attempt,
            TaskEventChannel.Capacity capacity,
            merak.runtime.spi.CellRef<Request> receiver,
            Function<CompletableFuture<Response>, CompletionStage<Response>> publications) {
        sender =
                new Sender(
                        Objects.requireNonNull(attempt),
                        Objects.requireNonNull(capacity),
                        Objects.requireNonNull(receiver),
                        Objects.requireNonNull(publications));
    }

    @Override
    public CompletionStage<ScopeTopologySnapshot> snapshot() {
        return send(Action.SNAPSHOT, null, null).thenApply(Response::topology);
    }

    @Override
    public CompletionStage<PreparedEvolution> prepareEvolution(PrepareEvolutionRequest request) {
        return send(Action.PREPARE, Objects.requireNonNull(request), null)
                .thenApply(Response::prepared);
    }

    @Override
    public CompletionStage<Boolean> release(UUID id) {
        return send(Action.RELEASE, null, Objects.requireNonNull(id)).thenApply(Response::released);
    }

    private CompletionStage<Response> send(
            Action action, PrepareEvolutionRequest prepare, UUID id) {
        var reply = new CompletableFuture<Response>();
        try {
            synchronized (this) {
                var target = sender;
                if (target == null)
                    throw new GraphEvolutionException(GraphEvolutionException.Reason.STALE_ATTEMPT);
                var ticket = target.capacity().reserve();
                if (ticket == null)
                    throw new RejectedExecutionException(
                            "Graph evolution request capacity reached");
                Request request =
                        new Request(this, action, target.attempt(), prepare, id, reply, ticket);
                try (var notification = target.receiver().reserve()) {
                    ticket.reply(reply);
                    var view = target.publications().apply(reply);
                    if (pending == null)
                        pending = Collections.newSetFromMap(new IdentityHashMap<>());
                    pending.add(request);
                    reply.whenComplete(
                            (value, failure) -> {
                                synchronized (this) {
                                    pending.remove(request);
                                }
                                ticket.close();
                            });
                    if (!notification.publish(request)) {
                        throw new RejectedExecutionException("Graph evolution owner stopped");
                    }
                    return view;
                } catch (RuntimeException | Error failure) {
                    if (pending != null) pending.remove(request);
                    ticket.close();
                    throw failure;
                }
            }
        } catch (RuntimeException | Error failure) {
            reply.completeExceptionally(failure);
            return CompletableFuture.failedStage(failure);
        }
    }

    @Override
    public void close() {
        List<Request> requests;
        synchronized (this) {
            sender = null;
            requests = pending == null ? List.of() : List.copyOf(pending);
        }
        requests.forEach(request -> request.ticket().close());
    }
}
