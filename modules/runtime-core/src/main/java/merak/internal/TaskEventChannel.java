package merak.internal;

import merak.api.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** detach后不保留owner/诊断索引；pending总量按运行复用eventHistoryCapacity。 */
final class TaskEventChannel implements TaskEventSink, AutoCloseable {
    record Registration(
            String key,
            TaskDiagnostic diagnostic,
            java.util.concurrent.CompletableFuture<TaskDiagnostic> acquisition) {
        Registration(String key, TaskDiagnostic diagnostic) {
            this(key, diagnostic, null);
        }
    }

    record Delivery(
            Capacity.Ticket ticket,
            Optional<TaskEvent> event,
            Optional<Registration> registration) {}

    private record Sender(
            Capacity capacity,
            merak.runtime.spi.CellRef<Delivery> receiver,
            CancellationDispatcher cancellations,
            AttemptIdentity attempt,
            java.util.function.Function<
                            java.util.concurrent.CompletableFuture<TaskDiagnostic>,
                            java.util.concurrent.CompletionStage<TaskDiagnostic>>
                    publications) {}

    private final AtomicReference<Sender> sender;
    private final TaskStateAccess states;
    private volatile GraphEvolutionAccess evolution = GraphEvolutionAccess.unavailable();

    void initializeEvolution(EvolutionChannel channel) {
        if (evolution != GraphEvolutionAccess.unavailable())
            throw new IllegalStateException("Evolution channel already initialized");
        evolution = Objects.requireNonNull(channel);
    }

    TaskEventChannel(
            Capacity capacity,
            merak.runtime.spi.CellRef<Delivery> receiver,
            CancellationDispatcher cancellations,
            AttemptIdentity attempt) {
        this(capacity, receiver, cancellations, attempt, TaskStateAccess.unavailable());
    }

    TaskEventChannel(
            Capacity capacity,
            merak.runtime.spi.CellRef<Delivery> receiver,
            CancellationDispatcher cancellations,
            AttemptIdentity attempt,
            TaskStateAccess states) {
        this(capacity, receiver, cancellations, attempt, states, null);
    }

    TaskEventChannel(
            Capacity capacity,
            merak.runtime.spi.CellRef<Delivery> receiver,
            CancellationDispatcher cancellations,
            AttemptIdentity attempt,
            TaskStateAccess states,
            java.util.function.Function<
                            java.util.concurrent.CompletableFuture<TaskDiagnostic>,
                            java.util.concurrent.CompletionStage<TaskDiagnostic>>
                    publications) {
        sender =
                new AtomicReference<>(
                        new Sender(capacity, receiver, cancellations, attempt, publications));
        this.states = states;
    }

    @Override
    public TaskStateAccess state() {
        return states;
    }

    @Override
    public GraphEvolutionAccess evolution() {
        return evolution;
    }

    @Override
    public boolean emit(TaskEvent event) {
        return send(Optional.of(Objects.requireNonNull(event)), Optional.empty(), null);
    }

    @Override
    public boolean registerDiagnostic(String key, TaskDiagnostic diagnostic) {
        return register(key, diagnostic, null);
    }

    @Override
    public boolean registerDiagnostic(
            String key, TaskDiagnostic diagnostic, Runnable onRunTermination) {
        return register(key, diagnostic, Objects.requireNonNull(onRunTermination));
    }

    @Override
    public java.util.concurrent.CompletionStage<TaskDiagnostic> acquireDiagnostic(
            String key, TaskDiagnostic initial, Runnable onRunTermination) {
        java.util.concurrent.CompletableFuture<TaskDiagnostic> reply =
                new java.util.concurrent.CompletableFuture<>();
        try {
            key(key);
            Objects.requireNonNull(initial);
            Objects.requireNonNull(onRunTermination);
            var target = sender.get();
            if (target == null || target.publications() == null)
                throw new java.util.concurrent.RejectedExecutionException(
                        "Diagnostic channel closed or unavailable");
            var view = target.publications().apply(reply);
            if (!send(
                    Optional.empty(),
                    Optional.of(new Registration(key, initial, reply)),
                    onRunTermination))
                reply.completeExceptionally(
                        new java.util.concurrent.RejectedExecutionException(
                                "Diagnostic acquisition unavailable"));
            return view;
        } catch (RuntimeException | Error failure) {
            reply.completeExceptionally(failure);
            return java.util.concurrent.CompletableFuture.failedStage(failure);
        }
    }

    private boolean register(String key, TaskDiagnostic diagnostic, Runnable onRunTermination) {
        key(key);
        return send(
                Optional.empty(),
                Optional.of(new Registration(key, Objects.requireNonNull(diagnostic))),
                onRunTermination);
    }

    private static void key(String key) {
        if (key == null || key.length() > 256 || !key.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid diagnostic key");
    }

    private boolean send(
            Optional<TaskEvent> event,
            Optional<Registration> registration,
            Runnable onRunTermination) {
        var target = sender.get();
        if (target == null) return false;
        var ticket = target.capacity().reserve();
        if (ticket == null) return false;
        merak.runtime.spi.CellNotification<Delivery> notification = null;
        try {
            try {
                notification = target.receiver().reserve();
            } catch (java.util.concurrent.RejectedExecutionException full) {
                ticket.close();
                return false;
            }
            registration.map(Registration::acquisition).ifPresent(ticket::reply);
            if (onRunTermination != null) {
                if (target.cancellations() == null)
                    throw new UnsupportedOperationException(
                            "Diagnostic cleanup requires the engine runtime");
                var slot =
                        target.cancellations()
                                .register(
                                        onRunTermination,
                                        target.attempt().node().runId(),
                                        target.attempt().node().nodeId());
                if (!ticket.attach(slot)) {
                    slot.cancel();
                    return false;
                }
            }
            if (sender.get() != target) {
                ticket.close();
                return false;
            }
            if (!notification.publish(new Delivery(ticket, event, registration))) {
                ticket.close();
                return false;
            }
            return true;
        } catch (RuntimeException | Error failure) {
            ticket.close();
            throw failure;
        } finally {
            if (notification != null) notification.close();
        }
    }

    @Override
    public void close() {
        sender.set(null);
        if (states instanceof TaskStates.Channel channel) channel.close();
        if (evolution instanceof EvolutionChannel channel) channel.close();
    }

    static final class Capacity implements AutoCloseable {
        private final int maximum;
        private final Set<Ticket> live = Collections.newSetFromMap(new IdentityHashMap<>());
        private final Runnable dropped;
        private boolean closed;

        Capacity(int maximum, Runnable dropped) {
            if (maximum < 1) throw new IllegalArgumentException("Invalid task event capacity");
            this.maximum = maximum;
            this.dropped = dropped;
        }

        synchronized Ticket reserve() {
            if (closed) return null;
            if (live.size() >= maximum) {
                dropped.run();
                return null;
            }
            var ticket = new Ticket();
            live.add(ticket);
            return ticket;
        }

        synchronized int pending() {
            return live.size();
        }

        @Override
        public void close() {
            List<Ticket> pending;
            synchronized (this) {
                closed = true;
                pending = List.copyOf(live);
            }
            pending.forEach(Ticket::close);
        }

        final class Ticket implements AutoCloseable {
            private CancellationDispatcher.Slot finalizer;
            private java.util.concurrent.CompletableFuture<?> reply;

            void reply(java.util.concurrent.CompletableFuture<?> reply) {
                synchronized (Capacity.this) {
                    this.reply = reply;
                }
            }

            private boolean attach(CancellationDispatcher.Slot slot) {
                synchronized (Capacity.this) {
                    if (closed || !live.contains(this)) return false;
                    finalizer = slot;
                    return true;
                }
            }

            boolean accept(Consumer<CancellationDispatcher.Slot> receiver) {
                synchronized (Capacity.this) {
                    if (closed || !live.contains(this)) return false;
                    receiver.accept(finalizer);
                    finalizer = null;
                    return true;
                }
            }

            @Override
            public void close() {
                CancellationDispatcher.Slot pending;
                java.util.concurrent.CompletableFuture<?> acquisition;
                synchronized (Capacity.this) {
                    live.remove(this);
                    pending = finalizer;
                    finalizer = null;
                    acquisition = reply;
                    reply = null;
                }
                if (pending != null) pending.cancel();
                if (acquisition != null)
                    acquisition.completeExceptionally(
                            new java.util.concurrent.RejectedExecutionException(
                                    "Diagnostic registration ended before acceptance"));
            }
        }
    }
}
