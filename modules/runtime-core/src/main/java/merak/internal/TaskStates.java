package merak.internal;

import merak.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Data belongs to the original job owner; this channel only bounds and publishes requests. */
final class TaskStates {
    record Request(
            Channel channel,
            AttemptIdentity attempt,
            String key,
            long expectedRevision,
            Values next,
            CompletableFuture<TaskStateAccess.Update> reply) {
        boolean settlement() {
            return channel.settlement;
        }
    }

    private final int maximum, maxBytes;
    private final BoundedDispatcher publications, callbacks;
    private final merak.metrics.Metrics metrics;
    private final Map<String, TaskStateSnapshot> entries = new LinkedHashMap<>();
    private final Set<Request> pending = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<Channel> settlements = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<Request> deferred = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean transferred;
    private Throwable transferFailure;
    private boolean closed;

    TaskStates(
            int maximum,
            int maxBytes,
            BoundedDispatcher publications,
            BoundedDispatcher callbacks,
            merak.metrics.Metrics metrics) {
        this.maximum = maximum;
        this.maxBytes = maxBytes;
        this.publications = publications;
        this.callbacks = callbacks;
        this.metrics = metrics;
    }

    static void key(String key) {
        if (key == null || key.length() > 256 || !key.matches("[A-Za-z0-9_.-]+"))
            throw new TaskStateException(TaskStateException.Reason.DATA);
    }

    TaskStateAccess open(AttemptIdentity attempt, merak.runtime.spi.CellRef<Request> receiver) {
        return publications == null
                ? TaskStateAccess.unavailable()
                : new Channel(this, attempt, receiver);
    }

    <T> CompletionStage<T> completion(CompletableFuture<T> reply, UUID runId) {
        return new CompletionViews<>(reply, runId, publications, callbacks, metrics).get();
    }

    synchronized Map<String, TaskStateSnapshot> snapshots() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(entries));
    }

    synchronized TaskStateAccess.Update apply(Request request) {
        if (closed || !pending.contains(request) || request.channel().sender.get() == null)
            throw new TaskStateException(TaskStateException.Reason.CLOSED);
        var current = entries.getOrDefault(request.key(), TaskStateSnapshot.absent());
        if (request.expectedRevision() < 0 || current.revision() != request.expectedRevision())
            return new TaskStateAccess.Update(false, current);
        if (request.channel().settlement && current.revision() == 0)
            throw new TaskStateException(TaskStateException.Reason.DATA);
        if (!entries.containsKey(request.key()) && entries.size() == maximum
                || current.revision() == Long.MAX_VALUE)
            throw new TaskStateException(TaskStateException.Reason.LIMIT);
        var next = new TaskStateSnapshot(current.revision() + 1, request.next());
        entries.put(request.key(), next);
        return new TaskStateAccess.Update(true, next);
    }

    synchronized Values checkpoint() {
        var rows = new LinkedHashMap<String, Object>();
        entries.forEach(
                (key, value) ->
                        rows.put(
                                key,
                                Map.of(
                                        "revision",
                                        value.revision(),
                                        "data",
                                        value.data().asMap())));
        return Values.copyOf(rows);
    }

    synchronized TaskStateAccess.Update reconcile(String key, long expectedRevision, Values data) {
        var current = entries.getOrDefault(key, TaskStateSnapshot.absent());
        if (expectedRevision < 0 || expectedRevision != current.revision())
            return new TaskStateAccess.Update(false, current);
        if (current.revision() == 0 || current.revision() == Long.MAX_VALUE)
            throw new TaskStateException(TaskStateException.Reason.DATA);
        var next = new TaskStateSnapshot(current.revision() + 1, data);
        entries.put(key, next);
        return new TaskStateAccess.Update(true, next);
    }

    synchronized void restore(Values document) {
        if (!entries.isEmpty() || document.size() > maximum)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.LIMIT);
        var restored = new LinkedHashMap<String, TaskStateSnapshot>();
        try {
            for (var entry : JsonConfiguration.freeze(document).asMap().entrySet()) {
                key(entry.getKey());
                var row = CheckpointValues.object(entry.getValue());
                CheckpointValues.fields(row, "revision", "data");
                var data = CheckpointValues.object(CheckpointValues.get(row, "data"));
                ExpansionValues.bytes(data.asMap(), maxBytes);
                var snapshot =
                        new TaskStateSnapshot(CheckpointValues.number(row, "revision"), data);
                if (snapshot.revision() == 0) throw new IllegalArgumentException();
                restored.put(entry.getKey(), snapshot);
            }
        } catch (RuntimeException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
        entries.putAll(restored);
    }

    void close(Throwable failure) {
        List<Request> requests;
        synchronized (this) {
            closed = true;
            requests = List.copyOf(pending);
        }
        requests.forEach(
                request -> {
                    if (!defer(request)) request.reply().completeExceptionally(failure);
                });
    }

    synchronized boolean defer(Request request) {
        if (!closed
                || !request.channel().settlement
                || !pending.contains(request)
                || request.reply().isDone()) return false;
        if (transferred) {
            if (transferFailure != null) request.reply().completeExceptionally(transferFailure);
            else request.channel().forward(request);
        } else deferred.add(request);
        return true;
    }

    void transfer(
            java.util.function.Function<AttemptIdentity, TaskStateAccess> backend,
            Throwable failure) {
        List<Request> requests;
        synchronized (this) {
            if (transferred) return;
            closed = true;
            var channels = List.copyOf(settlements);
            settlements.clear();
            for (var channel : channels)
                synchronized (channel) {
                    if (!channel.detached)
                        channel.target.set(failure == null ? backend.apply(channel.attempt) : null);
                    channel.sender.set(null);
                }
            transferred = true;
            transferFailure = failure;
            requests = List.copyOf(deferred);
            deferred.clear();
        }
        for (var request : requests)
            if (!request.reply().isDone()) {
                if (failure == null) request.channel().forward(request);
                else request.reply().completeExceptionally(failure);
            }
    }

    TaskStateAccess memoryTerminal() {
        return new TaskStateAccess() {
            @Override
            public boolean isTerminalReconciliation() {
                return true;
            }

            @Override
            public CompletionStage<TaskStateSnapshot> read(String key) {
                key(key);
                synchronized (TaskStates.this) {
                    return CompletableFuture.completedStage(
                            entries.getOrDefault(key, TaskStateSnapshot.absent()));
                }
            }

            @Override
            public CompletionStage<Update> compareAndSet(String key, long revision, Values next) {
                key(key);
                if (revision < 1) throw new TaskStateException(TaskStateException.Reason.DATA);
                var data = freeze(next);
                synchronized (TaskStates.this) {
                    return CompletableFuture.completedStage(reconcile(key, revision, data));
                }
            }
        };
    }

    private Values freeze(Values next) {
        try {
            var frozen = JsonConfiguration.freeze(next);
            ExpansionValues.bytes(frozen.asMap(), maxBytes);
            return frozen;
        } catch (RuntimeException failure) {
            throw new TaskStateException(TaskStateException.Reason.DATA);
        }
    }

    static final class Channel implements TaskStateAccess.Settlement {
        private record Sender(TaskStates states, merak.runtime.spi.CellRef<Request> receiver) {}

        private final AttemptIdentity attempt;
        private final AtomicReference<Sender> sender;
        private final AtomicReference<TaskStateAccess> target = new AtomicReference<>();
        private final boolean settlement;
        private volatile boolean detached;

        Channel(
                TaskStates states,
                AttemptIdentity attempt,
                merak.runtime.spi.CellRef<Request> receiver) {
            this(states, attempt, receiver, false);
        }

        private Channel(
                TaskStates states,
                AttemptIdentity attempt,
                merak.runtime.spi.CellRef<Request> receiver,
                boolean settlement) {
            this.attempt = attempt;
            sender = new AtomicReference<>(new Sender(states, receiver));
            this.settlement = settlement;
        }

        @Override
        public boolean isSettlementOnly() {
            return settlement;
        }

        @Override
        public boolean isTerminalReconciliation() {
            var current = target.get();
            return current != null && current.isTerminalReconciliation();
        }

        @Override
        public Settlement settlement() {
            if (settlement)
                throw new UnsupportedOperationException(
                        "Settlement channels cannot create further channels");
            var source = sender.get();
            if (source == null || detached)
                throw new TaskStateException(TaskStateException.Reason.CLOSED);
            var states = source.states();
            synchronized (states) {
                if (states.closed || sender.get() != source)
                    throw new TaskStateException(TaskStateException.Reason.CLOSED);
                if (states.settlements.size() == states.maximum)
                    throw new TaskStateException(TaskStateException.Reason.LIMIT);
                var channel = new Channel(states, attempt, source.receiver(), true);
                states.settlements.add(channel);
                return channel;
            }
        }

        @Override
        public CompletionStage<TaskStateSnapshot> read(String key) {
            return send(key, -1, Values.empty()).thenApply(TaskStateAccess.Update::current);
        }

        @Override
        public CompletionStage<TaskStateAccess.Update> compareAndSet(
                String key, long expectedRevision, Values next) {
            if (expectedRevision < 0) throw new TaskStateException(TaskStateException.Reason.DATA);
            if (settlement && expectedRevision == 0)
                throw new TaskStateException(TaskStateException.Reason.DATA);
            var current = target.get();
            if (current != null && !detached)
                return current.compareAndSet(key, expectedRevision, next);
            var target = sender.get();
            if (target == null || detached)
                return CompletableFuture.failedStage(
                        new TaskStateException(TaskStateException.Reason.CLOSED));
            Values frozen;
            try {
                frozen = JsonConfiguration.freeze(next);
                ExpansionValues.bytes(frozen.asMap(), target.states().maxBytes);
            } catch (RuntimeException failure) {
                throw new TaskStateException(TaskStateException.Reason.DATA);
            }
            return send(key, expectedRevision, frozen);
        }

        private CompletionStage<TaskStateAccess.Update> send(
                String key, long revision, Values next) {
            key(key);
            if (detached)
                return CompletableFuture.failedStage(
                        new TaskStateException(TaskStateException.Reason.CLOSED));
            var backend = target.get();
            if (backend != null)
                return revision < 0
                        ? backend.read(key)
                                .thenApply(snapshot -> new TaskStateAccess.Update(false, snapshot))
                        : backend.compareAndSet(key, revision, next);
            var reply = new CompletableFuture<TaskStateAccess.Update>();
            var target = sender.get();
            if (target == null)
                return CompletableFuture.failedStage(
                        new TaskStateException(TaskStateException.Reason.CLOSED));
            var states = target.states();
            synchronized (states) {
                if (sender.get() != target) return send(key, revision, next);
                if (states.closed && !settlement)
                    return CompletableFuture.failedStage(
                            new TaskStateException(TaskStateException.Reason.CLOSED));
                if (states.pending.size() >= states.maximum)
                    throw new TaskStateException(TaskStateException.Reason.LIMIT);
                merak.runtime.spi.CellNotification<Request> notification = null;
                try {
                    if (!states.closed) {
                        try {
                            notification = target.receiver().reserve();
                        } catch (RejectedExecutionException full) {
                            return CompletableFuture.failedStage(
                                    new TaskStateException(TaskStateException.Reason.UNAVAILABLE));
                        }
                    }
                    var views =
                            new CompletionViews<>(
                                    reply,
                                    attempt.node().runId(),
                                    states.publications,
                                    states.callbacks,
                                    states.metrics);
                    var request = new Request(this, attempt, key, revision, next, reply);
                    states.pending.add(request);
                    reply.whenComplete(
                            (value, failure) -> {
                                synchronized (states) {
                                    states.pending.remove(request);
                                    states.deferred.remove(request);
                                }
                            });
                    if (!states.defer(request))
                        try {
                            if (notification == null || !notification.publish(request))
                                throw new java.util.concurrent.RejectedExecutionException(
                                        "Task state owner stopped");
                        } catch (RuntimeException | Error failure) {
                            reply.completeExceptionally(
                                    new TaskStateException(TaskStateException.Reason.UNAVAILABLE));
                        }
                    return views.get();
                } finally {
                    if (notification != null) notification.close();
                }
            }
        }

        private void forward(Request request) {
            if (detached) {
                request.reply()
                        .completeExceptionally(
                                new TaskStateException(TaskStateException.Reason.CLOSED));
                return;
            }
            var backend = target.get();
            if (backend == null) {
                request.reply()
                        .completeExceptionally(
                                new TaskStateException(TaskStateException.Reason.CLOSED));
                return;
            }
            try {
                var response =
                        request.expectedRevision() < 0
                                ? backend.read(request.key())
                                        .thenApply(
                                                snapshot ->
                                                        new TaskStateAccess.Update(false, snapshot))
                                : backend.compareAndSet(
                                        request.key(), request.expectedRevision(), request.next());
                response.whenComplete(
                        (result, failure) -> {
                            if (failure == null) request.reply().complete(result);
                            else request.reply().completeExceptionally(failure);
                        });
            } catch (RuntimeException failure) {
                request.reply().completeExceptionally(failure);
            }
        }

        @Override
        public void close() {
            final Sender previous;
            synchronized (this) {
                detached = true;
                target.set(null);
                previous = sender.getAndSet(null);
            }
            if (previous == null) return;
            var states = previous.states();
            List<Request> requests;
            synchronized (states) {
                states.settlements.remove(this);
                requests =
                        states.pending.stream()
                                .filter(request -> request.channel() == this)
                                .toList();
            }
            requests.forEach(
                    request ->
                            request.reply()
                                    .completeExceptionally(
                                            new TaskStateException(
                                                    TaskStateException.Reason.CLOSED)));
        }
    }
}
