package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.metrics.Metrics;
import merak.store.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 执行结束后的显式数据对账；借用原有存储/完成执行面，不创建运行owner或调度工作。 */
final class TerminalTaskStates implements AutoCloseable {
    private final StorageDispatcher storage;
    private final MerakConfigurator configuration;
    private final BoundedDispatcher publications, callbacks;
    private final EventHub events;
    private final Metrics metrics;
    private final Set<Request> pending = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean closed;

    private static final class Request {
        final UUID id;
        final long epoch;
        final String key;
        final long revision;
        final Values next;
        final AtomicInteger phase = new AtomicInteger();
        final CompletableFuture<TaskStateAccess.Update> reply = new CompletableFuture<>();
        final CompletableFuture<Void> deadline = new CompletableFuture<>();

        Request(UUID id, long epoch, String key, long revision, Values next) {
            this.id = id;
            this.epoch = epoch;
            this.key = key;
            this.revision = revision;
            this.next = next;
        }

        void check() {
            if (phase.get() == 2) throw new CancellationException("Terminal state request ended");
        }

        void writing() {
            if (!phase.compareAndSet(0, 1))
                throw new CancellationException("Terminal state request ended");
        }

        void reading() {
            phase.compareAndSet(1, 0);
            check();
        }

        void abort() {
            int previous = phase.getAndSet(2);
            deadline.complete(null);
            reply.completeExceptionally(
                    new DurabilityException(
                            id,
                            previous == 1
                                    ? DurabilityException.Reason.UNKNOWN_COMMIT
                                    : DurabilityException.Reason.UNAVAILABLE));
        }
    }

    TerminalTaskStates(
            StorageDispatcher storage,
            MerakConfigurator configuration,
            BoundedDispatcher publications,
            BoundedDispatcher callbacks,
            EventHub events,
            Metrics metrics) {
        this.storage = storage;
        this.configuration = configuration;
        this.publications = publications;
        this.callbacks = callbacks;
        this.events = events;
        this.metrics = metrics;
    }

    TaskStateAccess open(UUID id, long epoch) {
        Objects.requireNonNull(id);
        if (epoch < 1) throw new IllegalArgumentException("Invalid terminal state owner epoch");
        return new TaskStateAccess() {
            @Override
            public boolean isTerminalReconciliation() {
                return true;
            }

            @Override
            public CompletionStage<TaskStateSnapshot> read(String key) {
                return send(id, epoch, key, -1, Values.empty()).thenApply(Update::current);
            }

            @Override
            public CompletionStage<Update> compareAndSet(String key, long revision, Values next) {
                if (revision < 1 || revision == Long.MAX_VALUE)
                    throw new TaskStateException(TaskStateException.Reason.DATA);
                Values frozen;
                try {
                    frozen = JsonConfiguration.freeze(next);
                    ExpansionValues.bytes(frozen.asMap(), configuration.maxEventBytes());
                } catch (RuntimeException failure) {
                    throw new TaskStateException(TaskStateException.Reason.DATA);
                }
                return send(id, epoch, key, revision, frozen);
            }
        };
    }

    private CompletionStage<TaskStateAccess.Update> send(
            UUID id, long epoch, String key, long revision, Values next) {
        TaskStates.key(key);
        var request = new Request(id, epoch, key, revision, next);
        final CompletionViews<TaskStateAccess.Update> views;
        synchronized (this) {
            if (closed)
                return CompletableFuture.failedStage(
                        new DurabilityException(id, DurabilityException.Reason.UNAVAILABLE));
            if (pending.size() >= configuration.eventHistoryCapacity())
                throw new RejectedExecutionException("Terminal state request capacity exhausted");
            views = new CompletionViews<>(request.reply, id, publications, callbacks, metrics);
            pending.add(request);
        }
        request.deadline
                .orTimeout(storage.options.operationTimeout().toNanos(), TimeUnit.NANOSECONDS)
                .whenComplete(
                        (done, failure) -> {
                            if (failure != null) end(request);
                        });
        try {
            storage.execute(
                    id,
                    () -> perform(request),
                    (result, failure) -> {
                        final boolean writing;
                        synchronized (this) {
                            pending.remove(request);
                            writing = request.phase.getAndSet(2) == 1;
                            request.deadline.complete(null);
                        }
                        if (failure == null) request.reply.complete(result);
                        else
                            request.reply.completeExceptionally(
                                    failure instanceof DurabilityException
                                                    || failure instanceof TaskStateException
                                            ? failure
                                            : new DurabilityException(
                                                    id,
                                                    !writing
                                                            ? DurabilityException.Reason.PREFLIGHT
                                                            : DurabilityException.Reason
                                                                    .UNKNOWN_COMMIT));
                    });
        } catch (RuntimeException | Error failure) {
            synchronized (this) {
                pending.remove(request);
                request.phase.set(2);
                request.deadline.complete(null);
            }
            request.reply.completeExceptionally(
                    new DurabilityException(
                            id,
                            failure instanceof RejectedExecutionException
                                    ? DurabilityException.Reason.OVERLOADED
                                    : DurabilityException.Reason.UNAVAILABLE));
        }
        return views.get();
    }

    private void end(Request request) {
        synchronized (this) {
            if (!pending.remove(request)) return;
            request.abort();
        }
    }

    private StoredRun load(Request request) {
        request.check();
        final StoredRun run;
        try {
            run =
                    storage.options
                            .store()
                            .load(request.id)
                            .orElseThrow(
                                    () ->
                                            new DurabilityException(
                                                    request.id,
                                                    DurabilityException.Reason.MISSING_RUN));
        } catch (DurabilityException known) {
            throw known;
        } catch (RuntimeException failure) {
            throw new DurabilityException(request.id, DurabilityException.Reason.UNAVAILABLE);
        }
        request.check();
        if (run.ownerEpoch() != request.epoch)
            throw new DurabilityException(request.id, DurabilityException.Reason.CONFLICT);
        if (!run.state().terminal())
            throw new DurabilityException(request.id, DurabilityException.Reason.NON_TERMINAL_RUN);
        return run;
    }

    private TaskStateAccess.Update perform(Request request) {
        var current = load(request);
        var owner = owner(request.id, current);
        var states = states(request.id, owner);
        var before = states.snapshots().getOrDefault(request.key, TaskStateSnapshot.absent());
        if (request.revision < 0 || request.revision != before.revision())
            return new TaskStateAccess.Update(false, before);
        if (!storage.options.store().supportsTerminalStateReconciliation())
            throw new DurabilityException(request.id, DurabilityException.Reason.PREFLIGHT);
        var result = states.reconcile(request.key, request.revision, request.next);
        var journal =
                new EventJournal(
                        request.id,
                        events,
                        configuration.eventHistoryCapacity(),
                        Optional.of(current.graph()),
                        null,
                        1);
        try {
            journal.restore(CheckpointValues.object(CheckpointValues.get(owner, "journal")));
        } catch (RuntimeException invalid) {
            throw new DurabilityException(
                    request.id, DurabilityException.Reason.INVALID_CHECKPOINT);
        }
        var oldSnapshot = journal.snapshot();
        var oldEvents = oldSnapshot.events();
        long revision = oldEvents.isEmpty() ? 0 : oldEvents.get(oldEvents.size() - 1).revision();
        journal.terminalStateReconciled(request.key, result.current().revision(), revision);
        var updatedOwner = new LinkedHashMap<>(owner.asMap());
        updatedOwner.put("taskStates", states.checkpoint().asMap());
        updatedOwner.put("journal", journal.checkpoint().asMap());
        var document = new LinkedHashMap<>(current.checkpoint().asMap());
        document.put("owner", updatedOwner);
        var next =
                new StoredRun(
                        current.runId(),
                        Math.incrementExact(current.revision()),
                        current.ownerEpoch(),
                        current.graph(),
                        current.codec(),
                        current.createdAt(),
                        current.deadline(),
                        current.state(),
                        current.suspended(),
                        Values.copyOf(document));
        var metadata = journal.stagedEvents().get(0);
        var event =
                new StoredEvent(
                        UUID.nameUUIDFromBytes(
                                (request.id + ":" + metadata.sequence())
                                        .getBytes(StandardCharsets.UTF_8)),
                        request.id,
                        metadata.sequence(),
                        next.revision(),
                        "TASK_EVENT",
                        Values.copyOf(JournalCheckpoint.event(metadata)));
        var reconciliation =
                new StateReconciliation(
                        new StoreCommit(current.revision(), next, List.of(event), Set.of()),
                        request.key,
                        request.revision);
        request.writing();
        var written = storage.options.store().reconcile(reconciliation);
        if (written == RunStore.WriteResult.APPLIED) {
            events.published(journal.snapshot().droppedHistory() > oldSnapshot.droppedHistory());
            return result;
        }
        if (written != RunStore.WriteResult.CONFLICT)
            throw new DurabilityException(
                    request.id, DurabilityException.Reason.INVALID_CHECKPOINT);
        request.reading();
        var actual = load(request);
        return new TaskStateAccess.Update(
                false,
                states(request.id, owner(request.id, actual))
                        .snapshots()
                        .getOrDefault(request.key, TaskStateSnapshot.absent()));
    }

    private Values owner(UUID id, StoredRun run) {
        try {
            if (!run.codec().equals(DurableRunSession.CODEC)) throw new IllegalArgumentException();
            var document = run.checkpoint();
            CheckpointValues.fields(document, "formatVersion", "owner", "terminal");
            if (CheckpointValues.number(document, "formatVersion") != 1
                    || CheckpointValues.list(document, "terminal").size() != 1)
                throw new IllegalArgumentException();
            var owner = CheckpointValues.object(CheckpointValues.get(document, "owner"));
            if (!CheckpointValues.text(owner, "runId").equals(id.toString())
                    || !CheckpointValues.text(owner, "runState").equals(run.state().name()))
                throw new IllegalArgumentException();
            return owner;
        } catch (RuntimeException failure) {
            throw new DurabilityException(id, DurabilityException.Reason.INVALID_CHECKPOINT);
        }
    }

    private TaskStates states(UUID id, Values owner) {
        var states =
                new TaskStates(
                        configuration.eventHistoryCapacity(),
                        configuration.maxEventBytes(),
                        null,
                        null,
                        null);
        try {
            if (owner.get("taskStates").isPresent())
                states.restore(CheckpointValues.object(CheckpointValues.get(owner, "taskStates")));
            return states;
        } catch (RuntimeException failure) {
            throw new DurabilityException(id, DurabilityException.Reason.INVALID_CHECKPOINT);
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
            var requests = List.copyOf(pending);
            pending.clear();
            requests.forEach(Request::abort);
        }
    }
}
