package merak.internal;

import merak.api.*;
import merak.graph.TaskReference;
import merak.store.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/** Per-run storage revision and publication fence, without graph scheduling decisions. */
final class DurableRunSession {
    static final TaskReference CODEC = new TaskReference("merak.owner", "2");
    final StorageDispatcher storage;
    final CommittedRunView view;
    final CompletableFuture<Void> ready = new CompletableFuture<>();
    final CompletableFuture<Void> suspended = new CompletableFuture<>();
    private StoredRun current;
    private final Instant createdAt;
    private final Optional<Instant> deadline;
    private final merak.runtime.ExecutionDescriptor execution;

    DurableRunSession(
            StorageDispatcher storage,
            CommittedRunView view,
            Instant createdAt,
            Optional<Instant> deadline,
            StoredRun current,
            merak.runtime.ExecutionDescriptor execution) {
        this.execution = Objects.requireNonNull(execution, "execution");
        this.storage = storage;
        this.view = view;
        this.createdAt = createdAt;
        this.deadline = deadline;
        this.current = current;
    }

    long epoch() {
        return current == null ? 1 : current.ownerEpoch();
    }

    StoredRun current() {
        return current;
    }

    void confirmed(StoredRun run, CommittedRunView.Frame frame, List<RunEvent> events) {
        current = run;
        view.publish(frame, events);
        ready.complete(null);
    }

    StoredRun write(
            UUID id,
            merak.graph.GraphReference graph,
            OwnerCheckpoint.Capture capture,
            RunState state,
            boolean suspend,
            List<RunEvent> events,
            Set<UUID> received,
            MerakJobResult terminal) {
        Values owner = capture.encode();
        var record = current;
        var document =
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                2,
                                "execution",
                                execution.toValues().asMap(),
                                "owner",
                                owner.asMap(),
                                "terminal",
                                terminal == null ? List.of() : List.of(terminalData(terminal))));
        long revision = record == null ? 0 : Math.incrementExact(record.revision());
        var next =
                new StoredRun(
                        id,
                        revision,
                        record == null ? 1 : record.ownerEpoch(),
                        graph,
                        CODEC,
                        createdAt,
                        deadline,
                        state,
                        suspend && !state.terminal(),
                        document);
        var outbox = new ArrayList<StoredEvent>();
        for (var event : events)
            outbox.add(
                    new StoredEvent(
                            UUID.nameUUIDFromBytes(
                                    (id + ":" + event.sequence()).getBytes(StandardCharsets.UTF_8)),
                            id,
                            event.sequence(),
                            revision,
                            event.kind().name(),
                            Values.copyOf(JournalCheckpoint.event(event))));
        RunStore.WriteResult result;
        var commit =
                record == null
                        ? StoreCommit.initial(next, outbox, received)
                        : new StoreCommit(record.revision(), next, outbox, received);
        try {
            result = storage.options.store().commit(commit);
        } catch (RuntimeException failure) {
            throw new DurabilityException(id, DurabilityException.Reason.UNKNOWN_COMMIT);
        }
        if (result != RunStore.WriteResult.APPLIED)
            throw new DurabilityException(
                    id,
                    result == RunStore.WriteResult.CONFLICT
                            ? DurabilityException.Reason.CONFLICT
                            : DurabilityException.Reason.INVALID_CHECKPOINT);
        return next;
    }

    static merak.runtime.ExecutionDescriptor execution(UUID id, StoredRun run) {
        try {
            if (!run.runId().equals(id) || !run.codec().equals(CODEC)) {
                throw new IllegalArgumentException("Unsupported owner codec");
            }
            var document = run.checkpoint();
            CheckpointValues.fields(document, "formatVersion", "execution", "owner", "terminal");
            if (CheckpointValues.number(document, "formatVersion") != 2) {
                throw new IllegalArgumentException("Unsupported durable execution format");
            }
            return merak.runtime.ExecutionDescriptor.fromValues(
                    CheckpointValues.object(CheckpointValues.get(document, "execution")));
        } catch (RuntimeException invalid) {
            throw new DurabilityException(id, DurabilityException.Reason.INVALID_CHECKPOINT);
        }
    }

    static Values owner(UUID id, StoredRun run) {
        try {
            if (!run.runId().equals(id) || !run.codec().equals(CODEC))
                throw new IllegalArgumentException();
            var document = run.checkpoint();
            execution(id, run);
            if (CheckpointValues.number(document, "formatVersion") != 2
                    || !CheckpointValues.list(document, "terminal").isEmpty())
                throw new IllegalArgumentException();
            var owner = CheckpointValues.object(CheckpointValues.get(document, "owner"));
            if (!run.state().name().equals(CheckpointValues.text(owner, "runState")))
                throw new IllegalArgumentException();
            return owner;
        } catch (RuntimeException failure) {
            throw new DurabilityException(id, DurabilityException.Reason.INVALID_CHECKPOINT);
        }
    }

    private static Map<String, Object> terminalData(MerakJobResult result) {
        var outputs = new LinkedHashMap<String, Object>();
        result.outputs().forEach((key, value) -> outputs.put(key, ExpansionValues.document(value)));
        return Map.of(
                "status",
                result.status().name(),
                "outputs",
                outputs,
                "result",
                ExpansionValues.document(result.result()),
                "failureType",
                Optional.ofNullable(result.cause()).map(CheckpointFailure::type).stream().toList(),
                "elapsedNanos",
                result.elapsed().toNanos());
    }
}
