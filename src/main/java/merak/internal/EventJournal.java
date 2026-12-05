package merak.internal;

import merak.api.*;
import java.util.ArrayDeque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/** owner串行提交元数据；查询和订阅只读，历史与每个订阅的缓冲均有上限。 */
final class EventJournal {
    private final UUID runId;
    private final EventHub hub;
    private final int capacity;
    private final ArrayDeque<RunEvent> events = new ArrayDeque<>();
    private final Set<EventHub.Mailbox> subscribers = new LinkedHashSet<>();
    private final LongAdder deliveryDrops, observerFailures;
    private final int stagedLimit;
    private final ArrayDeque<RunEvent> staged = new ArrayDeque<>();
    private long sequence, historyDrops;
    private boolean terminal;
    private Optional<merak.graph.GraphReference> graphReference;

    EventJournal(UUID runId, EventHub hub, int capacity) {
        this(runId, hub, capacity, Optional.empty());
    }

    EventJournal(
            UUID runId,
            EventHub hub,
            int capacity,
            Optional<merak.graph.GraphReference> graphReference) {
        this(runId, hub, capacity, graphReference, null, 0);
    }

    EventJournal(
            UUID runId,
            EventHub hub,
            int capacity,
            Optional<merak.graph.GraphReference> graphReference,
            EventJournal publication,
            int stagedLimit) {
        if (capacity < 1)
            throw new IllegalArgumentException("Event history capacity must be positive");
        this.runId = runId;
        this.hub = hub;
        this.capacity = capacity;
        this.graphReference = java.util.Objects.requireNonNull(graphReference, "graphReference");
        this.stagedLimit = stagedLimit;
        deliveryDrops = publication == null ? new LongAdder() : publication.deliveryDrops;
        observerFailures = publication == null ? new LongAdder() : publication.observerFailures;
    }

    synchronized void bindReference(Optional<merak.graph.GraphReference> reference) {
        if (reference.isEmpty()) return;
        if (graphReference.isPresent() && !graphReference.equals(reference))
            throw new IllegalStateException("Run graph reference changed");
        graphReference = reference;
    }

    synchronized void runState(RunSnapshot state, long revision) {
        if (terminal) return;
        append(
                revision,
                RunEvent.Kind.RUN_STATE,
                Optional.empty(),
                Optional.empty(),
                state.state().name(),
                Optional.empty());
        if (state.state().terminal()) {
            terminal = true;
            for (var subscriber : List.copyOf(subscribers)) subscriber.end();
        }
    }

    synchronized void nodeState(NodeSnapshot node, long revision) {
        if (!terminal)
            append(
                    revision,
                    RunEvent.Kind.NODE_STATE,
                    Optional.of(node.identity()),
                    node.latestAttempt().map(AttemptSnapshot::identity),
                    node.state().name(),
                    Optional.empty());
    }

    synchronized void rejected(CompletionRejection reason, long revision) {
        append(
                revision,
                RunEvent.Kind.COMPLETION_REJECTED,
                Optional.empty(),
                Optional.empty(),
                "",
                Optional.of(reason));
    }

    synchronized void taskEvent(TaskEvent event, Optional<AttemptIdentity> attempt, long revision) {
        if (!terminal)
            append(
                    revision,
                    RunEvent.Kind.TASK_EVENT,
                    attempt.map(AttemptIdentity::node),
                    attempt,
                    event.type(),
                    Optional.empty(),
                    Optional.of(event));
    }

    synchronized void terminalStateReconciled(String key, long stateRevision, long revision) {
        if (!terminal)
            throw new IllegalStateException("Reconciliation requires a terminal journal");
        append(
                revision,
                RunEvent.Kind.TASK_EVENT,
                Optional.empty(),
                Optional.empty(),
                "STATE_RECONCILED",
                Optional.empty(),
                Optional.of(
                        new TaskEvent(
                                "merak.state",
                                "STATE_RECONCILED",
                                Values.copyOf(
                                        java.util.Map.of("key", key, "revision", stateRevision)))));
    }

    synchronized void publicationDropped() {
        if (!terminal) deliveryDrops.increment();
    }

    private void append(
            long revision,
            RunEvent.Kind kind,
            Optional<NodeIdentity> node,
            Optional<AttemptIdentity> attempt,
            String state,
            Optional<CompletionRejection> rejection) {
        append(revision, kind, node, attempt, state, rejection, Optional.empty());
    }

    private void append(
            long revision,
            RunEvent.Kind kind,
            Optional<NodeIdentity> node,
            Optional<AttemptIdentity> attempt,
            String state,
            Optional<CompletionRejection> rejection,
            Optional<TaskEvent> taskEvent) {
        if (stagedLimit > 0 && staged.size() == stagedLimit)
            throw new java.util.concurrent.RejectedExecutionException(
                    "Durable event batch capacity reached");
        var event =
                new RunEvent(
                        runId,
                        Math.incrementExact(sequence),
                        revision,
                        kind,
                        node,
                        attempt,
                        state,
                        rejection,
                        graphReference,
                        taskEvent);
        sequence = event.sequence();
        boolean dropped = events.size() == capacity;
        if (dropped) {
            events.removeFirst();
            historyDrops++;
        }
        events.addLast(event);
        if (stagedLimit > 0) staged.addLast(event);
        else {
            hub.published(event, dropped);
            if (!terminal) for (var subscriber : List.copyOf(subscribers)) subscriber.offer(event);
        }
    }

    synchronized List<RunEvent> stagedEvents() {
        return List.copyOf(staged);
    }

    synchronized void confirm(long throughSequence) {
        while (!staged.isEmpty() && staged.getFirst().sequence() <= throughSequence)
            staged.removeFirst();
    }

    synchronized void publishCommitted(List<RunEvent> batch) {
        for (var event : batch) {
            if (!runId.equals(event.runId()) || event.sequence() != sequence + 1)
                throw new IllegalArgumentException("Invalid committed event sequence");
            if (event.graphReference().isPresent()) bindReference(event.graphReference());
            boolean dropped = events.size() == capacity;
            if (dropped) {
                events.removeFirst();
                historyDrops++;
            }
            events.addLast(event);
            sequence = event.sequence();
            hub.published(event, dropped);
            if (!terminal) for (var subscriber : List.copyOf(subscribers)) subscriber.offer(event);
            if (event.kind() == RunEvent.Kind.RUN_STATE
                    && RunState.valueOf(event.state()).terminal()) {
                terminal = true;
                for (var subscriber : List.copyOf(subscribers)) subscriber.end();
            }
        }
    }

    synchronized EventSnapshot snapshot() {
        return new EventSnapshot(
                runId,
                sequence,
                historyDrops,
                deliveryDrops.sum(),
                observerFailures.sum(),
                terminal,
                List.copyOf(events));
    }

    synchronized long sequence() {
        return sequence;
    }

    synchronized Values checkpoint() {
        return JournalCheckpoint.encode(snapshot(), graphReference);
    }

    synchronized void restore(Values checkpoint) {
        if (sequence != 0 || !events.isEmpty() || !subscribers.isEmpty() || terminal)
            throw new IllegalStateException("Journal restore requires a fresh journal");
        var image = JournalCheckpoint.decode(runId, checkpoint, capacity);
        if (graphReference.isPresent() && !graphReference.equals(image.reference()))
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
        var snapshot = image.snapshot();
        graphReference = image.reference();
        events.addAll(snapshot.events());
        sequence = snapshot.lastSequence();
        historyDrops = snapshot.droppedHistory();
        deliveryDrops.reset();
        observerFailures.reset();
        deliveryDrops.add(snapshot.droppedDeliveries());
        observerFailures.add(snapshot.observerFailures());
        terminal = snapshot.terminal();
    }

    synchronized EventSubscription observe(Consumer<RunEvent> observer) {
        var subscriber =
                hub.register(
                        runId,
                        observer,
                        deliveryDrops::add,
                        observerFailures::increment,
                        this::detached);
        subscribers.add(subscriber);
        for (var event : events) subscriber.offer(event);
        if (terminal) subscriber.end();
        return subscriber;
    }

    private synchronized void detached(EventHub.Mailbox subscriber) {
        subscribers.remove(subscriber);
    }
}
