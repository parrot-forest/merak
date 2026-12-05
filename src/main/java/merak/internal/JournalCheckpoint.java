package merak.internal;

import merak.api.*;
import merak.graph.GraphReference;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 事件历史的纯数据镜像；订阅、回调及线程不进入checkpoint。 */
final class JournalCheckpoint {
    record Image(EventSnapshot snapshot, Optional<GraphReference> reference) {}

    private JournalCheckpoint() {}

    static Values encode(EventSnapshot snapshot, Optional<GraphReference> reference) {
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "runId",
                        snapshot.runId().toString(),
                        "sequence",
                        snapshot.lastSequence(),
                        "historyDrops",
                        snapshot.droppedHistory(),
                        "deliveryDrops",
                        snapshot.droppedDeliveries(),
                        "observerFailures",
                        snapshot.observerFailures(),
                        "terminal",
                        snapshot.terminal(),
                        "reference",
                        reference.map(CheckpointValues::reference).stream().toList(),
                        "events",
                        snapshot.events().stream().map(JournalCheckpoint::event).toList()));
    }

    static Map<String, Object> event(RunEvent event) {
        return Map.of(
                "sequence",
                event.sequence(),
                "revision",
                event.revision(),
                "kind",
                event.kind().name(),
                "node",
                event.node().map(CheckpointValues::node).stream().toList(),
                "attempt",
                event.attempt().map(CheckpointValues::attempt).stream().toList(),
                "state",
                event.state(),
                "rejection",
                event.rejection().map(Enum::name).stream().toList(),
                "reference",
                event.graphReference().map(CheckpointValues::reference).stream().toList(),
                "taskEvent",
                event
                        .taskEvent()
                        .map(
                                value ->
                                        Map.of(
                                                "namespace",
                                                value.namespace(),
                                                "type",
                                                value.type(),
                                                "metadata",
                                                value.metadata().asMap()))
                        .stream()
                        .toList());
    }

    static Image decode(UUID runId, Values checkpoint, int capacity) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            fields(
                    data,
                    "formatVersion",
                    "runId",
                    "sequence",
                    "historyDrops",
                    "deliveryDrops",
                    "observerFailures",
                    "terminal",
                    "reference",
                    "events");
            if (number(data, "formatVersion") != 1)
                throw invalid(InvalidCheckpointException.Reason.DATA);
            if (!runId.toString().equals(text(data, "runId")))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var reference = optional(data, "reference", CheckpointValues::reference);
            var rows = list(data, "events");
            if (rows.size() > capacity) throw invalid(InvalidCheckpointException.Reason.LIMIT);
            var events = new ArrayList<RunEvent>();
            long previous = number(data, "historyDrops"), previousRevision = 0;
            boolean referenceSeen = false;
            for (var raw : rows) {
                var row = object(raw);
                fields(
                        row,
                        "sequence",
                        "revision",
                        "kind",
                        "node",
                        "attempt",
                        "state",
                        "rejection",
                        "reference",
                        "taskEvent");
                var task =
                        optional(
                                row,
                                "taskEvent",
                                value -> {
                                    var metadata = object(value);
                                    fields(metadata, "namespace", "type", "metadata");
                                    return new TaskEvent(
                                            text(metadata, "namespace"),
                                            text(metadata, "type"),
                                            object(get(metadata, "metadata")));
                                });
                var event =
                        new RunEvent(
                                runId,
                                number(row, "sequence"),
                                number(row, "revision"),
                                RunEvent.Kind.valueOf(text(row, "kind")),
                                optional(row, "node", CheckpointValues::node),
                                optional(row, "attempt", CheckpointValues::attempt),
                                text(row, "state"),
                                optional(
                                        row,
                                        "rejection",
                                        value -> CompletionRejection.valueOf((String) value)),
                                optional(row, "reference", CheckpointValues::reference),
                                task);
                if (previous == Long.MAX_VALUE
                        || event.sequence() != previous + 1
                        || event.revision() < previousRevision
                        || event.graphReference().isPresent()
                                && !event.graphReference().equals(reference)
                        || referenceSeen && event.graphReference().isEmpty())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                referenceSeen |= event.graphReference().isPresent();
                event.node()
                        .ifPresent(
                                node -> {
                                    if (!node.runId().equals(runId))
                                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                                });
                event.attempt()
                        .ifPresent(
                                attempt -> {
                                    if (!event.node().equals(Optional.of(attempt.node())))
                                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                                });
                switch (event.kind()) {
                    case RUN_STATE -> {
                        RunState.valueOf(event.state());
                        if (event.node().isPresent()
                                || event.attempt().isPresent()
                                || event.rejection().isPresent())
                            throw invalid(InvalidCheckpointException.Reason.STATE);
                    }
                    case NODE_STATE -> {
                        NodeState.valueOf(event.state());
                        if (event.node().isEmpty() || event.rejection().isPresent())
                            throw invalid(InvalidCheckpointException.Reason.STATE);
                    }
                    case COMPLETION_REJECTED -> {
                        if (event.node().isPresent()
                                || event.attempt().isPresent()
                                || event.rejection().isEmpty()
                                || !event.state().isEmpty())
                            throw invalid(InvalidCheckpointException.Reason.STATE);
                    }
                    case TASK_EVENT -> {
                        if (event.rejection().isPresent()
                                || !event.state().equals(task.orElseThrow().type()))
                            throw invalid(InvalidCheckpointException.Reason.STATE);
                    }
                }
                previous = event.sequence();
                previousRevision = event.revision();
                events.add(event);
            }
            var snapshot =
                    new EventSnapshot(
                            runId,
                            number(data, "sequence"),
                            number(data, "historyDrops"),
                            number(data, "deliveryDrops"),
                            number(data, "observerFailures"),
                            flag(data, "terminal"),
                            events);
            if (snapshot.lastSequence() != previous
                    || !snapshot.terminal()
                            && events.stream()
                                    .anyMatch(
                                            event ->
                                                    event.kind() == RunEvent.Kind.RUN_STATE
                                                            && RunState.valueOf(event.state())
                                                                    .terminal()))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            return new Image(snapshot, reference);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | NullPointerException
                | ClassCastException
                | NoSuchElementException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private static <T> Optional<T> optional(
            Values data, String key, java.util.function.Function<Object, T> decoder) {
        var values = list(data, key);
        if (values.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        return values.isEmpty() ? Optional.empty() : Optional.of(decoder.apply(values.get(0)));
    }
}
