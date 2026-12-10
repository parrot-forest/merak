package merak.store;

import merak.api.*;
import merak.graph.TaskReference;
import java.util.*;

/** 终态owner状态的单键对账；图执行结果、控制状态及旧审计事件不可修改。 */
public record StateReconciliation(StoreCommit commit, String key, long expectedStateRevision) {
    public StateReconciliation {
        Objects.requireNonNull(commit);
        if (key == null
                || key.length() > 256
                || !key.matches("[A-Za-z0-9_.-]+")
                || expectedStateRevision < 1
                || expectedStateRevision == Long.MAX_VALUE
                || commit.expectedRevision() < 0
                || !commit.next().state().terminal()
                || commit.outbox().size() != 1
                || !commit.receivedEventIds().isEmpty()) throw invalid();
    }

    void validate(StoredRun previous) {
        try {
            var next = commit.next();
            if (!previous.state().terminal()
                    || previous.state() != next.state()
                    || previous.suspended() != next.suspended()
                    || !previous.codec().equals(new TaskReference("merak.owner", "2")))
                throw invalid();
            var before = object(previous.checkpoint().asMap().get("owner"));
            var after = object(next.checkpoint().asMap().get("owner"));
            if (!without(previous.checkpoint(), "owner").equals(without(next.checkpoint(), "owner"))
                    || !without(before, "taskStates", "journal")
                            .equals(without(after, "taskStates", "journal"))) throw invalid();
            var oldStates = object(before.asMap().get("taskStates"));
            var newStates = object(after.asMap().get("taskStates"));
            if (!oldStates.asMap().keySet().equals(newStates.asMap().keySet())
                    || !without(oldStates, key).equals(without(newStates, key))) throw invalid();
            var oldState = object(oldStates.asMap().get(key));
            var newState = object(newStates.asMap().get(key));
            if (!oldState.asMap().keySet().equals(Set.of("revision", "data"))
                    || !newState.asMap().keySet().equals(Set.of("revision", "data"))
                    || number(oldState, "revision") != expectedStateRevision
                    || number(newState, "revision") != expectedStateRevision + 1) throw invalid();
            object(oldState.asMap().get("data"));
            object(newState.asMap().get("data"));
            var oldJournal = object(before.asMap().get("journal"));
            var newJournal = object(after.asMap().get("journal"));
            if (!Boolean.TRUE.equals(oldJournal.asMap().get("terminal"))
                    || !without(oldJournal, "events", "sequence", "historyDrops")
                            .equals(without(newJournal, "events", "sequence", "historyDrops")))
                throw invalid();
            long sequence = Math.incrementExact(number(oldJournal, "sequence"));
            var event = commit.outbox().get(0);
            if (event.sequence() != sequence
                    || number(newJournal, "sequence") != sequence
                    || !event.type().equals("TASK_EVENT")) throw invalid();
            var metadata = event.metadata();
            if (!metadata.asMap()
                            .keySet()
                            .equals(
                                    Set.of(
                                            "sequence",
                                            "revision",
                                            "kind",
                                            "node",
                                            "attempt",
                                            "state",
                                            "rejection",
                                            "reference",
                                            "taskEvent"))
                    || !Objects.equals(
                            metadata.asMap().get("reference"), oldJournal.asMap().get("reference")))
                throw invalid();
            if (!metadata.require("kind", String.class).equals("TASK_EVENT")
                    || !metadata.require("state", String.class).equals("STATE_RECONCILED")
                    || number(metadata, "sequence") != sequence
                    || !metadata.require("node", List.class).isEmpty()
                    || !metadata.require("attempt", List.class).isEmpty()
                    || !metadata.require("rejection", List.class).isEmpty()) throw invalid();
            var tasks = metadata.require("taskEvent", List.class);
            if (tasks.size() != 1) throw invalid();
            var task = object(tasks.get(0));
            if (!task.asMap().keySet().equals(Set.of("namespace", "type", "metadata"))
                    || !task.require("namespace", String.class).equals("merak.state")
                    || !task.require("type", String.class).equals("STATE_RECONCILED")
                    || !object(task.asMap().get("metadata"))
                            .equals(
                                    Values.copyOf(
                                            Map.of(
                                                    "key",
                                                    key,
                                                    "revision",
                                                    expectedStateRevision + 1)))) throw invalid();
            List<?> oldEvents = oldJournal.require("events", List.class),
                    newEvents = newJournal.require("events", List.class);
            if (number(metadata, "revision")
                    != (oldEvents.isEmpty()
                            ? 0
                            : number(object(oldEvents.get(oldEvents.size() - 1)), "revision")))
                throw invalid();
            int dropped = oldEvents.size() + 1 - newEvents.size();
            if (dropped < 0
                    || dropped > 1
                    || newEvents.isEmpty()
                    || number(newJournal, "historyDrops")
                            != Math.addExact(number(oldJournal, "historyDrops"), dropped))
                throw invalid();
            var expected = new ArrayList<Object>(oldEvents.subList(dropped, oldEvents.size()));
            expected.add(metadata.asMap());
            if (!expected.equals(newEvents)) throw invalid();
        } catch (RuntimeException failure) {
            throw invalid();
        }
    }

    private static Values object(Object raw) {
        if (!(raw instanceof Map<?, ?> map)) throw invalid();
        var values = new LinkedHashMap<String, Object>();
        for (var entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String name)) throw invalid();
            values.put(name, entry.getValue());
        }
        return Values.copyOf(values);
    }

    private static Map<String, Object> without(Values data, String... keys) {
        var copy = new LinkedHashMap<>(data.asMap());
        for (var key : keys) copy.remove(key);
        return copy;
    }

    private static long number(Values data, String key) {
        var value = data.asMap().get(key);
        if (value instanceof Integer || value instanceof Long) return ((Number) value).longValue();
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid terminal state reconciliation");
    }
}
