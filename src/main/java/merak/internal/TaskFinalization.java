package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;

/** 有界存储执行面计算候选，原owner在发布终态前接纳；没有独立调度或存储状态。 */
final class TaskFinalization {
    private TaskFinalization() {}

    static List<TaskBinding> bindings(ActorAgentGraph graph) {
        return bindings(List.of(graph));
    }

    static List<TaskBinding> bindings(Collection<ActorAgentGraph> graphs) {
        var bindings = new ArrayList<TaskBinding>();
        var seenBindings = Collections.newSetFromMap(new IdentityHashMap<TaskBinding, Boolean>());
        var seen = Collections.newSetFromMap(new IdentityHashMap<ActorAgentGraph, Boolean>());
        var pending = new ArrayDeque<>(graphs);
        while (!pending.isEmpty()) {
            var current = pending.remove();
            if (!seen.add(current)) continue;
            for (var node : current.nodes().values()) {
                for (var factory : node.pipeline())
                    if (factory instanceof TaskBinding binding
                            && binding.finalizesCheckpoint()
                            && seenBindings.add(binding)) bindings.add(binding);
                node.fanOuts().values().forEach(child -> pending.add(child.graph()));
                node.loops().values().forEach(child -> pending.add(child.graph()));
            }
        }
        return List.copyOf(bindings);
    }

    static Map<String, Values> compute(
            List<TaskBinding> bindings, TaskCheckpointView view, RunState state, int maxBytes) {
        try {
            if (!state.terminal())
                throw new IllegalArgumentException("Task finalization requires a terminal run");
            var updates = new LinkedHashMap<String, Values>();
            var claimed = new HashSet<String>();
            for (var binding : bindings) {
                var candidate = Objects.requireNonNull(binding.finalizeCheckpoint(view, state));
                if (candidate.size() > view.taskStates().size())
                    throw new IllegalArgumentException("Task finalization state limit exceeded");
                for (var entry : candidate.entrySet()) {
                    TaskStates.key(entry.getKey());
                    var before = view.taskStates().get(entry.getKey());
                    if (before == null
                            || before.revision() == Long.MAX_VALUE
                            || !claimed.add(entry.getKey()))
                        throw new IllegalArgumentException("Invalid task finalization key");
                    var next = JsonConfiguration.freeze(entry.getValue());
                    ExpansionValues.bytes(next.asMap(), maxBytes);
                    if (!next.equals(before.data())) updates.put(entry.getKey(), next);
                }
            }
            return Collections.unmodifiableMap(updates);
        } catch (RuntimeException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}
