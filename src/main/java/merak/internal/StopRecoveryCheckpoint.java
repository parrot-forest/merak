package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 本地栈退出证明和仍需SDK对账的确切任务定位，不持有工厂或运行回调。 */
final class StopRecoveryCheckpoint {
    record Binding(
            int pipelineIndex,
            TaskReference reference,
            String configurationHash,
            boolean executionFence) {
        Binding(int pipelineIndex, TaskReference reference, String configurationHash) {
            this(pipelineIndex, reference, configurationHash, false);
        }

        Binding {
            Objects.requireNonNull(reference);
            if (pipelineIndex < 0
                    || configurationHash == null
                    || !configurationHash.matches("[a-f0-9]{64}"))
                throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    record Target(
            AttemptIdentity attempt,
            String dispatchState,
            Values local,
            List<Binding> bindings,
            boolean executionFence) {
        Target(
                AttemptIdentity attempt,
                String dispatchState,
                Values local,
                List<Binding> bindings) {
            this(attempt, dispatchState, local, bindings, false);
        }

        Target {
            Objects.requireNonNull(attempt);
            DispatchGate.State.valueOf(dispatchState);
            local = JsonConfiguration.freeze(local);
            bindings = List.copyOf(bindings);
            var pending = pendingIndexes(local, executionFence);
            var indexes = new HashSet<Integer>();
            for (var binding : bindings)
                if (!indexes.add(binding.pipelineIndex()))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            if (executionFence) {
                if (!executionRecoverable(bindings) || localExited(local))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                for (int i = 0; i < bindings.size(); i++)
                    if (!indexes.contains(i))
                        throw invalid(InvalidCheckpointException.Reason.STATE);
                if (!indexes.containsAll(pending))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            } else if (pending.isEmpty() || !indexes.equals(pending))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (dispatchState.equals("ISSUED") || dispatchState.equals("REVOKED"))
                throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    private StopRecoveryCheckpoint() {}

    static List<Binding> bindings(ActorAgentGraph.Node node) {
        var result = new ArrayList<Binding>();
        boolean execution =
                node.pipeline().stream()
                        .allMatch(
                                factory ->
                                        factory instanceof TaskBinding binding
                                                && binding.recoversExecutionStop());
        for (int i = 0; i < node.pipeline().size(); i++)
            if (node.pipeline().get(i) instanceof TaskBinding binding
                    && binding.recoversStop()
                    && binding.descriptor().isPresent())
                result.add(
                        new Binding(
                                i,
                                binding.descriptor().orElseThrow().reference(),
                                binding.configurationHash(),
                                execution));
        return List.copyOf(result);
    }

    static boolean executionRecoverable(List<Binding> bindings) {
        return !bindings.isEmpty() && bindings.stream().allMatch(Binding::executionFence);
    }

    static Target capture(DispatchGate.Lease lease, List<Binding> available) {
        var snapshot = lease.effectsCheckpoint();
        var local = snapshot.local();
        boolean execution = !localExited(local) && executionRecoverable(available);
        var needed = pendingIndexes(local, execution);
        return new Target(
                lease.attempt(),
                snapshot.state().name(),
                local,
                execution
                        ? available
                        : available.stream()
                                .filter(binding -> needed.contains(binding.pipelineIndex()))
                                .toList(),
                execution);
    }

    static boolean localExited(Values local) {
        return flag(local, "ended")
                && flag(local, "actorStopped")
                && number(local, "workers") == 0
                && number(local, "unprovenWrites") == 0;
    }

    private static Set<Integer> pendingIndexes(Values local, boolean execution) {
        fields(
                local,
                "ended",
                "actorStopped",
                "workers",
                "unprovenWrites",
                "completedWrite",
                "operations");
        flag(local, "ended");
        flag(local, "actorStopped");
        count(local, "workers");
        count(local, "unprovenWrites");
        if (!execution && !localExited(local) || flag(local, "completedWrite"))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        var result = new LinkedHashSet<Integer>();
        for (var value : list(local, "operations")) {
            var operation = object(value);
            fields(operation, "pipelineIndex", "write", "completed", "cancellationAcknowledged");
            int index = count(operation, "pipelineIndex");
            boolean write = flag(operation, "write"),
                    completed = flag(operation, "completed"),
                    acknowledged = flag(operation, "cancellationAcknowledged");
            if (acknowledged && !completed || write && completed && !acknowledged)
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (!completed || write && !acknowledged) result.add(index);
        }
        return result;
    }

    static Values encode(Target target) {
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "attempt",
                                attempt(target.attempt()),
                                "dispatchState",
                                target.dispatchState(),
                                "local",
                                target.local().asMap(),
                                "bindings",
                                target.bindings().stream()
                                        .map(StopRecoveryCheckpoint::binding)
                                        .toList()));
        if (target.executionFence() || executionRecoverable(target.bindings())) {
            data.put("formatVersion", 2);
            data.put("executionFence", target.executionFence());
        }
        return JsonConfiguration.freeze(Values.copyOf(data));
    }

    static Map<String, Object> binding(Binding binding) {
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "pipelineIndex",
                                binding.pipelineIndex(),
                                "task",
                                Map.of(
                                        "type",
                                        binding.reference().type(),
                                        "version",
                                        binding.reference().version()),
                                "configurationHash",
                                binding.configurationHash()));
        if (binding.executionFence()) data.put("executionFence", true);
        return data;
    }

    static Binding binding(Object raw, boolean execution) {
        var row = object(raw);
        var base = new LinkedHashMap<>(row.asMap());
        if (execution) base.remove("executionFence");
        fields(Values.copyOf(base), "pipelineIndex", "task", "configurationHash");
        var task = object(get(row, "task"));
        fields(task, "type", "version");
        boolean full = row.get("executionFence").isPresent();
        if (full && !flag(row, "executionFence"))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return new Binding(
                count(row, "pipelineIndex"),
                new TaskReference(text(task, "type"), text(task, "version")),
                text(row, "configurationHash"),
                full);
    }

    static Target decode(Object raw) {
        var row = object(raw);
        boolean modern = row.get("formatVersion").isPresent();
        if (modern) {
            fields(
                    row,
                    "formatVersion",
                    "attempt",
                    "dispatchState",
                    "local",
                    "bindings",
                    "executionFence");
            if (number(row, "formatVersion") != 2)
                throw invalid(InvalidCheckpointException.Reason.DATA);
        } else fields(row, "attempt", "dispatchState", "local", "bindings");
        var bindings = new ArrayList<Binding>();
        for (var value : list(row, "bindings")) {
            bindings.add(binding(value, modern));
        }
        var target =
                new Target(
                        attempt(get(row, "attempt")),
                        text(row, "dispatchState"),
                        object(get(row, "local")),
                        bindings,
                        modern && flag(row, "executionFence"));
        if (modern != (target.executionFence() || executionRecoverable(bindings)))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return target;
    }

    static TaskBinding resolve(ActorAgentGraph.Node node, Binding saved) {
        if (saved.pipelineIndex() >= node.pipeline().size()
                || !(node.pipeline().get(saved.pipelineIndex()) instanceof TaskBinding binding)
                || !binding.recoversStop()
                || !binding.descriptor().orElseThrow().reference().equals(saved.reference())
                || !binding.configurationHash().equals(saved.configurationHash())
                || saved.executionFence() && !executionRecoverable(bindings(node)))
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        return (TaskBinding) node.pipeline().get(saved.pipelineIndex());
    }

    static void validateBindings(ActorAgentGraph.Node node, Target target) {
        if (!HoldCheckpoint.stoppable(node)) throw invalid(InvalidCheckpointException.Reason.GRAPH);
        if (target.executionFence() && !target.bindings().equals(bindings(node)))
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        for (var saved : target.bindings()) {
            var binding = resolve(node, saved);
            boolean write =
                    binding.descriptor().orElseThrow().effect() == TaskDescriptor.Effect.WRITE;
            for (var value : list(target.local(), "operations")) {
                var operation = object(value);
                if (count(operation, "pipelineIndex") == saved.pipelineIndex()
                        && flag(operation, "write") != write)
                    throw invalid(InvalidCheckpointException.Reason.STATE);
            }
        }
    }

    static HoldCheckpoint.StopProof resolved(Target target, long ownerEpoch) {
        return new HoldCheckpoint.StopProof(
                target.attempt(),
                target.dispatchState(),
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                target.executionFence() ? 3 : 1,
                                "pending",
                                encode(target).asMap(),
                                "ownerEpoch",
                                ownerEpoch,
                                "resolution",
                                StopRecoveryStatus.STOPPED_NO_EFFECT.name())));
    }

    static boolean recovered(Values confirmation) {
        return confirmation.get("formatVersion").isPresent()
                && (number(confirmation, "formatVersion") == 1
                        || number(confirmation, "formatVersion") == 3);
    }

    static StopRecoveryRequest request(
            Target target,
            long epoch,
            int index,
            java.time.Instant expires,
            TaskCheckpointView view) {
        var execution =
                target.executionFence()
                        ? Optional.of(
                                new StopExecutionSnapshot(
                                        flag(target.local(), "ended"),
                                        flag(target.local(), "actorStopped"),
                                        count(target.local(), "workers"),
                                        count(target.local(), "unprovenWrites"),
                                        flag(target.local(), "completedWrite")))
                        : Optional.<StopExecutionSnapshot>empty();
        return new StopRecoveryRequest(target.attempt(), epoch, index, expires, view, execution);
    }

    static Target validateResolved(
            Values confirmation, AttemptIdentity source, String dispatchState) {
        fields(confirmation, "formatVersion", "pending", "ownerEpoch", "resolution");
        var target = decode(get(confirmation, "pending"));
        if (number(confirmation, "formatVersion") != (target.executionFence() ? 3 : 1)
                || number(confirmation, "ownerEpoch") <= source.ownerEpoch()
                || !text(confirmation, "resolution")
                        .equals(StopRecoveryStatus.STOPPED_NO_EFFECT.name())
                || !target.attempt().equals(source)
                || !target.dispatchState().equals(dispatchState))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return target;
    }
}
