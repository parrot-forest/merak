package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;

final class DurableGraphValidation {
    private DurableGraphValidation() {}

    static void validate(UUID runId, MerakJob job, GraphRegistry graphs) {
        validate(runId, job, graphs, true);
    }

    static void restoreDefinition(UUID runId, MerakJob job, GraphRegistry graphs) {
        validate(runId, job, graphs, false);
    }

    private static void validate(UUID runId, MerakJob job, GraphRegistry graphs, boolean initial) {
        try {
            var graph = Objects.requireNonNull(job.graph());
            var reference = graph.graphReference().orElseThrow();
            var published = graphs.resolve(reference);
            if (!published.reference().equals(reference)
                    || !graph.plan()
                            .definitionHash(reference.handlerVersion())
                            .equals(reference.definitionHash())
                    || job.getExtData() != null) throw new IllegalArgumentException();
            ExpansionValues.freeze(job.parameters());
            BindingResolver.validateParameters(graph, job.parameters());
            var pending = new ArrayDeque<ActorAgentGraph>();
            var seen = Collections.newSetFromMap(new IdentityHashMap<ActorAgentGraph, Boolean>());
            pending.add(graph);
            while (!pending.isEmpty()) {
                var current = pending.remove();
                if (!seen.add(current)) continue;
                CheckpointValues.definitionHash(current);
                for (var node : current.plan().nodes().values())
                    for (var task : node.taskBindings()) {
                        if (task.binding() != GraphPlan.BindingKind.VERSIONED
                                || task.effect() == TaskDescriptor.Effect.UNKNOWN
                                || task.recovery() == TaskDescriptor.Recovery.NONE)
                            throw new IllegalArgumentException();
                    }
                for (var node : current.nodes().values()) {
                    node.fanOuts().values().forEach(child -> pending.add(child.graph()));
                    node.loops().values().forEach(child -> pending.add(child.graph()));
                }
            }
            if (initial)
                checkpoint(
                        job.graph(),
                        new TaskCheckpointView(
                                runId,
                                0,
                                false,
                                job.parameters(),
                                Map.of(),
                                Map.of(),
                                Map.of(),
                                java.util.Map.of()));
        } catch (RuntimeException failure) {
            throw new DurabilityException(runId, DurabilityException.Reason.PREFLIGHT);
        }
    }

    static void checkpoint(ActorAgentGraph graph, TaskCheckpointView view) {
        checkpoint(List.of(graph), view);
    }

    static void checkpoint(Collection<ActorAgentGraph> graphs, TaskCheckpointView view) {
        try {
            var pending = new ArrayDeque<>(graphs);
            var seen = Collections.newSetFromMap(new IdentityHashMap<ActorAgentGraph, Boolean>());
            while (!pending.isEmpty()) {
                var current = pending.remove();
                if (!seen.add(current)) continue;
                for (var node : current.nodes().values()) {
                    for (var factory : node.pipeline())
                        if (factory instanceof TaskBinding binding)
                            binding.validateCheckpoint(view);
                    node.fanOuts().values().forEach(child -> pending.add(child.graph()));
                    node.loops().values().forEach(child -> pending.add(child.graph()));
                }
            }
        } catch (RuntimeException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}
