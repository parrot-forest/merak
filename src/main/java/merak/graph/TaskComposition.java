package merak.graph;

import java.util.IdentityHashMap;

/** 组合能力的私有模板不能把弱效果/恢复声明伪装成强能力。仅检查冻结元数据。 */
final class TaskComposition {
    private TaskComposition() {}

    static String hash(FanOutDefinition composition) {
        var limits = composition.limits();
        var data = new java.util.LinkedHashMap<String, Object>();
        data.put("name", composition.name());
        data.put("definitionHash", composition.graph().plan().definitionHash("composition.1"));
        data.put(
                "graphReference",
                composition
                        .graph()
                        .graphReference()
                        .map(
                                reference ->
                                        java.util.List.of(
                                                reference.graphId(),
                                                reference.graphVersion(),
                                                reference.schemaVersion(),
                                                reference.definitionHash(),
                                                reference.handlerVersion()))
                        .orElse(java.util.List.of()));
        data.put(
                "limits",
                java.util.List.of(
                        limits.maxChildren(),
                        limits.maxNodes(),
                        limits.maxDepth(),
                        limits.maxConcurrency(),
                        limits.maxInputBytes(),
                        limits.maxOutputBytes()));
        data.put("failurePolicy", composition.failurePolicy().name());
        data.put("resultMode", composition.resultMode().name());
        return merak.internal.JsonConfiguration.fingerprint(merak.api.Values.copyOf(data));
    }

    static void validate(TaskDescriptor descriptor, FanOutDefinition composition) {
        if (descriptor.effect() == TaskDescriptor.Effect.UNKNOWN)
            throw new IllegalArgumentException("Composition requires declared effects");
        if (composition.resultMode() != FanOutDefinition.ResultMode.SINGLE_CHILD)
            throw new IllegalArgumentException(
                    "Composition requires explicit single-child results");
        validate(descriptor, composition.graph(), new IdentityHashMap<>(), 1);
    }

    private static void validate(
            TaskDescriptor owner,
            ActorAgentGraph graph,
            IdentityHashMap<ActorAgentGraph, Boolean> ancestors,
            int depth) {
        if (depth > 64 || ancestors.put(graph, Boolean.TRUE) != null)
            throw new IllegalArgumentException("Composition nesting limit exceeded");
        try {
            for (var node : graph.nodes().values()) {
                if (node.evolutionPolicy().isPresent())
                    throw new IllegalArgumentException(
                            "Private composition cannot grant graph evolution");
                for (var factory : node.pipeline()) {
                    if (!(factory instanceof TaskBinding binding) || binding.descriptor().isEmpty())
                        throw new IllegalArgumentException(
                                "Composition requires exact task versions");
                    var child = binding.descriptor().orElseThrow();
                    if ((owner.recovery() == TaskDescriptor.Recovery.REPLAY_SAFE
                                    || owner.recovery() == TaskDescriptor.Recovery.IDEMPOTENT)
                            && (child.recovery() == TaskDescriptor.Recovery.NONE
                                    || child.effect() == TaskDescriptor.Effect.WRITE
                                            && child.recovery()
                                                    != TaskDescriptor.Recovery.IDEMPOTENT))
                        throw new IllegalArgumentException("Composition overstates replay safety");
                    if (child.effect() == TaskDescriptor.Effect.UNKNOWN
                            || child.effect().ordinal() > owner.effect().ordinal())
                        throw new IllegalArgumentException(
                                "Composition overstates effect restrictions");
                    if (owner.stopContract() != TaskDescriptor.StopContract.NONE
                            && child.effect() == TaskDescriptor.Effect.WRITE
                            && child.stopContract() != owner.stopContract())
                        throw new IllegalArgumentException(
                                "Composition overstates no-effect cancellation");
                }
                node.fanOuts()
                        .values()
                        .forEach(child -> validate(owner, child.graph(), ancestors, depth + 1));
                node.loops()
                        .values()
                        .forEach(child -> validate(owner, child.graph(), ancestors, depth + 1));
            }
        } finally {
            ancestors.remove(graph);
        }
    }
}
