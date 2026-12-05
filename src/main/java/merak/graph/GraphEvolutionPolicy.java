package merak.graph;

import merak.api.GraphEvolutionMode;
import merak.api.Values;
import java.util.*;

/** Explicit host capability snapshot. Compilation is pure and does not admit execution. */
public final class GraphEvolutionPolicy {
    public record Compiled(
            GraphDocument document,
            ActorAgentGraph graph,
            GraphBindingManifest manifest,
            GraphStructureCost cost) {
        public Compiled(
                GraphDocument document, ActorAgentGraph graph, GraphBindingManifest manifest) {
            this(document, graph, manifest, GraphStructureCost.measure(graph));
        }

        public Compiled {
            Objects.requireNonNull(document);
            Objects.requireNonNull(graph);
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(cost);
        }
    }

    public record CompiledPatch(
            GraphPatch patch,
            ActorAgentGraph graph,
            Set<String> replacedNodes,
            Set<String> touchedNodes,
            List<GraphBindingManifest.TaskContract> tasks,
            long nodeCost,
            long edgeCost,
            int templateDepth,
            GraphBindingManifest manifest) {
        public CompiledPatch(
                GraphPatch patch,
                ActorAgentGraph graph,
                Set<String> replacedNodes,
                Set<String> touchedNodes,
                List<GraphBindingManifest.TaskContract> tasks,
                long nodeCost,
                long edgeCost,
                int templateDepth) {
            this(
                    patch,
                    graph,
                    replacedNodes,
                    touchedNodes,
                    tasks,
                    nodeCost,
                    edgeCost,
                    templateDepth,
                    null);
        }

        public CompiledPatch(
                GraphPatch patch,
                ActorAgentGraph graph,
                Set<String> replacedNodes,
                Set<String> touchedNodes,
                List<GraphBindingManifest.TaskContract> tasks,
                long nodeCost,
                long edgeCost) {
            this(
                    patch,
                    graph,
                    replacedNodes,
                    touchedNodes,
                    tasks,
                    nodeCost,
                    edgeCost,
                    GraphStructureCost.measure(graph).templateDepth());
        }

        public CompiledPatch {
            Objects.requireNonNull(patch);
            Objects.requireNonNull(graph);
            replacedNodes = Set.copyOf(replacedNodes);
            touchedNodes = Set.copyOf(touchedNodes);
            tasks = List.copyOf(tasks);
            new GraphStructureCost(nodeCost, edgeCost, templateDepth);
        }

        public GraphStructureCost cost() {
            return new GraphStructureCost(nodeCost, edgeCost, templateDepth);
        }
    }

    private final TaskRegistry tasks;
    private final GraphRegistry graphs;
    private final Set<TaskReference> allowedTasks;
    private final Set<TaskReference> executableTasks;
    private final Set<GraphReference> allowedGraphs;
    private final Set<GraphEvolutionMode> modes;
    private final Set<TaskDescriptor.Effect> effects;
    private final GraphEvolutionLimits limits;
    private final GraphEvolutionHoldLimits holdLimits;
    private final String handlerVersion, hash;
    private final boolean nestedEvolution;
    private final boolean stopping;
    private final GraphEvolutionAuthorization authorization;
    private volatile Values capabilityData;

    private GraphEvolutionPolicy(Builder builder) {
        tasks = builder.tasks.snapshot();
        graphs = builder.graphs == null ? null : builder.graphs.snapshot();
        allowedTasks = Set.copyOf(builder.allowedTasks);
        allowedGraphs = Set.copyOf(builder.allowedGraphs);
        modes = Set.copyOf(builder.modes);
        effects = Set.copyOf(builder.effects);
        limits = builder.limits;
        handlerVersion = builder.handlerVersion;
        executableTasks =
                tasks.descriptors().stream()
                        .filter(
                                task ->
                                        allowedTasks.contains(task.reference())
                                                && task.effect() != TaskDescriptor.Effect.UNKNOWN
                                                && effects.contains(task.effect()))
                        .map(TaskDescriptor::reference)
                        .collect(java.util.stream.Collectors.toUnmodifiableSet());
        nestedEvolution = builder.nestedEvolution;
        stopping = builder.stopping;
        holdLimits = builder.holdLimits;
        authorization = builder.authorization;
        for (var task : allowedTasks)
            if (tasks.descriptors().stream()
                    .noneMatch(descriptor -> descriptor.reference().equals(task)))
                throw new IllegalArgumentException(
                        "Allowed evolution task is not registered at an exact version");
        for (var graph : allowedGraphs) {
            if (graphs == null)
                throw new IllegalArgumentException("Allowed graph requires a graph registry");
            graphs.resolve(graph);
        }
        var contract = new LinkedHashMap<String, Object>();
        contract.put("formatVersion", 1);
        contract.put("handlerVersion", handlerVersion);
        contract.put("nestedEvolution", nestedEvolution);
        contract.put("modes", modes.stream().map(Enum::name).sorted().toList());
        contract.put("effects", effects.stream().map(Enum::name).sorted().toList());
        contract.put(
                "tasks",
                tasks.descriptors().stream()
                        .filter(task -> allowedTasks.contains(task.reference()))
                        .sorted(
                                Comparator.comparing(
                                                (TaskDescriptor task) -> task.reference().type())
                                        .thenComparing(task -> task.reference().version()))
                        .map(
                                task -> {
                                    var row = new LinkedHashMap<String, Object>();
                                    row.put("type", task.reference().type());
                                    row.put("version", task.reference().version());
                                    row.put("schema", task.configurationSchema().sha256());
                                    row.put("effect", task.effect().name());
                                    row.put("recovery", task.recovery().name());
                                    if (task.stopContract() != TaskDescriptor.StopContract.NONE)
                                        row.put("stopContract", task.stopContract().name());
                                    tasks.composition(task.reference())
                                            .ifPresent(
                                                    composition ->
                                                            row.put(
                                                                    "compositionHash",
                                                                    TaskComposition.hash(
                                                                            composition)));
                                    return row;
                                })
                        .toList());
        contract.put(
                "graphs",
                allowedGraphs.stream()
                        .sorted(
                                Comparator.comparing(GraphReference::graphId)
                                        .thenComparing(GraphReference::graphVersion)
                                        .thenComparing(GraphReference::definitionHash)
                                        .thenComparing(GraphReference::handlerVersion))
                        .map(
                                graph ->
                                        graph.graphId()
                                                + ":"
                                                + graph.graphVersion()
                                                + ":"
                                                + graph.schemaVersion()
                                                + ":"
                                                + graph.definitionHash()
                                                + ":"
                                                + graph.handlerVersion())
                        .toList());
        contract.put(
                "limits",
                List.of(
                        limits.maxDocumentBytes(),
                        limits.maxNodesPerProposal(),
                        limits.maxEdgesPerProposal(),
                        limits.maxDepth(),
                        limits.maxOperationsPerRun(),
                        limits.maxTotalNodes(),
                        limits.maxTotalEdges(),
                        limits.maxTotalDocumentBytes(),
                        limits.maxSegments(),
                        limits.maxValidationAttempts()));
        if (modes.contains(GraphEvolutionMode.PATCH_SCOPE))
            contract.put(
                    "holdLimits",
                    List.of(
                            holdLimits.maxActivePerRun(),
                            holdLimits.maxTotalPerRun(),
                            holdLimits.maxNodesPerHold(),
                            holdLimits.maxTtl().toNanos()));
        if (stopping) contract.put("allowStopping", true);
        if (authorization != null) contract.put("authorization", authorization.contract().asMap());
        hash = merak.internal.JsonConfiguration.fingerprint(Values.copyOf(contract));
    }

    public static Builder builder(TaskRegistry tasks, String handlerVersion) {
        return new Builder(tasks, handlerVersion);
    }

    public GraphEvolutionLimits limits() {
        return limits;
    }

    public GraphEvolutionHoldLimits holdLimits() {
        return holdLimits;
    }

    public boolean allowsStopping() {
        return stopping;
    }

    public Set<GraphEvolutionMode> modes() {
        return modes;
    }

    public String contractHash() {
        return hash;
    }

    public String handlerVersion() {
        return handlerVersion;
    }

    public boolean allowsNestedEvolution() {
        return nestedEvolution;
    }

    public Optional<GraphEvolutionAuthorization> authorization() {
        return Optional.ofNullable(authorization);
    }

    /** 显式宿主副本；任务/图快照与所有静态能力和额度保持，授权合同重新进入hash。 */
    public GraphEvolutionPolicy withAuthorization(GraphEvolutionAuthorization selected) {
        var builder = copyBuilder(tasks);
        builder.authorization = Objects.requireNonNull(selected);
        return builder.build();
    }

    /** 显式增加宿主任务能力，保留原效果、模式、授权与全部限额；版本冲突拒绝。 */
    public GraphEvolutionPolicy withTaskCapabilities(TaskRegistry additions) {
        var snapshot = Objects.requireNonNull(additions).snapshot();
        var builder = copyBuilder(tasks.withVersionsFrom(snapshot));
        snapshot.descriptors().forEach(descriptor -> builder.allowTask(descriptor.reference()));
        return builder.build();
    }

    private Builder copyBuilder(TaskRegistry registry) {
        var builder = new Builder(registry, handlerVersion);
        builder.graphs = graphs;
        builder.allowedTasks.addAll(allowedTasks);
        builder.allowedGraphs.addAll(allowedGraphs);
        builder.modes = modes;
        builder.effects = effects;
        builder.limits = limits;
        builder.holdLimits = holdLimits;
        builder.nestedEvolution = nestedEvolution;
        builder.stopping = stopping;
        builder.authorization = authorization;
        return builder;
    }

    boolean allowsTask(TaskReference reference) {
        return executableTasks.contains(reference);
    }

    boolean allowsGraph(GraphReference reference) {
        return allowedGraphs.contains(reference);
    }

    /** 仅含允许能力和上限的只读数据，可交给规划器；不包含工厂、绑定配置或宿主闭包。 */
    public Values capabilities() {
        var cached = capabilityData;
        if (cached != null) return cached;
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var data = new LinkedHashMap<String, Object>();
        data.put("formatVersion", 1);
        data.put("policyHash", hash);
        data.put("handlerVersion", handlerVersion);
        data.put("modes", modes.stream().map(Enum::name).sorted().toList());
        data.put("nestedEvolution", nestedEvolution);
        data.put("allowStopping", stopping);
        if (authorization != null) data.put("authorization", authorization.contract().asMap());
        data.put(
                "tasks",
                tasks.descriptors().stream()
                        .filter(
                                task ->
                                        allowedTasks.contains(task.reference())
                                                && effects.contains(task.effect())
                                                && task.effect() != TaskDescriptor.Effect.UNKNOWN)
                        .sorted(
                                Comparator.comparing(
                                                (TaskDescriptor task) -> task.reference().type())
                                        .thenComparing(task -> task.reference().version()))
                        .map(
                                task -> {
                                    var row = new LinkedHashMap<String, Object>();
                                    row.put("type", task.reference().type());
                                    row.put("version", task.reference().version());
                                    try {
                                        row.put(
                                                "configurationSchema",
                                                json.readValue(
                                                        task.configurationSchema().json(),
                                                        Object.class));
                                    } catch (java.io.IOException impossible) {
                                        throw new IllegalStateException(impossible);
                                    }
                                    row.put(
                                            "configurationSchemaHash",
                                            task.configurationSchema().sha256());
                                    row.put("effect", task.effect().name());
                                    row.put("recovery", task.recovery().name());
                                    row.put("stopContract", task.stopContract().name());
                                    tasks.composition(task.reference())
                                            .ifPresent(
                                                    composition ->
                                                            row.put(
                                                                    "compositionHash",
                                                                    TaskComposition.hash(
                                                                            composition)));
                                    return row;
                                })
                        .toList());
        data.put(
                "graphs",
                allowedGraphs.stream()
                        .sorted(
                                Comparator.comparing(GraphReference::graphId)
                                        .thenComparing(GraphReference::graphVersion)
                                        .thenComparing(GraphReference::definitionHash)
                                        .thenComparing(GraphReference::handlerVersion))
                        .map(
                                graph -> {
                                    var row = new LinkedHashMap<String, Object>();
                                    row.put("graphId", graph.graphId());
                                    row.put("graphVersion", graph.graphVersion());
                                    row.put("schemaVersion", graph.schemaVersion());
                                    row.put("definitionHash", graph.definitionHash());
                                    row.put("handlerVersion", graph.handlerVersion());
                                    return row;
                                })
                        .toList());
        var bounds = new LinkedHashMap<String, Object>();
        bounds.put("maxDocumentBytes", limits.maxDocumentBytes());
        bounds.put("maxNodesPerProposal", limits.maxNodesPerProposal());
        bounds.put("maxEdgesPerProposal", limits.maxEdgesPerProposal());
        bounds.put("maxDepth", limits.maxDepth());
        bounds.put("maxOperationsPerRun", limits.maxOperationsPerRun());
        bounds.put("maxTotalNodes", limits.maxTotalNodes());
        bounds.put("maxTotalEdges", limits.maxTotalEdges());
        bounds.put("maxTotalDocumentBytes", limits.maxTotalDocumentBytes());
        bounds.put("maxSegments", limits.maxSegments());
        bounds.put("maxValidationAttempts", limits.maxValidationAttempts());
        data.put("limits", bounds);
        cached = merak.internal.JsonConfiguration.freeze(Values.copyOf(data));
        capabilityData = cached;
        return cached;
    }

    public Compiled compile(GraphDocument document, GraphEvolutionMode mode, boolean durable) {
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(mode, "mode");
        if (!modes.contains(mode))
            throw rejected(merak.api.GraphEvolutionException.Reason.DISABLED);
        if (document.documentBytes() > limits.maxDocumentBytes())
            throw rejected(merak.api.GraphEvolutionException.Reason.LIMIT);
        var graph = document.compile(tasks, limits.parserLimits(), graphs, this);
        var contracts =
                new TreeMap<TaskReference, GraphBindingManifest.TaskContract>(
                        Comparator.comparing(TaskReference::type)
                                .thenComparing(TaskReference::version));
        var references = new LinkedHashSet<GraphReference>();
        var counts = new long[3];
        validate(graph, durable, 1, new IdentityHashMap<>(), counts, contracts, references);
        return new Compiled(
                document,
                graph,
                new GraphBindingManifest(
                        document.contentHash(),
                        graph.plan().definitionHash(handlerVersion),
                        handlerVersion,
                        hash,
                        List.copyOf(contracts.values()),
                        List.copyOf(references)),
                new GraphStructureCost(counts[0], counts[1], Math.toIntExact(counts[2])));
    }

    public CompiledPatch compilePatch(GraphPatch patch, ActorAgentGraph base, boolean durable) {
        Objects.requireNonNull(patch);
        Objects.requireNonNull(base);
        if (!modes.contains(GraphEvolutionMode.PATCH_SCOPE))
            throw rejected(merak.api.GraphEvolutionException.Reason.DISABLED);
        if (patch.documentBytes() > limits.maxDocumentBytes()
                || patch.operationCount()
                        > limits.maxNodesPerProposal() + (long) limits.maxEdgesPerProposal())
            throw rejected(merak.api.GraphEvolutionException.Reason.LIMIT);
        var candidate =
                patch.compile(
                        base, new JsonGraphParser(tasks, limits.parserLimits(), graphs, this));
        var contracts =
                new TreeMap<TaskReference, GraphBindingManifest.TaskContract>(
                        Comparator.comparing(TaskReference::type)
                                .thenComparing(TaskReference::version));
        var retained =
                candidate.touchedNodes().stream()
                        .filter(
                                id ->
                                        !candidate.boundNodes().contains(id)
                                                && candidate.graph().nodes().containsKey(id))
                        .map(candidate.graph().nodes()::get)
                        .toList();
        var retainedCost = GraphStructureCost.measure(candidate.graph(), retained);
        long[] counts = {
            Math.addExact(
                    retainedCost.nodes(),
                    candidate.touchedNodes().stream()
                            .filter(id -> !candidate.graph().nodes().containsKey(id))
                            .count()),
            retainedCost.edges(),
            retainedCost.templateDepth()
        };
        var references = new LinkedHashSet<GraphReference>();
        validate(
                candidate.graph(),
                durable,
                1,
                new IdentityHashMap<>(),
                counts,
                contracts,
                references,
                candidate.graph().nodes().values().stream()
                        .filter(node -> candidate.boundNodes().contains(node.id()))
                        .toList());
        GraphBindingManifest manifest = null;
        try {
            manifest =
                    new GraphBindingManifest(
                            patch.contentHash(),
                            candidate.graph().plan().definitionHash(handlerVersion),
                            handlerVersion,
                            hash,
                            List.copyOf(contracts.values()),
                            List.copyOf(references));
        } catch (IllegalArgumentException unpublishable) {
            if (durable)
                throw rejected(merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
        }
        return new CompiledPatch(
                patch,
                candidate.graph(),
                candidate.replacedNodes(),
                candidate.touchedNodes(),
                List.copyOf(contracts.values()),
                counts[0],
                counts[1],
                Math.toIntExact(counts[2]),
                manifest);
    }

    private void validate(
            ActorAgentGraph graph,
            boolean durable,
            int depth,
            IdentityHashMap<ActorAgentGraph, Boolean> ancestors,
            long[] counts,
            Map<TaskReference, GraphBindingManifest.TaskContract> contracts,
            Set<GraphReference> references) {
        validate(
                graph,
                durable,
                depth,
                ancestors,
                counts,
                contracts,
                references,
                graph.nodes().values());
    }

    private void validate(
            ActorAgentGraph graph,
            boolean durable,
            int depth,
            IdentityHashMap<ActorAgentGraph, Boolean> ancestors,
            long[] counts,
            Map<TaskReference, GraphBindingManifest.TaskContract> contracts,
            Set<GraphReference> references,
            Collection<ActorAgentGraph.Node> selected) {
        validate(graph, durable, depth, ancestors, counts, contracts, references, selected, false);
    }

    private void validate(
            ActorAgentGraph graph,
            boolean durable,
            int depth,
            IdentityHashMap<ActorAgentGraph, Boolean> ancestors,
            long[] counts,
            Map<TaskReference, GraphBindingManifest.TaskContract> contracts,
            Set<GraphReference> references,
            Collection<ActorAgentGraph.Node> selected,
            boolean privateComposition) {
        if (depth > limits.maxDepth() || ancestors.put(graph, Boolean.TRUE) != null)
            throw rejected(merak.api.GraphEvolutionException.Reason.LIMIT);
        try {
            graph.graphReference()
                    .ifPresent(
                            reference -> {
                                if (!privateComposition && !allowedGraphs.contains(reference))
                                    throw rejected(
                                            merak.api.GraphEvolutionException.Reason
                                                    .FORBIDDEN_CAPABILITY);
                                references.add(reference);
                            });
            counts[0] += selected.size();
            counts[1] += selected.stream().mapToLong(node -> node.dependencies().size()).sum();
            counts[2] = Math.max(counts[2], depth);
            if (counts[0] > limits.maxNodesPerProposal()
                    || counts[1] > limits.maxEdgesPerProposal()
                    || counts[2] > limits.maxDepth())
                throw rejected(merak.api.GraphEvolutionException.Reason.LIMIT);
            for (var node : selected) {
                if (node.evolutionPolicy().isPresent()
                        && (privateComposition
                                || !nestedEvolution
                                || !node.evolutionPolicy()
                                        .orElseThrow()
                                        .contractHash()
                                        .equals(hash)))
                    throw rejected(merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                FanOutDefinition composition = null;
                for (var factory : node.pipeline()) {
                    if (!(factory instanceof TaskBinding binding) || binding.descriptor().isEmpty())
                        throw rejected(
                                merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                    var descriptor = binding.descriptor().orElseThrow();
                    if (descriptor.effect() == TaskDescriptor.Effect.UNKNOWN)
                        throw rejected(
                                merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                    if (!privateComposition) {
                        if (!allowedTasks.contains(descriptor.reference())
                                || !effects.contains(descriptor.effect()))
                            throw rejected(
                                    merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                        var host =
                                tasks.descriptors().stream()
                                        .filter(
                                                candidate ->
                                                        candidate
                                                                .reference()
                                                                .equals(descriptor.reference()))
                                        .findFirst()
                                        .orElseThrow();
                        if (!host.equals(descriptor)
                                || tasks.composition(descriptor.reference()).orElse(null)
                                        != binding.composition().orElse(null))
                            throw rejected(
                                    merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                    }
                    if (binding.composition().isPresent())
                        composition = binding.composition().orElseThrow();
                    if (durable && descriptor.recovery() == TaskDescriptor.Recovery.NONE)
                        throw rejected(
                                merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                    var contract =
                            new GraphBindingManifest.TaskContract(
                                    descriptor.reference(),
                                    descriptor.configurationSchema().sha256(),
                                    descriptor.effect(),
                                    descriptor.recovery(),
                                    descriptor.stopContract(),
                                    binding.compositionHash());
                    var previous = contracts.putIfAbsent(descriptor.reference(), contract);
                    if (previous != null && !previous.equals(contract))
                        throw rejected(
                                merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                }
                for (var definition : node.fanOuts().values())
                    validate(
                            definition.graph(),
                            durable,
                            depth + 1,
                            ancestors,
                            counts,
                            contracts,
                            references,
                            definition.graph().nodes().values(),
                            privateComposition || definition == composition);
                for (var definition : node.loops().values())
                    validate(
                            definition.graph(),
                            durable,
                            depth + 1,
                            ancestors,
                            counts,
                            contracts,
                            references,
                            definition.graph().nodes().values(),
                            privateComposition);
            }
        } finally {
            ancestors.remove(graph);
        }
    }

    private static merak.api.GraphEvolutionException rejected(
            merak.api.GraphEvolutionException.Reason reason) {
        return new merak.api.GraphEvolutionException(reason);
    }

    public static final class Builder {
        private final TaskRegistry tasks;
        private final String handlerVersion;
        private GraphRegistry graphs;
        private final Set<TaskReference> allowedTasks = new LinkedHashSet<>();
        private final Set<GraphReference> allowedGraphs = new LinkedHashSet<>();
        private Set<GraphEvolutionMode> modes = Set.of();
        private Set<TaskDescriptor.Effect> effects =
                Set.of(TaskDescriptor.Effect.PURE, TaskDescriptor.Effect.READ_ONLY);
        private GraphEvolutionLimits limits = GraphEvolutionLimits.defaults();
        private GraphEvolutionHoldLimits holdLimits = GraphEvolutionHoldLimits.defaults();
        private boolean nestedEvolution;
        private boolean stopping;
        private GraphEvolutionAuthorization authorization;

        private Builder(TaskRegistry tasks, String handlerVersion) {
            this.tasks = Objects.requireNonNull(tasks, "tasks");
            TaskReference.requireName(handlerVersion, "handlerVersion");
            this.handlerVersion = handlerVersion;
        }

        public Builder allowTask(TaskReference reference) {
            allowedTasks.add(Objects.requireNonNull(reference));
            return this;
        }

        public Builder graphs(GraphRegistry registry) {
            graphs = Objects.requireNonNull(registry);
            return this;
        }

        public Builder allowGraph(GraphReference reference) {
            allowedGraphs.add(Objects.requireNonNull(reference));
            return this;
        }

        public Builder modes(Set<GraphEvolutionMode> selected) {
            modes = Set.copyOf(selected);
            return this;
        }

        public Builder allowNestedEvolution(boolean enabled) {
            nestedEvolution = enabled;
            return this;
        }

        public Builder effects(Set<TaskDescriptor.Effect> selected) {
            effects = Set.copyOf(selected);
            if (effects.contains(TaskDescriptor.Effect.UNKNOWN))
                throw new IllegalArgumentException("Evolution requires declared task effects");
            return this;
        }

        public Builder limits(GraphEvolutionLimits selected) {
            limits = Objects.requireNonNull(selected);
            return this;
        }

        public Builder holdLimits(GraphEvolutionHoldLimits selected) {
            holdLimits = Objects.requireNonNull(selected);
            return this;
        }

        public Builder allowStopping(boolean selected) {
            stopping = selected;
            return this;
        }

        public Builder authorization(GraphEvolutionAuthorization policy) {
            authorization = Objects.requireNonNull(policy);
            return this;
        }

        public GraphEvolutionPolicy build() {
            return new GraphEvolutionPolicy(this);
        }
    }
}
