package merak.graph;

import merak.internal.GraphTopology;
import merak.internal.InputAliases;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** 不含业务工厂、配置正文、参数、结果或运行计数的只读计划。 */
public final class GraphPlan {
    private static final com.fasterxml.jackson.databind.ObjectWriter JSON =
            new com.fasterxml.jackson.databind.ObjectMapper().writer();

    public enum BindingKind {
        OPAQUE,
        LEGACY,
        VERSIONED
    }

    public enum StrategyFactoryKind {
        COMPAT_INSTANCES,
        PER_RUN_NODE,
        DECLARED_PER_RUN_NODE
    }

    public record FanOutPlan(
            String templateHash,
            GraphReference reference,
            FanOutLimits limits,
            FanOutDefinition.FailurePolicy failurePolicy,
            boolean publishable,
            boolean replaySafe,
            @com.fasterxml.jackson.annotation.JsonInclude(
                            value = com.fasterxml.jackson.annotation.JsonInclude.Include.CUSTOM,
                            valueFilter = FanOutDefinition.DefaultResultMode.class)
                    FanOutDefinition.ResultMode resultMode) {
        public FanOutPlan(
                String templateHash,
                GraphReference reference,
                FanOutLimits limits,
                FanOutDefinition.FailurePolicy failurePolicy,
                boolean publishable,
                boolean replaySafe) {
            this(
                    templateHash,
                    reference,
                    limits,
                    failurePolicy,
                    publishable,
                    replaySafe,
                    FanOutDefinition.ResultMode.AGGREGATE);
        }
    }

    public record LoopPlan(
            String templateHash,
            GraphReference reference,
            LoopLimits limits,
            boolean publishable,
            boolean replaySafe) {}

    public record StrategyPlan(
            String implementation,
            String handlerVersion,
            StrategyFactoryKind factoryKind,
            String contextHash,
            merak.core.dag.StrategyControlDeclaration control) {
        public StrategyPlan(
                String implementation,
                String handlerVersion,
                StrategyFactoryKind factoryKind,
                String contextHash) {
            this(
                    implementation,
                    handlerVersion,
                    factoryKind,
                    contextHash,
                    merak.core.dag.StrategyControlDeclaration.defaults());
        }

        public StrategyPlan {
            Objects.requireNonNull(implementation, "implementation");
            Objects.requireNonNull(handlerVersion, "handlerVersion");
            Objects.requireNonNull(factoryKind, "factoryKind");
            Objects.requireNonNull(contextHash, "contextHash");
            Objects.requireNonNull(control, "control");
            if (implementation.isBlank()
                    || handlerVersion.length() > 256
                    || !contextHash.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("Invalid strategy metadata");
        }
    }

    public record TaskPlan(
            BindingKind binding,
            String type,
            String version,
            String configurationSchemaHash,
            TaskDescriptor.Effect effect,
            TaskDescriptor.Recovery recovery,
            String configurationHash,
            @com.fasterxml.jackson.annotation.JsonInclude(
                            value = com.fasterxml.jackson.annotation.JsonInclude.Include.CUSTOM,
                            valueFilter = TaskDescriptor.DefaultStopContract.class)
                    TaskDescriptor.StopContract stopContract) {
        public TaskPlan(
                BindingKind binding,
                String type,
                String version,
                String configurationSchemaHash,
                TaskDescriptor.Effect effect,
                TaskDescriptor.Recovery recovery,
                String configurationHash) {
            this(
                    binding,
                    type,
                    version,
                    configurationSchemaHash,
                    effect,
                    recovery,
                    configurationHash,
                    TaskDescriptor.StopContract.NONE);
        }

        public TaskPlan(
                BindingKind binding,
                String type,
                String version,
                String configurationSchemaHash,
                TaskDescriptor.Effect effect,
                TaskDescriptor.Recovery recovery) {
            this(binding, type, version, configurationSchemaHash, effect, recovery, "");
        }

        public TaskPlan {
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(version, "version");
            Objects.requireNonNull(configurationSchemaHash, "configurationSchemaHash");
            Objects.requireNonNull(effect, "effect");
            Objects.requireNonNull(recovery, "recovery");
            Objects.requireNonNull(configurationHash, "configurationHash");
            Objects.requireNonNull(stopContract, "stopContract");
        }

        static TaskPlan opaque() {
            return new TaskPlan(
                    BindingKind.OPAQUE,
                    "",
                    "",
                    "",
                    TaskDescriptor.Effect.UNKNOWN,
                    TaskDescriptor.Recovery.NONE);
        }

        static TaskPlan describe(java.util.function.Supplier<? extends merak.api.Task> factory) {
            if (!(factory instanceof TaskBinding bound)) return opaque();
            return bound.descriptor()
                    .map(
                            descriptor ->
                                    new TaskPlan(
                                            BindingKind.VERSIONED,
                                            bound.type(),
                                            descriptor.reference().version(),
                                            descriptor.configurationSchema().sha256(),
                                            descriptor.effect(),
                                            descriptor.recovery(),
                                            bound.configurationHash(),
                                            descriptor.stopContract()))
                    .orElseGet(
                            () ->
                                    new TaskPlan(
                                            BindingKind.LEGACY,
                                            bound.type(),
                                            "",
                                            "",
                                            TaskDescriptor.Effect.UNKNOWN,
                                            TaskDescriptor.Recovery.NONE));
        }
    }

    public record NodePlan(
            String id,
            int declarationIndex,
            List<String> dependencies,
            Map<Integer, String> integerInputs,
            int pipelineSize,
            List<TaskPlan> taskBindings,
            BindingPlan bindings,
            int executionFactoryCount,
            List<StrategyPlan> strategies,
            NodeExecutionPolicy.Plan executionPolicy,
            NodeControls controls,
            Map<String, FanOutPlan> fanOuts,
            Map<String, LoopPlan> loops) {
        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings,
                BindingPlan bindings,
                int executionFactoryCount,
                List<StrategyPlan> strategies,
                NodeExecutionPolicy.Plan executionPolicy,
                NodeControls controls,
                Map<String, FanOutPlan> fanOuts) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    bindings,
                    executionFactoryCount,
                    strategies,
                    executionPolicy,
                    controls,
                    fanOuts,
                    Map.of());
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings,
                BindingPlan bindings,
                int executionFactoryCount,
                List<StrategyPlan> strategies,
                NodeExecutionPolicy.Plan executionPolicy,
                NodeControls controls) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    bindings,
                    executionFactoryCount,
                    strategies,
                    executionPolicy,
                    controls,
                    Map.of());
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings,
                BindingPlan bindings,
                int executionFactoryCount,
                List<StrategyPlan> strategies,
                NodeExecutionPolicy.Plan executionPolicy) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    bindings,
                    executionFactoryCount,
                    strategies,
                    executionPolicy,
                    NodeControls.defaults());
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings,
                BindingPlan bindings,
                int executionFactoryCount,
                List<StrategyPlan> strategies) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    bindings,
                    executionFactoryCount,
                    strategies,
                    NodeExecutionPolicy.defaults().plan());
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings,
                BindingPlan bindings) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    bindings,
                    pipelineSize,
                    List.of());
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize,
                List<TaskPlan> taskBindings) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    taskBindings,
                    BindingPlan.of(NodeBindings.none()));
        }

        public NodePlan(
                String id,
                int declarationIndex,
                List<String> dependencies,
                Map<Integer, String> integerInputs,
                int pipelineSize) {
            this(
                    id,
                    declarationIndex,
                    dependencies,
                    integerInputs,
                    pipelineSize,
                    Collections.nCopies(pipelineSize, TaskPlan.opaque()));
        }

        public NodePlan {
            Objects.requireNonNull(id, "id");
            dependencies = List.copyOf(dependencies);
            integerInputs = Collections.unmodifiableMap(new LinkedHashMap<>(integerInputs));
            taskBindings = List.copyOf(taskBindings);
            strategies = List.copyOf(strategies);
            Objects.requireNonNull(bindings, "bindings");
            Objects.requireNonNull(executionPolicy, "executionPolicy");
            Objects.requireNonNull(controls, "controls");
            fanOuts =
                    Collections.unmodifiableMap(
                            new LinkedHashMap<>(new java.util.TreeMap<>(fanOuts)));
            loops =
                    Collections.unmodifiableMap(
                            new LinkedHashMap<>(new java.util.TreeMap<>(loops)));
            if (declarationIndex < 0
                    || pipelineSize < 1
                    || taskBindings.size() != pipelineSize
                    || executionFactoryCount < 1
                    || executionFactoryCount > pipelineSize
                    || strategies.size() > 1
                    || !strategies.isEmpty() && executionFactoryCount != 1)
                throw new IllegalArgumentException("Invalid node plan");
        }
    }

    public record BindingPlan(
            Map<String, ValueBinding> inputs,
            Map<String, ValueBinding> outputs,
            boolean projectsOutput,
            String inputSchemaHash,
            String outputSchemaHash) {
        public BindingPlan {
            inputs = NodeBindings.freeze(inputs);
            outputs = NodeBindings.freeze(outputs);
            Objects.requireNonNull(inputSchemaHash, "inputSchemaHash");
            Objects.requireNonNull(outputSchemaHash, "outputSchemaHash");
        }

        static BindingPlan of(NodeBindings bindings) {
            return new BindingPlan(
                    bindings.inputs(),
                    bindings.outputs(),
                    bindings.projectsOutput(),
                    bindings.inputSchema().map(ConfigurationSchema::sha256).orElse(""),
                    bindings.outputSchema().map(ConfigurationSchema::sha256).orElse(""));
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof BindingPlan plan
                    && new ArrayList<>(inputs.entrySet())
                            .equals(new ArrayList<>(plan.inputs.entrySet()))
                    && new ArrayList<>(outputs.entrySet())
                            .equals(new ArrayList<>(plan.outputs.entrySet()))
                    && projectsOutput == plan.projectsOutput
                    && inputSchemaHash.equals(plan.inputSchemaHash)
                    && outputSchemaHash.equals(plan.outputSchemaHash);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    new ArrayList<>(inputs.entrySet()),
                    new ArrayList<>(outputs.entrySet()),
                    projectsOutput,
                    inputSchemaHash,
                    outputSchemaHash);
        }
    }

    private final Map<String, NodePlan> nodes;
    private final List<NodePlan> declarationNodes;
    private final List<String> topologicalOrder, roots, sinks;
    private final Map<String, List<String>> successors;
    private final int edgeCount, taskCount, executionFactoryCount;
    private final Map<String, ValueBinding> outputMapping;
    private final boolean projectOutput;
    private final String inputSchemaHash;
    private final Map<String, String> evolutionPolicies;
    private final Map<String, EvolutionRegion> evolutionRegions;
    private final GraphReference graphReference;

    private record DefinitionHash(String handlerVersion, String value) {}

    private volatile DefinitionHash cachedDefinitionHash;
    private volatile String cachedMetadataHash;

    private GraphPlan(
            Map<String, NodePlan> nodes,
            GraphTopology.Analysis<String> topology,
            int edgeCount,
            int taskCount,
            Map<String, ValueBinding> outputMapping,
            boolean projectOutput,
            ConfigurationSchema inputSchema,
            Map<String, String> evolutionPolicies,
            Map<String, EvolutionRegion> evolutionRegions) {
        this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        declarationNodes = List.copyOf(nodes.values());
        this.topologicalOrder = topology.topologicalOrder();
        this.successors = topology.successors();
        roots =
                nodes.values().stream()
                        .filter(node -> node.dependencies().isEmpty())
                        .map(NodePlan::id)
                        .toList();
        sinks = nodes.keySet().stream().filter(id -> successors.get(id).isEmpty()).toList();
        this.edgeCount = edgeCount;
        this.taskCount = taskCount;
        executionFactoryCount =
                nodes.values().stream().mapToInt(NodePlan::executionFactoryCount).sum();
        this.outputMapping = NodeBindings.freeze(outputMapping);
        this.projectOutput = projectOutput;
        inputSchemaHash = inputSchema == null ? "" : inputSchema.sha256();
        this.evolutionPolicies =
                Collections.unmodifiableMap(new LinkedHashMap<>(evolutionPolicies));
        this.evolutionRegions =
                Collections.unmodifiableMap(
                        new LinkedHashMap<>(new java.util.TreeMap<>(evolutionRegions)));
        graphReference = null;
    }

    private GraphPlan(GraphPlan source, GraphReference reference) {
        nodes = source.nodes;
        topologicalOrder = source.topologicalOrder;
        roots = source.roots;
        sinks = source.sinks;
        declarationNodes = source.declarationNodes;
        successors = source.successors;
        edgeCount = source.edgeCount;
        taskCount = source.taskCount;
        executionFactoryCount = source.executionFactoryCount;
        outputMapping = source.outputMapping;
        projectOutput = source.projectOutput;
        inputSchemaHash = source.inputSchemaHash;
        evolutionPolicies = source.evolutionPolicies;
        evolutionRegions = source.evolutionRegions;
        graphReference = Objects.requireNonNull(reference, "reference");
        cachedDefinitionHash = source.cachedDefinitionHash;
    }

    GraphPlan withReference(GraphReference reference) {
        return new GraphPlan(this, reference);
    }

    static GraphPlan compile(
            Map<String, ActorAgentGraph.Node> definition,
            GraphLimits limits,
            Map<String, ValueBinding> outputMapping,
            boolean projectOutput,
            ConfigurationSchema inputSchema) {
        return compile(definition, limits, outputMapping, projectOutput, inputSchema, Map.of());
    }

    static GraphPlan compile(
            Map<String, ActorAgentGraph.Node> definition,
            GraphLimits limits,
            Map<String, ValueBinding> outputMapping,
            boolean projectOutput,
            ConfigurationSchema inputSchema,
            Map<String, EvolutionRegion> evolutionRegions) {
        if (definition.isEmpty()) throw new IllegalArgumentException("Graph must contain a node");
        if (definition.size() > limits.maxNodes())
            throw new GraphDefinitionException(
                    merak.api.GraphEvolutionException.Reason.LIMIT,
                    "/nodes",
                    "Graph node limit exceeded");
        Map<String, NodePlan> nodes = new LinkedHashMap<>();
        Map<String, String> evolutionPolicies = new LinkedHashMap<>();
        Map<String, List<String>> successors = new LinkedHashMap<>();
        definition.keySet().forEach(id -> successors.put(id, new ArrayList<>()));
        long edges = 0, tasks = 0, bindings = outputMapping.size();
        for (var binding : outputMapping.values())
            validateReference(binding.from(), definition, false);
        for (var node : definition.values()) {
            node.evolutionPolicy()
                    .ifPresent(policy -> evolutionPolicies.put(node.id(), policy.contractHash()));
            if (node.id().length() > limits.maxIdentifierLength())
                throw limit("Graph identifier limit exceeded");
            if (!node.dependencies().containsAll(node.controls().handledFailureInputs()))
                throw new IllegalArgumentException(
                        "Failure handling must name declared predecessors");
            for (var port : node.controls().ports().entrySet()) {
                if (port.getKey().length() > limits.maxIdentifierLength())
                    throw limit("Branch port identifier limit exceeded");
                var destination = definition.get(port.getValue());
                if (destination == null || !destination.dependencies().contains(node.id()))
                    throw new IllegalArgumentException(
                            "Branch destination must be a declared successor");
            }
            List<TaskPlan> described = new ArrayList<>();
            List<StrategyPlan> strategies = new ArrayList<>();
            for (var factory : node.pipeline()) {
                if (factory instanceof merak.internal.StrategyNodeBinding strategy) {
                    if (node.pipeline().size() != 1)
                        throw new IllegalArgumentException(
                                "Strategy binding requires a single execution factory");
                    described.addAll(strategy.taskPlans());
                    strategies.add(strategy.strategyPlan());
                } else described.add(TaskPlan.describe(factory));
            }
            edges += node.dependencies().size();
            tasks += described.size();
            bindings += (long) node.bindings().inputs().size() + node.bindings().outputs().size();
            for (var binding : node.bindings().inputs().values())
                validateReference(binding.from(), definition, false);
            for (var binding : node.bindings().outputs().values())
                validateReference(binding.from(), definition, true);
            if (edges > limits.maxEdges()) throw limit("Graph edge limit exceeded");
            if (tasks > limits.maxTasks() || described.size() > limits.maxTasksPerNode())
                throw limit("Graph task limit exceeded");
            for (String dependency : node.dependencies()) {
                if (!definition.containsKey(dependency))
                    throw new IllegalArgumentException("Unknown dependency: " + dependency);
                successors.get(dependency).add(node.id());
            }
            if (node.executionPolicy().retry().enabled()) {
                boolean reconciles =
                        node.pipeline().size() == 1
                                && node.pipeline().get(0) instanceof TaskBinding binding
                                && binding.resumesInFlight();
                for (var task : described)
                    if (task.binding() != BindingKind.VERSIONED
                            || task.effect() == TaskDescriptor.Effect.UNKNOWN
                            || task.effect() == TaskDescriptor.Effect.WRITE
                                    && task.recovery() != TaskDescriptor.Recovery.IDEMPOTENT
                                    && !(reconciles
                                            && task.recovery()
                                                    == TaskDescriptor.Recovery.RECONCILE))
                        throw new IllegalArgumentException(
                                "Automatic retry requires exact effects and idempotent or explicitly resumable writes");
                for (var strategy : strategies)
                    if (strategy.factoryKind() != StrategyFactoryKind.DECLARED_PER_RUN_NODE)
                        throw new IllegalArgumentException(
                                "Retry requires a declared per-attempt strategy factory");
                for (var expansion : node.fanOuts().values())
                    if (!expansion.graph().plan().replaySafe())
                        throw new IllegalArgumentException(
                                "Parent retry requires replay-safe effects throughout every child template");
                for (var loop : node.loops().values())
                    if (!loop.graph().plan().replaySafe())
                        throw new IllegalArgumentException(
                                "Parent retry requires replay-safe effects throughout every loop template");
            }
            Map<String, FanOutPlan> fanOuts = new LinkedHashMap<>();
            if (node.fanOuts().size() > limits.maxNodes())
                throw limit("Fan-out declaration limit exceeded");
            for (var expansion : node.fanOuts().values()) {
                if (expansion.name().length() > limits.maxIdentifierLength())
                    throw limit("Fan-out identifier limit exceeded");
                var template = expansion.graph().plan();
                fanOuts.put(
                        expansion.name(),
                        new FanOutPlan(
                                template.metadataHash(),
                                expansion.graph().graphReference().orElse(null),
                                expansion.limits(),
                                expansion.failurePolicy(),
                                template.publishable(),
                                template.replaySafe(),
                                expansion.resultMode()));
            }
            bindings += fanOuts.size();
            Map<String, LoopPlan> loops = new LinkedHashMap<>();
            if ((long) node.loops().size() + node.fanOuts().size() > limits.maxNodes())
                throw limit("Dynamic declaration limit exceeded");
            for (var loop : node.loops().values()) {
                if (loop.name().length() > limits.maxIdentifierLength())
                    throw limit("Loop identifier limit exceeded");
                var template = loop.graph().plan();
                loops.put(
                        loop.name(),
                        new LoopPlan(
                                template.metadataHash(),
                                loop.graph().graphReference().orElse(null),
                                loop.limits(),
                                template.publishable(),
                                template.replaySafe()));
            }
            bindings += loops.size();
            nodes.put(
                    node.id(),
                    new NodePlan(
                            node.id(),
                            nodes.size(),
                            List.copyOf(node.dependencies()),
                            InputAliases.indexes(node.dependencies()),
                            described.size(),
                            described,
                            BindingPlan.of(node.bindings()),
                            node.pipeline().size(),
                            strategies,
                            node.executionPolicy().plan(),
                            node.controls(),
                            fanOuts,
                            loops));
        }
        for (var node : definition.values())
            if (!node.controls().ports().isEmpty()
                    && !new java.util.HashSet<>(node.controls().ports().values())
                            .equals(new java.util.HashSet<>(successors.get(node.id()))))
                throw new IllegalArgumentException(
                        "Every successor of a branching node must have one declared port");
        for (var region : evolutionRegions.values()) bindings += 1L + region.members().size();
        if (bindings > limits.maxBindings()) throw limit("Graph binding limit exceeded");
        var topology = GraphTopology.analyze(successors);
        if (!topology.cycleEdges().isEmpty())
            throw new GraphDefinitionException(
                    merak.api.GraphEvolutionException.Reason.CYCLE,
                    "/nodes",
                    "Graph contains a cycle");
        validateRegions(definition, limits, evolutionRegions, successors);
        return new GraphPlan(
                nodes,
                topology,
                Math.toIntExact(edges),
                Math.toIntExact(tasks),
                outputMapping,
                projectOutput,
                inputSchema,
                evolutionPolicies,
                evolutionRegions);
    }

    private static void validateRegions(
            Map<String, ActorAgentGraph.Node> definition,
            GraphLimits limits,
            Map<String, EvolutionRegion> regions,
            Map<String, List<String>> successors) {
        if (regions.isEmpty()) return;
        long count = regions.size();
        var members = new java.util.HashSet<String>();
        var augmented = new LinkedHashMap<String, java.util.Set<String>>();
        successors.forEach(
                (id, values) -> augmented.put(id, new java.util.LinkedHashSet<>(values)));
        for (var entry : regions.entrySet()) {
            var region = entry.getValue();
            var source = definition.get(region.controller());
            if (!entry.getKey().equals(region.name())
                    || source == null
                    || source.evolutionPolicy().isEmpty()
                    || !source.evolutionPolicy()
                            .orElseThrow()
                            .modes()
                            .contains(merak.api.GraphEvolutionMode.PATCH_SCOPE))
                throw new IllegalArgumentException("Region controller requires patch authority");
            var holds = source.evolutionPolicy().orElseThrow().holdLimits();
            if (region.members().size() > holds.maxNodesPerHold()
                    || region.ttl().compareTo(holds.maxTtl()) > 0)
                throw limit("Region exceeds controller hold limits");
            count += region.members().size();
            if (count > limits.maxBindings()) throw limit("Evolution region limit exceeded");
            for (String id : region.members()) {
                if (!definition.containsKey(id) || !members.add(id))
                    throw new IllegalArgumentException("Region has unknown or overlapping members");
                augmented.get(region.controller()).add(id);
            }
        }
        var barrierEdges = new LinkedHashMap<String, List<String>>();
        augmented.forEach((id, values) -> barrierEdges.put(id, List.copyOf(values)));
        if (!GraphTopology.analyze(barrierEdges).cycleEdges().isEmpty())
            throw new IllegalArgumentException("Evolution barriers would deadlock the graph");
    }

    private static void validateReference(
            ValueReference reference,
            Map<String, ActorAgentGraph.Node> definition,
            boolean localAllowed) {
        if (reference.local() && !localAllowed)
            throw new IllegalArgumentException(
                    "Local reference is only valid in node output mapping");
        if (reference.external() && !definition.containsKey(reference.node()))
            throw new IllegalArgumentException("Unknown binding source node");
    }

    private static GraphDefinitionException limit(String message) {
        return new GraphDefinitionException(
                merak.api.GraphEvolutionException.Reason.LIMIT, "/nodes", message);
    }

    public Map<String, NodePlan> nodes() {
        return nodes;
    }

    public Map<String, String> evolutionPolicies() {
        return evolutionPolicies;
    }

    public Map<String, EvolutionRegion> evolutionRegions() {
        return evolutionRegions;
    }

    public List<String> topologicalOrder() {
        return topologicalOrder;
    }

    public Map<String, List<String>> successors() {
        return successors;
    }

    public List<String> roots() {
        return roots;
    }

    public List<String> sinks() {
        return sinks;
    }

    public int edgeCount() {
        return edgeCount;
    }

    public int taskCount() {
        return taskCount;
    }

    public int executionFactoryCount() {
        return executionFactoryCount;
    }

    public int schemaVersion() {
        return ActorAgentGraph.SCHEMA_VERSION;
    }

    public Map<String, ValueBinding> outputMapping() {
        return outputMapping;
    }

    public boolean projectsOutput() {
        return projectOutput;
    }

    public String inputSchemaHash() {
        return inputSchemaHash;
    }

    public java.util.Optional<GraphReference> graphReference() {
        return java.util.Optional.ofNullable(graphReference);
    }

    List<String> ancestors(String nodeId) {
        NodePlan node = nodes.get(nodeId);
        if (node == null) throw new IllegalArgumentException("Unknown node: " + nodeId);
        if (node.dependencies().isEmpty()) return List.of();
        if (node.dependencies().size() == 1
                && nodes.get(node.dependencies().get(0)).dependencies().isEmpty())
            return node.dependencies();
        var visited = new java.util.BitSet();
        var pending = new java.util.ArrayDeque<NodePlan>();
        pending.add(node);
        // 入队时去重；声明索引的位图直接产生合并顺序，不缓存传递闭包。
        while (!pending.isEmpty()) {
            List<String> dependencies = pending.remove().dependencies();
            for (int offset = 0; offset < dependencies.size(); offset++) {
                NodePlan dependency = nodes.get(dependencies.get(offset));
                if (!visited.get(dependency.declarationIndex())) {
                    visited.set(dependency.declarationIndex());
                    pending.add(dependency);
                }
            }
        }
        var result = new ArrayList<String>(visited.cardinality());
        for (int index = visited.nextSetBit(0); index >= 0; index = visited.nextSetBit(index + 1))
            result.add(declarationNodes.get(index).id());
        return Collections.unmodifiableList(result);
    }

    public String definitionHash(String handlerVersion) {
        TaskReference.requireName(handlerVersion, "handlerVersion");
        DefinitionHash cached = cachedDefinitionHash;
        if (cached != null && cached.handlerVersion().equals(handlerVersion)) return cached.value();
        if (!publishable())
            throw new IllegalArgumentException(
                    "Published graphs and child templates require exact task contracts and declared per-run strategy factories");
        Map<String, Object> identity = new LinkedHashMap<>();
        identity.put("definitionFormat", 1);
        identity.put("handlerVersion", handlerVersion);
        identity.put("plan", document(false));
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var stream =
                    new java.security.DigestOutputStream(
                            java.io.OutputStream.nullOutputStream(), digest)) {
                JSON.writeValue(stream, identity);
            }
            String hash = java.util.HexFormat.of().formatHex(digest.digest());
            cachedDefinitionHash = new DefinitionHash(handlerVersion, hash);
            return hash;
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private boolean publishable() {
        for (var node : nodes.values()) {
            for (var task : node.taskBindings())
                if (task.binding() != BindingKind.VERSIONED || task.configurationHash().isEmpty())
                    return false;
            for (var strategy : node.strategies())
                if (strategy.handlerVersion().isBlank()
                        || strategy.factoryKind() != StrategyFactoryKind.DECLARED_PER_RUN_NODE)
                    return false;
            for (var expansion : node.fanOuts().values())
                if (!expansion.publishable()) return false;
            for (var loop : node.loops().values()) if (!loop.publishable()) return false;
        }
        return true;
    }

    private boolean replaySafe() {
        for (var node : nodes.values()) {
            for (var task : node.taskBindings())
                if (task.binding() != BindingKind.VERSIONED
                        || task.effect() == TaskDescriptor.Effect.UNKNOWN
                        || task.effect() == TaskDescriptor.Effect.WRITE
                                && task.recovery() != TaskDescriptor.Recovery.IDEMPOTENT)
                    return false;
            for (var strategy : node.strategies())
                if (strategy.factoryKind() != StrategyFactoryKind.DECLARED_PER_RUN_NODE)
                    return false;
            for (var expansion : node.fanOuts().values()) if (!expansion.replaySafe()) return false;
            for (var loop : node.loops().values()) if (!loop.replaySafe()) return false;
        }
        return true;
    }

    private String metadataHash() {
        String cached = cachedMetadataHash;
        if (cached != null) return cached;
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var stream =
                    new java.security.DigestOutputStream(
                            java.io.OutputStream.nullOutputStream(), digest)) {
                JSON.writeValue(stream, document(false));
            }
            cached = java.util.HexFormat.of().formatHex(digest.digest());
            cachedMetadataHash = cached;
            return cached;
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    }

    /** 显式调用时导出元数据，不序列化图定义中的Supplier或Task。 */
    public String toJson() {
        try {
            return JSON.writeValueAsString(document(true));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Cannot export graph plan", failure);
        }
    }

    private Map<String, Object> document(boolean includeReference) {
        Map<String, Object> document = new LinkedHashMap<>();
        boolean stopContracts =
                declarationNodes.stream()
                        .flatMap(node -> node.taskBindings().stream())
                        .anyMatch(task -> task.stopContract() != TaskDescriptor.StopContract.NONE);
        boolean singleChild =
                declarationNodes.stream()
                        .flatMap(node -> node.fanOuts().values().stream())
                        .anyMatch(
                                fanOut ->
                                        fanOut.resultMode()
                                                != FanOutDefinition.ResultMode.AGGREGATE);
        document.put(
                "formatVersion",
                singleChild
                        ? 14
                        : stopContracts
                                ? 13
                                : !evolutionRegions.isEmpty()
                                        ? 12
                                        : evolutionPolicies.isEmpty() ? 10 : 11);
        document.put("schemaVersion", schemaVersion());
        document.put("nodes", declarationNodes);
        if (!evolutionPolicies.isEmpty()) document.put("evolutionPolicies", evolutionPolicies);
        if (!evolutionRegions.isEmpty())
            document.put(
                    "evolutionRegions",
                    evolutionRegions.values().stream().map(EvolutionRegion::planData).toList());
        document.put("topologicalOrder", topologicalOrder);
        document.put("roots", roots);
        document.put("sinks", sinks);
        document.put("successors", successors);
        document.put("edgeCount", edgeCount);
        document.put("taskCount", taskCount);
        document.put("executionFactoryCount", executionFactoryCount);
        document.put("projectsOutput", projectOutput);
        document.put("outputMapping", outputMapping);
        document.put("inputSchemaHash", inputSchemaHash);
        if (includeReference) document.put("graphReference", graphReference);
        return document;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof GraphPlan plan
                && nodes.equals(plan.nodes)
                && topologicalOrder.equals(plan.topologicalOrder)
                && successors.equals(plan.successors)
                && new ArrayList<>(outputMapping.entrySet())
                        .equals(new ArrayList<>(plan.outputMapping.entrySet()))
                && projectOutput == plan.projectOutput
                && inputSchemaHash.equals(plan.inputSchemaHash)
                && evolutionPolicies.equals(plan.evolutionPolicies)
                && Objects.equals(graphReference, plan.graphReference);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                nodes,
                topologicalOrder,
                successors,
                new ArrayList<>(outputMapping.entrySet()),
                projectOutput,
                inputSchemaHash,
                graphReference,
                evolutionPolicies);
    }

    /** 只比较结构，忽略任务绑定；不能据此判定业务等价。 */
    public boolean sameStructure(GraphPlan other) {
        if (other == null
                || nodes.size() != other.nodes.size()
                || !topologicalOrder.equals(other.topologicalOrder)) return false;
        for (var node : nodes.values()) {
            var compared = other.nodes.get(node.id());
            if (compared == null
                    || node.declarationIndex() != compared.declarationIndex()
                    || !node.dependencies().equals(compared.dependencies())
                    || !node.integerInputs().equals(compared.integerInputs())
                    || node.pipelineSize() != compared.pipelineSize()) return false;
        }
        return true;
    }

    @Override
    public String toString() {
        return "GraphPlan{nodes="
                + nodes.size()
                + ", edges="
                + edgeCount
                + ", tasks="
                + taskCount
                + '}';
    }
}
