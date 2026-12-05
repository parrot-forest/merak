package merak.graph;

import merak.api.Task;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Immutable validated DAG. Node identifiers may be sparse and multiple roots/sinks are supported. */
public final class ActorAgentGraph {
    public static final int SCHEMA_VERSION = 1;
    private final Map<String, Node> nodes;
    private final GraphPlan plan;
    private final Map<String, ValueBinding> outputMapping;
    private final boolean projectOutput;
    private final ConfigurationSchema inputSchema;
    private final GraphLimits limits;
    private final Map<String, EvolutionRegion> evolutionRegions;

    private ActorAgentGraph(Builder builder) {
        nodes = Collections.unmodifiableMap(new LinkedHashMap<>(builder.nodes));
        outputMapping = NodeBindings.freeze(builder.outputMapping);
        projectOutput = builder.projectOutput;
        inputSchema = builder.inputSchema;
        limits = builder.limits;
        evolutionRegions =
                Collections.unmodifiableMap(new LinkedHashMap<>(builder.evolutionRegions));
        plan =
                GraphPlan.compile(
                        nodes,
                        builder.limits,
                        outputMapping,
                        projectOutput,
                        inputSchema,
                        evolutionRegions);
    }

    private ActorAgentGraph(ActorAgentGraph source, GraphReference reference) {
        nodes = source.nodes;
        outputMapping = source.outputMapping;
        projectOutput = source.projectOutput;
        inputSchema = source.inputSchema;
        limits = source.limits;
        evolutionRegions = source.evolutionRegions;
        plan = source.plan.withReference(reference);
    }

    ActorAgentGraph withReference(GraphReference reference) {
        return new ActorAgentGraph(this, reference);
    }

    void validateLimits(GraphLimits limits) {
        GraphPlan.compile(
                nodes, limits, outputMapping, projectOutput, inputSchema, evolutionRegions);
    }

    public Map<String, EvolutionRegion> evolutionRegions() {
        return evolutionRegions;
    }

    public java.util.Optional<GraphReference> graphReference() {
        return plan.graphReference();
    }

    public static Builder builder() {
        return builder(GraphLimits.defaults());
    }

    public static Builder builder(GraphLimits limits) {
        return new Builder(Objects.requireNonNull(limits, "limits"));
    }

    public Map<String, Node> nodes() {
        return nodes;
    }

    public GraphPlan plan() {
        return plan;
    }

    public int schemaVersion() {
        return SCHEMA_VERSION;
    }

    public Map<String, ValueBinding> outputMapping() {
        return outputMapping;
    }

    public boolean projectsOutput() {
        return projectOutput;
    }

    public java.util.Optional<ConfigurationSchema> inputSchema() {
        return java.util.Optional.ofNullable(inputSchema);
    }

    /** 为已编译定义创建显式输出投影；原节点、限制与schema保留，发布引用须重新准备。 */
    public ActorAgentGraph withOutputMapping(Map<String, ValueBinding> mapping) {
        Objects.requireNonNull(mapping, "mapping");
        var copy = builder(limits);
        copy.nodes.putAll(nodes);
        copy.inputSchema = inputSchema;
        copy.projectOutput();
        mapping.forEach(copy::output);
        copy.evolutionRegions.putAll(evolutionRegions);
        return copy.build();
    }

    /** Returns a validated new definition; active runtime state and the original graph are untouched. */
    public ActorAgentGraph withNodes(List<Node> replacement) {
        Objects.requireNonNull(replacement, "replacement");
        var copy = builder(limits);
        for (var node : replacement)
            if (copy.nodes.putIfAbsent(Objects.requireNonNull(node).id(), node) != null)
                throw new IllegalArgumentException("Duplicate replacement graph node");
        copy.inputSchema = inputSchema;
        copy.projectOutput = projectOutput;
        copy.outputMapping.putAll(outputMapping);
        copy.evolutionRegions.putAll(evolutionRegions);
        return copy.build();
    }

    /** Creates an immutable definition with explicitly retired entry barriers. */
    public ActorAgentGraph withoutEvolutionRegions(Set<String> names) {
        Objects.requireNonNull(names);
        if (!evolutionRegions.keySet().containsAll(names))
            throw new IllegalArgumentException("Unknown evolution region");
        var copy = builder(limits);
        copy.nodes.putAll(nodes);
        copy.inputSchema = inputSchema;
        copy.projectOutput = projectOutput;
        copy.outputMapping.putAll(outputMapping);
        evolutionRegions.forEach(
                (name, region) -> {
                    if (!names.contains(name)) copy.evolutionRegions.put(name, region);
                });
        return copy.build();
    }

    public List<String> topologicalOrder() {
        return plan.topologicalOrder();
    }

    public Map<String, List<String>> successors() {
        return plan.successors();
    }

    /** 惰性遍历当前节点的祖先，不保留可能为平方规模的传递闭包。 */
    public List<String> ancestors(String nodeId) {
        return plan.ancestors(nodeId);
    }

    public record Node(
            String id,
            Set<String> dependencies,
            List<Supplier<? extends Task>> pipeline,
            NodeBindings bindings,
            NodeExecutionPolicy executionPolicy,
            NodeControls controls,
            Map<String, FanOutDefinition> fanOuts,
            Map<String, LoopDefinition> loops,
            java.util.Optional<GraphEvolutionPolicy> evolutionPolicy) {
        public Node(
                String id,
                Set<String> dependencies,
                List<Supplier<? extends Task>> pipeline,
                NodeBindings bindings,
                NodeExecutionPolicy executionPolicy,
                NodeControls controls,
                Map<String, FanOutDefinition> fanOuts,
                Map<String, LoopDefinition> loops) {
            this(
                    id,
                    dependencies,
                    pipeline,
                    bindings,
                    executionPolicy,
                    controls,
                    fanOuts,
                    loops,
                    java.util.Optional.empty());
        }

        public Node(
                String id,
                Set<String> dependencies,
                List<Supplier<? extends Task>> pipeline,
                NodeBindings bindings,
                NodeExecutionPolicy executionPolicy,
                NodeControls controls,
                Map<String, FanOutDefinition> fanOuts) {
            this(
                    id,
                    dependencies,
                    pipeline,
                    bindings,
                    executionPolicy,
                    controls,
                    fanOuts,
                    Map.of());
        }

        public Node(
                String id,
                Set<String> dependencies,
                List<Supplier<? extends Task>> pipeline,
                NodeBindings bindings,
                NodeExecutionPolicy executionPolicy,
                NodeControls controls) {
            this(id, dependencies, pipeline, bindings, executionPolicy, controls, Map.of());
        }

        public Node(
                String id,
                Set<String> dependencies,
                List<Supplier<? extends Task>> pipeline,
                NodeBindings bindings,
                NodeExecutionPolicy executionPolicy) {
            this(id, dependencies, pipeline, bindings, executionPolicy, NodeControls.defaults());
        }

        public Node(String id, Set<String> dependencies, List<Supplier<? extends Task>> pipeline) {
            this(id, dependencies, pipeline, NodeBindings.none());
        }

        public Node(
                String id,
                Set<String> dependencies,
                List<Supplier<? extends Task>> pipeline,
                NodeBindings bindings) {
            this(id, dependencies, pipeline, bindings, NodeExecutionPolicy.defaults());
        }

        public Node {
            if (id == null || !id.matches("[A-Za-z0-9_.-]+"))
                throw new IllegalArgumentException("Invalid node id: " + id);
            Objects.requireNonNull(bindings, "bindings");
            Objects.requireNonNull(executionPolicy, "executionPolicy");
            Objects.requireNonNull(controls, "controls");
            Objects.requireNonNull(evolutionPolicy, "evolutionPolicy");
            pipeline = List.copyOf(Objects.requireNonNull(pipeline, "pipeline"));
            if (pipeline.isEmpty())
                throw new IllegalArgumentException("Node pipeline must contain a task");
            var declared = new java.util.TreeMap<String, FanOutDefinition>();
            Objects.requireNonNull(fanOuts, "fanOuts")
                    .forEach(
                            (name, definition) -> {
                                if (!Objects.requireNonNull(definition, "definition")
                                        .name()
                                        .equals(name))
                                    throw new IllegalArgumentException(
                                            "Fan-out declaration key mismatch");
                                declared.put(name, definition);
                            });
            for (int index = 0; index < pipeline.size(); index++)
                if (pipeline.get(index) instanceof TaskBinding binding
                        && binding.composition().isPresent()) {
                    if (index != pipeline.size() - 1)
                        throw new IllegalArgumentException(
                                "Composed task must be last in its pipeline");
                    var composition = binding.composition().orElseThrow();
                    var previous = declared.putIfAbsent(composition.name(), composition);
                    if (previous != null && previous != composition)
                        throw new IllegalArgumentException(
                                "Private composition declaration cannot be replaced");
                }
            fanOuts = Collections.unmodifiableMap(new LinkedHashMap<>(declared));
            var loopDeclarations = new java.util.TreeMap<String, LoopDefinition>();
            Objects.requireNonNull(loops, "loops")
                    .forEach(
                            (name, definition) -> {
                                if (!Objects.requireNonNull(definition, "definition")
                                        .name()
                                        .equals(name))
                                    throw new IllegalArgumentException(
                                            "Loop declaration key mismatch");
                                loopDeclarations.put(name, definition);
                            });
            loops = Collections.unmodifiableMap(new LinkedHashMap<>(loopDeclarations));
            Set<String> sources =
                    new LinkedHashSet<>(Objects.requireNonNull(dependencies, "dependencies"));
            for (var mapping : List.of(bindings.inputs(), bindings.outputs()))
                for (var binding : mapping.values())
                    if (binding.from().external()) sources.add(binding.from().node());
            dependencies = Collections.unmodifiableSet(sources);
            dependencies.forEach(dependency -> Objects.requireNonNull(dependency, "dependency"));
        }
    }

    public static final class Builder {
        private final Map<String, Node> nodes = new LinkedHashMap<>();
        private final Map<String, EvolutionRegion> evolutionRegions = new LinkedHashMap<>();
        private final GraphLimits limits;
        private final Map<String, ValueBinding> outputMapping = new LinkedHashMap<>();
        private boolean projectOutput;
        private ConfigurationSchema inputSchema;

        private Builder(GraphLimits limits) {
            this.limits = limits;
        }

        public Builder evolutionRegion(EvolutionRegion region) {
            if (evolutionRegions.putIfAbsent(Objects.requireNonNull(region).name(), region) != null)
                throw new IllegalArgumentException("Duplicate evolution region");
            return this;
        }

        void includeNode(Node node) {
            if (nodes.putIfAbsent(node.id(), node) != null)
                throw new IllegalArgumentException("Duplicate node");
        }

        List<Node> includedNodes() {
            return List.copyOf(nodes.values());
        }

        @SafeVarargs
        public final Builder node(
                String id, List<String> dependencies, Supplier<? extends Task>... tasks) {
            return boundNode(id, dependencies, NodeBindings.none(), tasks);
        }

        @SafeVarargs
        public final Builder boundNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                Supplier<? extends Task>... tasks) {
            return configuredNode(
                    id, dependencies, bindings, NodeExecutionPolicy.defaults(), tasks);
        }

        @SafeVarargs
        public final Builder policyNode(
                String id,
                List<String> dependencies,
                NodeExecutionPolicy policy,
                Supplier<? extends Task>... tasks) {
            return configuredNode(id, dependencies, NodeBindings.none(), policy, tasks);
        }

        @SafeVarargs
        public final Builder configuredNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                NodeExecutionPolicy policy,
                Supplier<? extends Task>... tasks) {
            return controlledNode(
                    id, dependencies, bindings, policy, NodeControls.defaults(), tasks);
        }

        @SafeVarargs
        public final Builder controlledNode(
                String id,
                List<String> dependencies,
                NodeControls controls,
                Supplier<? extends Task>... tasks) {
            return controlledNode(
                    id,
                    dependencies,
                    NodeBindings.none(),
                    NodeExecutionPolicy.defaults(),
                    controls,
                    tasks);
        }

        @SafeVarargs
        public final Builder controlledNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                NodeExecutionPolicy policy,
                NodeControls controls,
                Supplier<? extends Task>... tasks) {
            return expandingNode(id, dependencies, bindings, policy, controls, Map.of(), tasks);
        }

        @SafeVarargs
        public final Builder fanOutNode(
                String id,
                List<String> dependencies,
                FanOutDefinition definition,
                Supplier<? extends Task>... tasks) {
            return expandingNode(
                    id,
                    dependencies,
                    NodeBindings.none(),
                    NodeExecutionPolicy.defaults(),
                    NodeControls.defaults(),
                    Map.of(definition.name(), definition),
                    tasks);
        }

        @SafeVarargs
        public final Builder expandingNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                NodeExecutionPolicy policy,
                NodeControls controls,
                Map<String, FanOutDefinition> fanOuts,
                Supplier<? extends Task>... tasks) {
            return dynamicNode(
                    id, dependencies, bindings, policy, controls, fanOuts, Map.of(), tasks);
        }

        @SafeVarargs
        public final Builder loopNode(
                String id,
                List<String> dependencies,
                LoopDefinition definition,
                Supplier<? extends Task>... tasks) {
            return dynamicNode(
                    id,
                    dependencies,
                    NodeBindings.none(),
                    NodeExecutionPolicy.defaults(),
                    NodeControls.defaults(),
                    Map.of(),
                    Map.of(definition.name(), definition),
                    tasks);
        }

        @SafeVarargs
        public final Builder evolvingNode(
                String id,
                List<String> dependencies,
                GraphEvolutionPolicy evolution,
                Supplier<? extends Task>... tasks) {
            return evolvingNode(
                    id,
                    dependencies,
                    NodeBindings.none(),
                    NodeExecutionPolicy.defaults(),
                    evolution,
                    tasks);
        }

        @SafeVarargs
        public final Builder evolvingNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                NodeExecutionPolicy policy,
                GraphEvolutionPolicy evolution,
                Supplier<? extends Task>... tasks) {
            dynamicNode(
                    id,
                    dependencies,
                    bindings,
                    policy,
                    NodeControls.defaults(),
                    Map.of(),
                    Map.of(),
                    tasks);
            return evolutionOn(id, evolution);
        }

        Builder evolutionOn(String id, GraphEvolutionPolicy evolution) {
            var node = nodes.get(id);
            nodes.put(
                    id,
                    new Node(
                            node.id(),
                            node.dependencies(),
                            node.pipeline(),
                            node.bindings(),
                            node.executionPolicy(),
                            node.controls(),
                            node.fanOuts(),
                            node.loops(),
                            java.util.Optional.of(Objects.requireNonNull(evolution, "evolution"))));
            return this;
        }

        @SafeVarargs
        public final Builder dynamicNode(
                String id,
                List<String> dependencies,
                NodeBindings bindings,
                NodeExecutionPolicy policy,
                NodeControls controls,
                Map<String, FanOutDefinition> fanOuts,
                Map<String, LoopDefinition> loops,
                Supplier<? extends Task>... tasks) {
            Objects.requireNonNull(dependencies, "dependencies");
            if (new LinkedHashSet<>(dependencies).size() != dependencies.size()) {
                throw new IllegalArgumentException("Duplicate dependency for node: " + id);
            }
            List<Supplier<? extends Task>> pipeline = new ArrayList<>();
            for (Supplier<? extends Task> task : tasks) pipeline.add(task);
            Node node =
                    new Node(
                            id,
                            new LinkedHashSet<>(dependencies),
                            pipeline,
                            bindings,
                            policy,
                            controls,
                            fanOuts,
                            loops);
            if (nodes.putIfAbsent(id, node) != null)
                throw new IllegalArgumentException("Duplicate node: " + id);
            return this;
        }

        public Builder output(String name, ValueBinding binding) {
            projectOutput = true;
            if (outputMapping.putIfAbsent(
                            Objects.requireNonNull(name, "name"),
                            Objects.requireNonNull(binding, "binding"))
                    != null) throw new IllegalArgumentException("Duplicate graph output binding");
            return this;
        }

        public Builder projectOutput() {
            projectOutput = true;
            return this;
        }

        public Builder inputSchema(ConfigurationSchema schema) {
            inputSchema = Objects.requireNonNull(schema, "schema");
            return this;
        }

        public ActorAgentGraph build() {
            return new ActorAgentGraph(this);
        }
    }
}
