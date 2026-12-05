package merak.graph;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.util.JsonParserDelegate;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import merak.api.Task;
import merak.api.Values;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.nio.charset.StandardCharsets;

/** Strict JSON graph parser. Only registered task names are accepted; no reflective class loading. */
public final class JsonGraphParser {
    private final TaskRegistry registry;
    private final ObjectMapper mapper;
    private final Limits limits;
    private final GraphRegistry graphRegistry;
    private final GraphEvolutionPolicy inheritedEvolution;

    @lombok.Builder(toBuilder = true)
    public record Limits(
            int maxDocumentBytes,
            int maxNodes,
            int maxEdges,
            int maxTasks,
            int maxTasksPerNode,
            int maxDepth,
            int maxStringLength,
            int maxNumberLength,
            int maxIdentifierLength,
            int maxBindings) {
        public Limits(
                int maxDocumentBytes,
                int maxNodes,
                int maxEdges,
                int maxTasks,
                int maxTasksPerNode,
                int maxDepth,
                int maxStringLength,
                int maxNumberLength,
                int maxIdentifierLength) {
            this(
                    maxDocumentBytes,
                    maxNodes,
                    maxEdges,
                    maxTasks,
                    maxTasksPerNode,
                    maxDepth,
                    maxStringLength,
                    maxNumberLength,
                    maxIdentifierLength,
                    100_000);
        }

        public static class LimitsBuilder {
            private int maxBindings = 100_000;
        }

        public Limits {
            if (maxDocumentBytes < 1
                    || maxNodes < 1
                    || maxEdges < 0
                    || maxTasks < 1
                    || maxTasksPerNode < 1
                    || maxDepth < 1
                    || maxStringLength < 1
                    || maxNumberLength < 1
                    || maxIdentifierLength < 1
                    || maxBindings < 0) {
                throw new IllegalArgumentException(
                        "JSON limits must be positive (edge limit may be zero)");
            }
        }

        public static Limits defaults() {
            return new Limits(1_048_576, 10_000, 100_000, 100_000, 128, 64, 65_536, 128, 256);
        }
    }

    public JsonGraphParser(TaskRegistry registry) {
        this(registry, Limits.defaults());
    }

    public JsonGraphParser(TaskRegistry registry, Limits limits) {
        this(registry, limits, null);
    }

    public JsonGraphParser(TaskRegistry registry, Limits limits, GraphRegistry graphRegistry) {
        this(registry, limits, graphRegistry, null);
    }

    JsonGraphParser(
            TaskRegistry registry,
            Limits limits,
            GraphRegistry graphRegistry,
            GraphEvolutionPolicy inheritedEvolution) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.graphRegistry = graphRegistry;
        this.inheritedEvolution = inheritedEvolution;
        var constraints =
                StreamReadConstraints.builder()
                        .maxDocumentLength(limits.maxDocumentBytes())
                        .maxNestingDepth(limits.maxDepth())
                        .maxStringLength(limits.maxStringLength())
                        .maxNameLength(limits.maxStringLength())
                        .maxNumberLength(limits.maxNumberLength())
                        .build();
        var factory = JsonFactory.builder().streamReadConstraints(constraints).build();
        mapper =
                JsonMapper.builder(factory)
                        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .build();
    }

    private static final class NumericParser extends JsonParserDelegate {
        NumericParser(JsonParser parser) {
            super(parser);
        }

        @Override
        public double getDoubleValue() throws java.io.IOException {
            double number = super.getDoubleValue();
            if (!Double.isFinite(number)
                    || (number == 0 && super.getDecimalValue().signum() != 0)) {
                throw error(
                        JsonPointer.forPath(getParsingContext(), false),
                        "Floating value is outside the finite Double range");
            }
            return number;
        }
    }

    public ActorAgentGraph parse(String json) {
        return parseTree(readJson(json), registry.snapshot(), null);
    }

    /** Compiles an already frozen data document without converting configuration number types. */
    public ActorAgentGraph parseDocument(Values definition) {
        Values frozen = merak.internal.JsonConfiguration.freeze(definition);
        merak.internal.ExpansionValues.bytes(frozen.asMap(), limits.maxDocumentBytes());
        JsonNode root = mapper.valueToTree(frozen.asMap());
        validateDocumentLimits(root, JsonPointer.empty(), 0);
        return parseTree(root, registry.snapshot(), frozen);
    }

    Values readValues(String json) {
        var root = readJson(json);
        if (!root.isObject()) throw error(JsonPointer.empty(), "Expected an object");
        return merak.internal.JsonConfiguration.freeze(
                Values.copyOf(
                        mapper.convertValue(root, new TypeReference<Map<String, Object>>() {})));
    }

    private JsonNode readJson(String json) {
        Objects.requireNonNull(json, "json");
        if (json.length() > limits.maxDocumentBytes()
                || json.getBytes(StandardCharsets.UTF_8).length > limits.maxDocumentBytes()) {
            throw limit(JsonPointer.empty(), "Document exceeds UTF-8 byte limit");
        }
        try (var stream = new NumericParser(mapper.getFactory().createParser(json))) {
            JsonNode root = mapper.readTree(stream);
            if (root == null) throw error(JsonPointer.empty(), "Expected a JSON document");
            return root;
        } catch (JsonProcessingException failure) {
            var location = failure.getLocation();
            String position =
                    location == null
                            ? ""
                            : " at line "
                                    + location.getLineNr()
                                    + ", column "
                                    + location.getColumnNr();
            if (failure instanceof com.fasterxml.jackson.core.exc.StreamConstraintsException)
                throw limit(JsonPointer.empty(), "Parser limit exceeded" + position);
            throw error(JsonPointer.empty(), "Invalid JSON or parser limit exceeded" + position);
        } catch (java.io.IOException failure) {
            throw error(JsonPointer.empty(), "Cannot read JSON document");
        }
    }

    private void validateDocumentLimits(JsonNode value, JsonPointer path, int depth) {
        if ((value.isContainerNode() && depth >= limits.maxDepth())
                || (value.isTextual() && value.textValue().length() > limits.maxStringLength())
                || (value.isNumber() && value.asText().length() > limits.maxNumberLength()))
            throw limit(path, "Document token limit exceeded");
        if (value.isObject()) {
            var fields = value.fields();
            while (fields.hasNext()) {
                var field = fields.next();
                if (field.getKey().length() > limits.maxStringLength())
                    throw limit(path, "Document property limit exceeded");
                validateDocumentLimits(
                        field.getValue(), path.appendProperty(field.getKey()), depth + 1);
            }
        } else if (value.isArray())
            for (int index = 0; index < value.size(); index++)
                validateDocumentLimits(value.get(index), path.appendIndex(index), depth + 1);
    }

    private ActorAgentGraph parseTree(JsonNode root, TaskRegistry selected, Values typed) {
        return parseTree(
                root, selected, typed, null, Set.of(), java.util.function.UnaryOperator.identity());
    }

    ActorAgentGraph parseOverlay(
            Values definition,
            ActorAgentGraph base,
            Set<String> replaced,
            java.util.function.UnaryOperator<List<ActorAgentGraph.Node>> adjustments) {
        var frozen = merak.internal.JsonConfiguration.freeze(definition);
        merak.internal.ExpansionValues.bytes(frozen.asMap(), limits.maxDocumentBytes());
        var root = mapper.valueToTree(frozen.asMap());
        validateDocumentLimits(root, JsonPointer.empty(), 0);
        return parseTree(root, registry.snapshot(), frozen, base, replaced, adjustments);
    }

    private ActorAgentGraph parseTree(
            JsonNode root,
            TaskRegistry selected,
            Values typed,
            ActorAgentGraph base,
            Set<String> replaced,
            java.util.function.UnaryOperator<List<ActorAgentGraph.Node>> adjustments) {
        JsonPointer rootPath = JsonPointer.empty(), nodesPath = rootPath.appendProperty("nodes");
        fields(
                root,
                Set.of(
                        "nodes",
                        "schemaVersion",
                        "inputSchema",
                        "outputMapping",
                        "graphRef",
                        "evolutionRegions"),
                rootPath);
        boolean versioned = root.has("schemaVersion");
        if (versioned
                && (!root.get("schemaVersion").isIntegralNumber()
                        || !root.get("schemaVersion").canConvertToInt()
                        || root.get("schemaVersion").intValue() != ActorAgentGraph.SCHEMA_VERSION))
            throw error(
                    rootPath.appendProperty("schemaVersion"), "Unsupported graph schema version");
        if (!versioned
                && (root.has("inputSchema")
                        || root.has("outputMapping")
                        || root.has("graphRef")
                        || root.has("evolutionRegions")))
            throw error(
                    rootPath.appendProperty("schemaVersion"),
                    "Explicit schemaVersion is required for graph bindings");
        if (root.has("graphRef")) {
            for (String field :
                    List.of("nodes", "inputSchema", "outputMapping", "evolutionRegions"))
                if (root.has(field))
                    throw error(
                            rootPath.appendProperty(field),
                            "Graph reference cannot have an inline definition");
            return referencedGraph(root.get("graphRef"), rootPath.appendProperty("graphRef"));
        }
        JsonNode nodes = root.get("nodes");
        array(nodes, nodesPath);
        if (nodes.size() > limits.maxNodes()) throw limit(nodesPath, "Node limit exceeded");
        ActorAgentGraph.Builder graph =
                ActorAgentGraph.builder(
                        new GraphLimits(
                                limits.maxNodes(),
                                limits.maxEdges(),
                                limits.maxTasks(),
                                limits.maxTasksPerNode(),
                                limits.maxIdentifierLength(),
                                limits.maxBindings()));
        if (root.has("evolutionRegions")) {
            var regions = root.get("evolutionRegions");
            var path = rootPath.appendProperty("evolutionRegions");
            array(regions, path);
            if (regions.size() > limits.maxBindings()) throw limit(path, "Region limit exceeded");
            for (int index = 0; index < regions.size(); index++) {
                var region = regions.get(index);
                var at = path.appendIndex(index);
                fields(region, Set.of("name", "controller", "members", "ttlMillis"), at);
                var members = region.get("members");
                array(members, at.appendProperty("members"));
                var ids = new java.util.LinkedHashSet<String>();
                if (members.size() > Math.min(10_000, limits.maxBindings()))
                    throw limit(at, "Region member limit exceeded");
                for (int i = 0; i < members.size(); i++)
                    if (!ids.add(
                            identifier(
                                    members.get(i), at.appendProperty("members").appendIndex(i))))
                        throw error(at, "Duplicate region member");
                try {
                    graph.evolutionRegion(
                            new EvolutionRegion(
                                    identifier(region.get("name"), at.appendProperty("name")),
                                    identifier(
                                            region.get("controller"),
                                            at.appendProperty("controller")),
                                    ids,
                                    millis(region, "ttlMillis", at)));
                } catch (IllegalArgumentException invalid) {
                    throw error(at, "Invalid evolution region");
                }
            }
        }
        if (root.has("inputSchema"))
            graph.inputSchema(
                    schema(root.get("inputSchema"), rootPath.appendProperty("inputSchema")));
        List<ReferenceLocation> references = new ArrayList<>();
        long bindingCount = 0;
        if (root.has("outputMapping")) {
            var mapping =
                    bindings(
                            root.get("outputMapping"),
                            rootPath.appendProperty("outputMapping"),
                            false,
                            references);
            graph.projectOutput();
            mapping.forEach(graph::output);
            bindingCount += mapping.size();
        }
        Map<String, List<String>> declared = new LinkedHashMap<>();
        Map<String, JsonPointer> locations = new LinkedHashMap<>();
        if (base != null)
            base.nodes().values().stream()
                    .filter(node -> !replaced.contains(node.id()))
                    .forEach(
                            node -> {
                                graph.includeNode(node);
                                declared.put(node.id(), List.copyOf(node.dependencies()));
                                locations.put(node.id(), nodesPath);
                            });
        long edgeCount = 0, taskCount = 0;
        for (int nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++) {
            JsonNode node = nodes.get(nodeIndex);
            JsonPointer nodePath = nodesPath.appendIndex(nodeIndex);
            fields(
                    node,
                    versioned
                            ? Set.of(
                                    "id",
                                    "dependsOn",
                                    "tasks",
                                    "inputBindings",
                                    "outputMapping",
                                    "inputSchema",
                                    "outputSchema",
                                    "executionPolicy",
                                    "controls",
                                    "fanOuts",
                                    "loops",
                                    "inheritEvolution")
                            : Set.of("id", "dependsOn", "tasks"),
                    nodePath);
            String id = identifier(node.get("id"), nodePath.appendProperty("id"));
            var nodeBindings = NodeBindings.builder();
            if (node.has("inputBindings")) {
                var mapping =
                        bindings(
                                node.get("inputBindings"),
                                nodePath.appendProperty("inputBindings"),
                                false,
                                references);
                mapping.forEach(nodeBindings::input);
                bindingCount += mapping.size();
            }
            if (node.has("outputMapping")) {
                var mapping =
                        bindings(
                                node.get("outputMapping"),
                                nodePath.appendProperty("outputMapping"),
                                true,
                                references);
                nodeBindings.projectOutput();
                mapping.forEach(nodeBindings::output);
                bindingCount += mapping.size();
            }
            if (bindingCount > limits.maxBindings())
                throw limit(nodePath, "Binding limit exceeded");
            if (node.has("inputSchema"))
                nodeBindings.inputSchema(
                        schema(node.get("inputSchema"), nodePath.appendProperty("inputSchema")));
            if (node.has("outputSchema"))
                nodeBindings.outputSchema(
                        schema(node.get("outputSchema"), nodePath.appendProperty("outputSchema")));
            List<String> dependencies = new ArrayList<>();
            if (node.has("dependsOn")) {
                JsonNode inputs = node.get("dependsOn");
                JsonPointer path = nodePath.appendProperty("dependsOn");
                array(inputs, path);
                edgeCount += inputs.size();
                if (edgeCount > limits.maxEdges()) throw limit(path, "Edge limit exceeded");
                for (int index = 0; index < inputs.size(); index++)
                    dependencies.add(identifier(inputs.get(index), path.appendIndex(index)));
            }
            JsonNode tasks = node.get("tasks");
            JsonPointer tasksPath = nodePath.appendProperty("tasks");
            array(tasks, tasksPath);
            taskCount += tasks.size();
            if (tasks.size() > limits.maxTasksPerNode() || taskCount > limits.maxTasks())
                throw limit(tasksPath, "Task limit exceeded");
            List<Supplier<? extends Task>> pipeline = new ArrayList<>();
            for (int taskIndex = 0; taskIndex < tasks.size(); taskIndex++) {
                JsonNode task = tasks.get(taskIndex);
                JsonPointer taskPath = tasksPath.appendIndex(taskIndex);
                fields(task, Set.of("type", "version", "config"), taskPath);
                String type = identifier(task.get("type"), taskPath.appendProperty("type"));
                String version =
                        task.has("version")
                                ? identifier(
                                        task.get("version"), taskPath.appendProperty("version"))
                                : null;
                Values configuration = Values.empty();
                if (task.has("config")) {
                    JsonPointer configPath = taskPath.appendProperty("config");
                    if (!task.get("config").isObject())
                        throw error(configPath, "Expected an object");
                    Map<String, Object> values =
                            mapper.convertValue(task.get("config"), new TypeReference<>() {});
                    Map<String, Object> frozen = new LinkedHashMap<>();
                    values.forEach(
                            (key, value) ->
                                    frozen.put(key, freeze(value, configPath.appendProperty(key))));
                    configuration = Values.copyOf(frozen);
                    if (typed != null) configuration = configurationAt(typed, nodeIndex, taskIndex);
                }
                if (inheritedEvolution != null
                        && version != null
                        && !inheritedEvolution.allowsTask(new TaskReference(type, version)))
                    throw new GraphDefinitionException(
                            merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                            taskPath.appendProperty("type").toString(),
                            "Task capability is not allowed");
                try {
                    pipeline.add(
                            version == null
                                    ? selected.resolve(type, configuration)
                                    : selected.resolve(type, version, configuration));
                } catch (TaskRegistry.ResolutionException unknown) {
                    boolean atVersion =
                            unknown.reason() != TaskRegistry.ResolutionFailure.UNKNOWN_TYPE;
                    throw new GraphDefinitionException(
                            merak.api.GraphEvolutionException.Reason.UNKNOWN_TASK,
                            taskPath.appendProperty(atVersion ? "version" : "type").toString(),
                            "Unknown task type or missing exact version");
                } catch (IllegalArgumentException invalid) {
                    throw new GraphDefinitionException(
                            merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT,
                            taskPath.appendProperty("config").toString(),
                            "Invalid task configuration");
                }
            }
            @SuppressWarnings({"unchecked", "rawtypes"})
            Supplier<? extends Task>[] factories = pipeline.toArray(new Supplier[0]);
            NodeExecutionPolicy policy =
                    node.has("executionPolicy")
                            ? policy(
                                    node.get("executionPolicy"),
                                    nodePath.appendProperty("executionPolicy"))
                            : NodeExecutionPolicy.defaults();
            NodeControls controls =
                    node.has("controls")
                            ? controls(node.get("controls"), nodePath.appendProperty("controls"))
                            : NodeControls.defaults();
            Map<String, FanOutDefinition> expansions =
                    node.has("fanOuts")
                            ? fanOuts(node.get("fanOuts"), nodePath.appendProperty("fanOuts"))
                            : Map.of();
            Map<String, LoopDefinition> loops =
                    node.has("loops")
                            ? loops(node.get("loops"), nodePath.appendProperty("loops"))
                            : Map.of();
            bindingCount += (long) expansions.size() + loops.size();
            if (bindingCount > limits.maxBindings())
                throw limit(nodePath, "Binding limit exceeded");
            try {
                graph.dynamicNode(
                        id,
                        dependencies,
                        nodeBindings.build(),
                        policy,
                        controls,
                        expansions,
                        loops,
                        factories);
            } catch (IllegalArgumentException invalid) {
                throw error(nodePath, "Invalid node identifier, dependencies or pipeline");
            }
            if (node.has("inheritEvolution")) {
                if (!node.get("inheritEvolution").isBoolean()
                        || !node.get("inheritEvolution").booleanValue()
                        || inheritedEvolution == null
                        || !inheritedEvolution.allowsNestedEvolution())
                    throw new GraphDefinitionException(
                            merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                            nodePath.appendProperty("inheritEvolution").toString(),
                            "Nested evolution capability is not allowed");
                graph.evolutionOn(id, inheritedEvolution);
            }
            declared.put(id, List.copyOf(dependencies));
            locations.put(id, nodePath);
        }
        for (var node : declared.entrySet())
            for (int index = 0; base == null && index < node.getValue().size(); index++) {
                if (!declared.containsKey(node.getValue().get(index)))
                    throw error(
                            locations
                                    .get(node.getKey())
                                    .appendProperty("dependsOn")
                                    .appendIndex(index),
                            "Unknown dependency");
            }
        for (var reference : references)
            if (reference.reference().external()
                    && !declared.containsKey(reference.reference().node()))
                throw error(reference.path().appendProperty("node"), "Unknown binding source node");
        try {
            return base == null
                    ? graph.build()
                    : base.withNodes(adjustments.apply(graph.includedNodes()));
        } catch (IllegalArgumentException invalid) {
            if (invalid instanceof GraphDefinitionException classified)
                throw new GraphDefinitionException(
                        classified.reason(), nodesPath.toString(), "Invalid graph topology");
            throw error(nodesPath, "Invalid graph topology");
        }
    }

    ActorAgentGraph.Node adjustBindings(ActorAgentGraph.Node original, Values fields) {
        JsonNode data = mapper.valueToTree(fields.asMap());
        JsonPointer path = JsonPointer.empty();
        validateDocumentLimits(data, path, 0);
        fields(
                data,
                Set.of(
                        "inputBindings",
                        "outputMapping",
                        "inputSchema",
                        "outputSchema",
                        "dependsOn"),
                path);
        var references = new ArrayList<ReferenceLocation>();
        var binding = NodeBindings.builder();
        var old = original.bindings();
        var inputs =
                data.has("inputBindings")
                        ? bindings(
                                data.get("inputBindings"),
                                path.appendProperty("inputBindings"),
                                false,
                                references)
                        : old.inputs();
        var outputs =
                data.has("outputMapping")
                        ? bindings(
                                data.get("outputMapping"),
                                path.appendProperty("outputMapping"),
                                true,
                                references)
                        : old.outputs();
        inputs.forEach(binding::input);
        outputs.forEach(binding::output);
        if (data.has("outputMapping") || old.projectsOutput()) binding.projectOutput();
        if (data.has("inputSchema"))
            binding.inputSchema(
                    schema(data.get("inputSchema"), path.appendProperty("inputSchema")));
        else old.inputSchema().ifPresent(binding::inputSchema);
        if (data.has("outputSchema"))
            binding.outputSchema(
                    schema(data.get("outputSchema"), path.appendProperty("outputSchema")));
        else old.outputSchema().ifPresent(binding::outputSchema);
        Set<String> dependencies = original.dependencies();
        if (data.has("dependsOn")) {
            var array = data.get("dependsOn");
            array(array, path.appendProperty("dependsOn"));
            var ids = new java.util.LinkedHashSet<String>();
            for (int i = 0; i < array.size(); i++)
                if (!ids.add(
                        identifier(array.get(i), path.appendProperty("dependsOn").appendIndex(i))))
                    throw error(path, "Duplicate dependency");
            dependencies = ids;
        }
        return new ActorAgentGraph.Node(
                original.id(),
                dependencies,
                original.pipeline(),
                binding.build(),
                original.executionPolicy(),
                original.controls(),
                original.fanOuts(),
                original.loops(),
                original.evolutionPolicy());
    }

    private static Values configurationAt(Values typed, int nodeIndex, int taskIndex) {
        var node = (Map<?, ?>) typed.require("nodes", List.class).get(nodeIndex);
        var task = (Map<?, ?>) ((List<?>) node.get("tasks")).get(taskIndex);
        @SuppressWarnings("unchecked")
        var configuration = (Map<String, Object>) task.get("config");
        return Values.copyOf(configuration);
    }

    private NodeControls controls(JsonNode node, JsonPointer path) {
        fields(node, Set.of("ports", "join", "handledFailureInputs"), path);
        Map<String, String> ports = new LinkedHashMap<>();
        if (node.has("ports")) {
            JsonNode mapping = node.get("ports");
            if (!mapping.isObject())
                throw error(path.appendProperty("ports"), "Expected an object");
            var entries = mapping.fields();
            while (entries.hasNext()) {
                var entry = entries.next();
                String port =
                        identifier(
                                mapper.getNodeFactory().textNode(entry.getKey()),
                                path.appendProperty("ports").appendProperty(entry.getKey()));
                ports.put(
                        port,
                        identifier(
                                entry.getValue(),
                                path.appendProperty("ports").appendProperty(port)));
                if (ports.size() > limits.maxEdges())
                    throw limit(path, "Branch port limit exceeded");
            }
        }
        JoinPolicy join = JoinPolicy.ALL_SUCCESS;
        if (node.has("join")) {
            if (!node.get("join").isTextual())
                throw error(path.appendProperty("join"), "Expected a join policy name");
            try {
                join = JoinPolicy.valueOf(node.get("join").textValue());
            } catch (IllegalArgumentException unknown) {
                throw error(path.appendProperty("join"), "Unknown join policy");
            }
        }
        Set<String> handled = new java.util.LinkedHashSet<>();
        if (node.has("handledFailureInputs")) {
            JsonNode inputs = node.get("handledFailureInputs");
            array(inputs, path.appendProperty("handledFailureInputs"));
            if (inputs.size() > limits.maxEdges())
                throw limit(path, "Failure input limit exceeded");
            for (int index = 0; index < inputs.size(); index++)
                if (!handled.add(
                        identifier(
                                inputs.get(index),
                                path.appendProperty("handledFailureInputs").appendIndex(index))))
                    throw error(
                            path.appendProperty("handledFailureInputs").appendIndex(index),
                            "Duplicate failure input");
        }
        return new NodeControls(ports, join, handled);
    }

    private Map<String, FanOutDefinition> fanOuts(JsonNode node, JsonPointer path) {
        if (!node.isObject()) throw error(path, "Expected bounded fan-out declarations");
        if (node.size() > limits.maxNodes())
            throw limit(path, "Expected bounded fan-out declarations");
        var result = new LinkedHashMap<String, FanOutDefinition>();
        var entries = node.fields();
        while (entries.hasNext()) {
            var entry = entries.next();
            String name =
                    identifier(
                            mapper.getNodeFactory().textNode(entry.getKey()),
                            path.appendProperty(entry.getKey()));
            JsonPointer itemPath = path.appendProperty(name);
            var value = entry.getValue();
            fields(value, Set.of("graphRef", "limits", "failurePolicy"), itemPath);
            var template =
                    referencedGraph(value.get("graphRef"), itemPath.appendProperty("graphRef"));
            var defaults = FanOutLimits.defaults();
            FanOutLimits selected = defaults;
            if (value.has("limits")) {
                JsonNode declared = value.get("limits");
                JsonPointer limitPath = itemPath.appendProperty("limits");
                fields(
                        declared,
                        Set.of(
                                "maxChildren",
                                "maxNodes",
                                "maxDepth",
                                "maxConcurrency",
                                "maxInputBytes",
                                "maxOutputBytes"),
                        limitPath);
                try {
                    selected =
                            new FanOutLimits(
                                    fanOutLimit(
                                            declared,
                                            "maxChildren",
                                            defaults.maxChildren(),
                                            limitPath),
                                    fanOutLimit(
                                            declared, "maxNodes", defaults.maxNodes(), limitPath),
                                    fanOutLimit(
                                            declared, "maxDepth", defaults.maxDepth(), limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxConcurrency",
                                            defaults.maxConcurrency(),
                                            limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxInputBytes",
                                            defaults.maxInputBytes(),
                                            limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxOutputBytes",
                                            defaults.maxOutputBytes(),
                                            limitPath));
                } catch (IllegalArgumentException invalid) {
                    throw error(limitPath, "Invalid fan-out limits");
                }
            }
            FanOutDefinition.FailurePolicy failure = FanOutDefinition.FailurePolicy.FAIL_FAST;
            if (value.has("failurePolicy")) {
                if (!value.get("failurePolicy").isTextual())
                    throw error(
                            itemPath.appendProperty("failurePolicy"), "Expected failure policy");
                try {
                    failure =
                            FanOutDefinition.FailurePolicy.valueOf(
                                    value.get("failurePolicy").textValue());
                } catch (IllegalArgumentException invalid) {
                    throw error(itemPath.appendProperty("failurePolicy"), "Unknown failure policy");
                }
            }
            result.put(name, new FanOutDefinition(name, template, selected, failure));
        }
        return result;
    }

    private static int fanOutLimit(JsonNode node, String field, int fallback, JsonPointer path) {
        long value = nonnegativeLong(node, field, fallback, path);
        if (value > Integer.MAX_VALUE)
            throw error(path.appendProperty(field), "Fan-out limit exceeds integer range");
        return (int) value;
    }

    private Map<String, LoopDefinition> loops(JsonNode node, JsonPointer path) {
        if (!node.isObject()) throw error(path, "Expected bounded loop declarations");
        if (node.size() > limits.maxNodes())
            throw limit(path, "Expected bounded loop declarations");
        var result = new LinkedHashMap<String, LoopDefinition>();
        var entries = node.fields();
        while (entries.hasNext()) {
            var entry = entries.next();
            String name =
                    identifier(
                            mapper.getNodeFactory().textNode(entry.getKey()),
                            path.appendProperty(entry.getKey()));
            JsonPointer itemPath = path.appendProperty(name);
            var value = entry.getValue();
            fields(value, Set.of("graphRef", "limits"), itemPath);
            var template =
                    referencedGraph(value.get("graphRef"), itemPath.appendProperty("graphRef"));
            var defaults = LoopLimits.defaults();
            LoopLimits selected = defaults;
            if (value.has("limits")) {
                JsonNode declared = value.get("limits");
                JsonPointer limitPath = itemPath.appendProperty("limits");
                fields(
                        declared,
                        Set.of(
                                "maxIterations",
                                "maxNodes",
                                "maxDepth",
                                "maxStateBytes",
                                "maxHistoryEntries",
                                "maxHistoryBytes",
                                "maxOutputBytes"),
                        limitPath);
                try {
                    selected =
                            new LoopLimits(
                                    fanOutLimit(
                                            declared,
                                            "maxIterations",
                                            defaults.maxIterations(),
                                            limitPath),
                                    fanOutLimit(
                                            declared, "maxNodes", defaults.maxNodes(), limitPath),
                                    fanOutLimit(
                                            declared, "maxDepth", defaults.maxDepth(), limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxStateBytes",
                                            defaults.maxStateBytes(),
                                            limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxHistoryEntries",
                                            defaults.maxHistoryEntries(),
                                            limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxHistoryBytes",
                                            defaults.maxHistoryBytes(),
                                            limitPath),
                                    fanOutLimit(
                                            declared,
                                            "maxOutputBytes",
                                            defaults.maxOutputBytes(),
                                            limitPath));
                } catch (IllegalArgumentException invalid) {
                    throw error(limitPath, "Invalid loop limits");
                }
            }
            result.put(name, new LoopDefinition(name, template, selected));
        }
        return result;
    }

    private record ReferenceLocation(ValueReference reference, JsonPointer path) {}

    private NodeExecutionPolicy policy(JsonNode node, JsonPointer path) {
        fields(node, Set.of("attemptTimeoutMillis", "queueTimeoutMillis", "retry"), path);
        RetryPolicy retry = RetryPolicy.none();
        if (node.has("retry")) {
            JsonNode value = node.get("retry");
            JsonPointer retryPath = path.appendProperty("retry");
            fields(
                    value,
                    Set.of(
                            "maxAttempts",
                            "initialBackoffMillis",
                            "maxBackoffMillis",
                            "multiplier",
                            "jitter",
                            "maxElapsedMillis",
                            "retryOn"),
                    retryPath);
            var kinds = java.util.EnumSet.noneOf(RetryPolicy.FailureKind.class);
            JsonNode declared = value.get("retryOn");
            array(declared, retryPath.appendProperty("retryOn"));
            for (int i = 0; i < declared.size(); i++) {
                try {
                    if (!declared.get(i).isTextual()
                            || !kinds.add(
                                    RetryPolicy.FailureKind.valueOf(declared.get(i).textValue())))
                        throw new IllegalArgumentException();
                } catch (IllegalArgumentException failure) {
                    throw error(
                            retryPath.appendProperty("retryOn").appendIndex(i),
                            "Unknown or duplicate retry failure kind");
                }
            }
            try {
                retry =
                        new RetryPolicy(
                                Math.toIntExact(
                                        nonnegativeLong(value, "maxAttempts", 1, retryPath)),
                                millis(value, "initialBackoffMillis", retryPath),
                                millis(value, "maxBackoffMillis", retryPath),
                                decimal(value, "multiplier", 1, retryPath),
                                decimal(value, "jitter", 0, retryPath),
                                millis(value, "maxElapsedMillis", retryPath),
                                kinds);
            } catch (IllegalArgumentException | ArithmeticException failure) {
                throw error(retryPath, "Invalid retry limits or backoff");
            }
        }
        try {
            return new NodeExecutionPolicy(
                    millis(node, "attemptTimeoutMillis", path),
                    millis(node, "queueTimeoutMillis", path),
                    retry);
        } catch (IllegalArgumentException failure) {
            throw error(path, "Invalid node timeout");
        }
    }

    private static long nonnegativeLong(
            JsonNode node, String field, long fallback, JsonPointer path) {
        JsonNode value = node.get(field);
        if (value == null) return fallback;
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0)
            throw error(path.appendProperty(field), "Expected a nonnegative integer");
        return value.longValue();
    }

    private static java.time.Duration millis(JsonNode node, String field, JsonPointer path) {
        return java.time.Duration.ofMillis(nonnegativeLong(node, field, 0, path));
    }

    private static double decimal(JsonNode node, String field, double fallback, JsonPointer path) {
        JsonNode value = node.get(field);
        if (value == null) return fallback;
        if (!value.isNumber() || !Double.isFinite(value.doubleValue()))
            throw error(path.appendProperty(field), "Expected a finite number");
        return value.doubleValue();
    }

    private ActorAgentGraph referencedGraph(JsonNode definition, JsonPointer path) {
        fields(
                definition,
                Set.of(
                        "graphId",
                        "graphVersion",
                        "schemaVersion",
                        "definitionHash",
                        "handlerVersion"),
                path);
        String graphId = identifier(definition.get("graphId"), path.appendProperty("graphId"));
        String version =
                identifier(definition.get("graphVersion"), path.appendProperty("graphVersion"));
        String hash =
                identifier(definition.get("definitionHash"), path.appendProperty("definitionHash"));
        if (!hash.matches("[0-9a-f]{64}"))
            throw error(path.appendProperty("definitionHash"), "Invalid definition hash");
        String handler =
                identifier(definition.get("handlerVersion"), path.appendProperty("handlerVersion"));
        var schema = definition.get("schemaVersion");
        if (schema == null
                || !schema.isIntegralNumber()
                || !schema.canConvertToInt()
                || schema.intValue() < 1)
            throw error(path.appendProperty("schemaVersion"), "Expected a positive schema version");
        try {
            var reference = new GraphReference(graphId, version, schema.intValue(), hash, handler);
            if (inheritedEvolution != null && !inheritedEvolution.allowsGraph(reference))
                throw new GraphDefinitionException(
                        merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                        path.toString(),
                        "Graph capability is not allowed");
            if (graphRegistry == null) throw error(path, "No graph registry configured");
            var graph = graphRegistry.snapshot().resolve(reference).graph();
            graph.validateLimits(
                    new GraphLimits(
                            limits.maxNodes(),
                            limits.maxEdges(),
                            limits.maxTasks(),
                            limits.maxTasksPerNode(),
                            limits.maxIdentifierLength(),
                            limits.maxBindings()));
            return graph;
        } catch (IllegalArgumentException failure) {
            if (failure instanceof GraphDefinitionException classified)
                throw new GraphDefinitionException(
                        classified.reason(),
                        path.toString(),
                        "Invalid referenced graph capability or limits");
            throw error(path, "Unknown graph or mismatched published identity");
        }
    }

    private ConfigurationSchema schema(JsonNode definition, JsonPointer path) {
        try {
            return ConfigurationSchema.of(definition.toString());
        } catch (IllegalArgumentException failure) {
            throw error(path, "Invalid data schema");
        }
    }

    private Map<String, ValueBinding> bindings(
            JsonNode definition,
            JsonPointer path,
            boolean allowLocal,
            List<ReferenceLocation> references) {
        if (!definition.isObject()) throw error(path, "Expected a binding object");
        if (definition.size() > limits.maxBindings()) throw limit(path, "Binding limit exceeded");
        Map<String, ValueBinding> result = new LinkedHashMap<>();
        var entries = definition.fields();
        while (entries.hasNext()) {
            var entry = entries.next();
            JsonPointer itemPath = path.appendProperty(entry.getKey());
            if (entry.getKey().isBlank() || entry.getKey().length() > 256)
                throw error(itemPath, "Invalid binding target");
            JsonNode item = entry.getValue();
            fields(item, Set.of("from", "node", "key", "required"), itemPath);
            String from = identifier(item.get("from"), itemPath.appendProperty("from"));
            ValueReference.Source source =
                    switch (from) {
                        case "parameter" -> ValueReference.Source.PARAMETER;
                        case "output" -> ValueReference.Source.NODE_OUTPUT;
                        case "result" -> ValueReference.Source.NODE_RESULT;
                        case "localOutput" -> ValueReference.Source.LOCAL_OUTPUT;
                        case "localResult" -> ValueReference.Source.LOCAL_RESULT;
                        default ->
                                throw error(
                                        itemPath.appendProperty("from"), "Unknown binding source");
                    };
            if (!allowLocal
                    && (source == ValueReference.Source.LOCAL_OUTPUT
                            || source == ValueReference.Source.LOCAL_RESULT))
                throw error(
                        itemPath.appendProperty("from"),
                        "Local source is only valid in node output mapping");
            boolean external =
                    source == ValueReference.Source.NODE_OUTPUT
                            || source == ValueReference.Source.NODE_RESULT;
            String node =
                    external ? identifier(item.get("node"), itemPath.appendProperty("node")) : null;
            if (!external && item.has("node"))
                throw error(itemPath.appendProperty("node"), "Unexpected node reference");
            if (item.has("key") && !item.get("key").isNull() && !item.get("key").isTextual())
                throw error(
                        itemPath.appendProperty("key"),
                        "Expected a string key or null default slot");
            String key = item.hasNonNull("key") ? item.get("key").textValue() : null;
            if (key != null && key.length() > 65_536)
                throw limit(itemPath.appendProperty("key"), "Binding key limit exceeded");
            if (item.has("required") && !item.get("required").isBoolean())
                throw error(itemPath.appendProperty("required"), "Expected a boolean");
            ValueReference reference = new ValueReference(source, node, key);
            result.put(
                    entry.getKey(),
                    new ValueBinding(
                            reference,
                            !item.has("required") || item.get("required").booleanValue()));
            references.add(new ReferenceLocation(reference, itemPath));
        }
        return result;
    }

    private static void array(JsonNode node, JsonPointer path) {
        if (node == null || !node.isArray()) throw error(path, "Expected an array");
    }

    private static Object freeze(Object value, JsonPointer path) {
        if (value == null) throw error(path, "Config values must not be null");
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>();
            map.forEach(
                    (key, child) ->
                            copy.put(
                                    (String) key,
                                    freeze(child, path.appendProperty((String) key))));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) {
            List<Object> copy = new ArrayList<>();
            for (int index = 0; index < list.size(); index++)
                copy.add(freeze(list.get(index), path.appendIndex(index)));
            return List.copyOf(copy);
        }
        return value;
    }

    private String identifier(JsonNode node, JsonPointer path) {
        if (node == null || !node.isTextual() || node.textValue().isBlank()) {
            throw error(path, "Expected a nonblank identifier");
        }
        if (node.textValue().length() > limits.maxIdentifierLength())
            throw limit(path, "Identifier limit exceeded");
        return node.textValue();
    }

    private static void fields(JsonNode node, Set<String> allowed, JsonPointer path) {
        if (node == null || !node.isObject()) throw error(path, "Expected a JSON object");
        Set<String> names = new HashSet<>();
        node.fieldNames().forEachRemaining(names::add);
        names.removeAll(allowed);
        if (!names.isEmpty()) throw error(path, "Unknown fields");
    }

    private static IllegalArgumentException error(JsonPointer path, String message) {
        return new GraphDefinitionException(
                merak.api.GraphEvolutionException.Reason.INVALID_DOCUMENT,
                path.toString(),
                message);
    }

    private static IllegalArgumentException limit(JsonPointer path, String message) {
        return new GraphDefinitionException(
                merak.api.GraphEvolutionException.Reason.LIMIT, path.toString(), message);
    }
}
