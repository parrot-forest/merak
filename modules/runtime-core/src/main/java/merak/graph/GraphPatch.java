package merak.graph;

import merak.api.Values;
import merak.internal.ExpansionValues;
import merak.internal.JsonConfiguration;
import java.util.*;

/** Frozen structural transaction. Operations are validated together against the final topology. */
public final class GraphPatch {
    public static final int PATCH_VERSION = 1;
    private final Values envelope;
    private final List<Values> operations;
    private final String hash;
    private final int bytes;

    record Candidate(
            ActorAgentGraph graph,
            Set<String> boundNodes,
            Set<String> replacedNodes,
            Set<String> touchedNodes) {}

    private GraphPatch(Values data) {
        envelope = JsonConfiguration.freeze(Objects.requireNonNull(data));
        requireFields(envelope, Set.of("patchVersion", "operations"));
        if (!(envelope.get("patchVersion").orElse(null) instanceof Integer version)
                || version != PATCH_VERSION)
            throw new IllegalArgumentException("Unsupported graph patch version");
        var raw = envelope.require("operations", List.class);
        if (raw.isEmpty()) throw new IllegalArgumentException("Graph patch cannot be empty");
        var parsed = new ArrayList<Values>();
        for (var entry : raw) {
            var op = object(entry);
            String kind = op.require("op", String.class);
            switch (kind) {
                case "addNode", "replaceNode" -> {
                    requireFields(op, Set.of("op", "node"));
                    nodeId(object(op.get("node").orElseThrow()));
                }
                case "removeNode" -> {
                    requireFields(op, Set.of("op", "id"));
                    id(op.get("id").orElseThrow());
                }
                case "addEdge", "removeEdge" -> {
                    requireFields(op, Set.of("op", "source", "target"));
                    id(op.get("source").orElseThrow());
                    id(op.get("target").orElseThrow());
                }
                case "updateBindings" -> {
                    requireFields(op, Set.of("op", "id", "bindings"));
                    id(op.get("id").orElseThrow());
                    adjustment(object(op.get("bindings").orElseThrow()));
                }
                case "replaceRegion" -> {
                    requireFields(op, Set.of("op", "remove", "nodes", "reconnect"));
                    var remove = op.require("remove", List.class);
                    var nodes = op.require("nodes", List.class);
                    var reconnect = op.require("reconnect", Map.class);
                    if (remove.isEmpty() || nodes.isEmpty())
                        throw new IllegalArgumentException(
                                "Region requires explicit old and new nodes");
                    remove.forEach(GraphPatch::id);
                    nodes.forEach(node -> nodeId(object(node)));
                    reconnect.forEach(
                            (target, bindings) -> {
                                id(target);
                                adjustment(object(bindings));
                            });
                }
                default -> throw new IllegalArgumentException("Unknown graph patch operation");
            }
            parsed.add(op);
        }
        operations = List.copyOf(parsed);
        bytes =
                ExpansionValues.bytes(
                        envelope.asMap(), GraphCompilerLimits.defaults().maxDocumentBytes());
        hash = JsonConfiguration.fingerprint(envelope);
    }

    public static GraphPatch of(Values data) {
        return new GraphPatch(data);
    }

    public static GraphPatch parse(String json) {
        return parse(json, JsonGraphParser.codec());
    }

    /** Parses a structural graph patch using any format-specific {@link GraphDocumentCodec}. */
    public static GraphPatch parse(String source, GraphDocumentCodec codec) {
        return parse(source, codec, GraphCompilerLimits.defaults());
    }

    /** Parses a structural graph patch using any {@link GraphDocumentCodec} and explicit limits. */
    public static GraphPatch parse(
            String source, GraphDocumentCodec codec, GraphCompilerLimits limits) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(limits, "limits");
        return codec.decodePatch(source, limits);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Values toValues() {
        return envelope;
    }

    public String contentHash() {
        return hash;
    }

    public int documentBytes() {
        return bytes;
    }

    public int operationCount() {
        return operations.size();
    }

    Candidate compile(ActorAgentGraph base, GraphDocumentCompiler compiler) {
        var removed = new LinkedHashSet<String>();
        var bound = new LinkedHashSet<String>();
        var replaced = new LinkedHashSet<String>();
        var touched = new LinkedHashSet<String>();
        var definitions = new ArrayList<Map<String, Object>>();
        for (var op : operations)
            switch (op.require("op", String.class)) {
                case "addNode", "replaceNode" -> {
                    var node = object(op.get("node").orElseThrow());
                    String nodeId = nodeId(node);
                    boolean replacing = op.require("op", String.class).equals("replaceNode");
                    if (base.nodes().containsKey(nodeId) != replacing
                            || !bound.add(nodeId)
                            || removed.contains(nodeId))
                        throw new IllegalArgumentException("Conflicting node operation");
                    if (replacing) {
                        removed.add(nodeId);
                        replaced.add(nodeId);
                    }
                    touched.add(nodeId);
                    definitions.add(node.asMap());
                }
                case "removeNode" ->
                        remove(base, id(op.get("id").orElseThrow()), removed, bound, touched);
                case "replaceRegion" -> {
                    for (var raw : op.require("remove", List.class))
                        remove(base, id(raw), removed, bound, touched);
                    for (var raw : op.require("nodes", List.class)) {
                        var node = object(raw);
                        String nodeId = nodeId(node);
                        if (base.nodes().containsKey(nodeId) && !removed.contains(nodeId)
                                || !bound.add(nodeId))
                            throw new IllegalArgumentException("Conflicting region node");
                        if (base.nodes().containsKey(nodeId)) replaced.add(nodeId);
                        touched.add(nodeId);
                        definitions.add(node.asMap());
                    }
                }
                default -> {}
            }
        var document = Values.copyOf(Map.of("schemaVersion", 1, "nodes", definitions));
        var graph =
                compiler.compileOverlay(
                        document,
                        base,
                        removed,
                        nodes -> {
                            var merged = new LinkedHashMap<String, ActorAgentGraph.Node>();
                            nodes.forEach(node -> merged.put(node.id(), node));
                            var removedEdges = new LinkedHashSet<List<String>>();
                            for (var op : operations)
                                switch (op.require("op", String.class)) {
                                    case "addEdge", "removeEdge" -> {
                                        String source = id(op.get("source").orElseThrow()),
                                                target = id(op.get("target").orElseThrow());
                                        boolean adding =
                                                op.require("op", String.class).equals("addEdge");
                                        if (adding && !merged.containsKey(source)
                                                || !merged.containsKey(target))
                                            throw new IllegalArgumentException(
                                                    "Unknown patch edge node");
                                        var original = merged.get(target);
                                        var dependencies =
                                                new LinkedHashSet<>(original.dependencies());
                                        if (adding
                                                ? !dependencies.add(source)
                                                : !dependencies.remove(source))
                                            throw new IllegalArgumentException(
                                                    "Invalid patch edge transition");
                                        var adjusted =
                                                new ActorAgentGraph.Node(
                                                        target,
                                                        dependencies,
                                                        original.pipeline(),
                                                        original.bindings(),
                                                        original.executionPolicy(),
                                                        original.controls(),
                                                        original.fanOuts(),
                                                        original.loops(),
                                                        original.evolutionPolicy());
                                        if (adding) removedEdges.remove(List.of(source, target));
                                        else removedEdges.add(List.of(source, target));
                                        merged.put(target, adjusted);
                                        touched.add(target);
                                    }
                                    case "updateBindings" ->
                                            adjust(
                                                    merged,
                                                    id(op.get("id").orElseThrow()),
                                                    object(op.get("bindings").orElseThrow()),
                                                    compiler,
                                                    touched);
                                    case "replaceRegion" ->
                                            op.require("reconnect", Map.class)
                                                    .forEach(
                                                            (target, bindings) ->
                                                                    adjust(
                                                                            merged,
                                                                            id(target),
                                                                            object(bindings),
                                                                            compiler,
                                                                            touched));
                                    default -> {}
                                }
                            for (var edge : removedEdges)
                                if (merged.get(edge.get(1)).dependencies().contains(edge.get(0)))
                                    throw new IllegalArgumentException(
                                            "Removed edge still supplies a binding");
                            return List.copyOf(merged.values());
                        });
        return new Candidate(graph, Set.copyOf(bound), Set.copyOf(replaced), Set.copyOf(touched));
    }

    private static void remove(
            ActorAgentGraph base,
            String id,
            Set<String> removed,
            Set<String> bound,
            Set<String> touched) {
        if (!base.nodes().containsKey(id) || !removed.add(id) || bound.contains(id))
            throw new IllegalArgumentException("Invalid node removal");
        touched.add(id);
    }

    private static void adjust(
            Map<String, ActorAgentGraph.Node> nodes,
            String id,
            Values bindings,
            GraphDocumentCompiler compiler,
            Set<String> touched) {
        var original = nodes.get(id);
        if (original == null) throw new IllegalArgumentException("Unknown binding target");
        nodes.put(id, compiler.adjustBindings(original, bindings));
        touched.add(id);
    }

    private static void adjustment(Values value) {
        if (value.size() == 0
                || !Set.of(
                                "dependsOn",
                                "inputBindings",
                                "outputMapping",
                                "inputSchema",
                                "outputSchema")
                        .containsAll(value.asMap().keySet()))
            throw new IllegalArgumentException("Invalid binding adjustment");
    }

    private static void requireFields(Values value, Set<String> fields) {
        if (!value.asMap().keySet().equals(fields))
            throw new IllegalArgumentException("Invalid patch fields");
    }

    private static String nodeId(Values node) {
        return id(node.get("id").orElseThrow());
    }

    private static String id(Object raw) {
        if (!(raw instanceof String id) || id.length() > 256 || !id.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid patch node id");
        return id;
    }

    private static Values object(Object raw) {
        if (!(raw instanceof Map<?, ?> map))
            throw new IllegalArgumentException("Expected patch object");
        var result = new LinkedHashMap<String, Object>();
        map.forEach((key, value) -> result.put(idKey(key), value));
        return Values.copyOf(result);
    }

    private static String idKey(Object raw) {
        if (!(raw instanceof String value))
            throw new IllegalArgumentException("Expected property name");
        return value;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof GraphPatch patch && hash.equals(patch.hash);
    }

    @Override
    public int hashCode() {
        return hash.hashCode();
    }

    @Override
    public String toString() {
        return "GraphPatch{operations=" + operations.size() + ", hash=" + hash + '}';
    }

    public static final class Builder {
        private final List<Map<String, Object>> operations = new ArrayList<>();

        private Builder() {}

        public Builder addNode(Values node) {
            operations.add(operation("addNode", "node", node.asMap()));
            return this;
        }

        public Builder replaceNode(Values node) {
            operations.add(operation("replaceNode", "node", node.asMap()));
            return this;
        }

        public Builder removeNode(String id) {
            operations.add(operation("removeNode", "id", id));
            return this;
        }

        public Builder addEdge(String source, String target) {
            operations.add(operation("addEdge", "source", source, "target", target));
            return this;
        }

        public Builder removeEdge(String source, String target) {
            operations.add(operation("removeEdge", "source", source, "target", target));
            return this;
        }

        public Builder updateBindings(String id, Values bindings) {
            operations.add(operation("updateBindings", "id", id, "bindings", bindings.asMap()));
            return this;
        }

        public Builder replaceRegion(
                Set<String> remove, List<Values> nodes, Map<String, Values> reconnect) {
            var bindings = new LinkedHashMap<String, Object>();
            reconnect.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> bindings.put(entry.getKey(), entry.getValue().asMap()));
            operations.add(
                    operation(
                            "replaceRegion",
                            "remove",
                            remove.stream().sorted().toList(),
                            "nodes",
                            nodes.stream().map(Values::asMap).toList(),
                            "reconnect",
                            bindings));
            return this;
        }

        public GraphPatch build() {
            var data = new LinkedHashMap<String, Object>();
            data.put("patchVersion", PATCH_VERSION);
            data.put("operations", List.copyOf(operations));
            return of(Values.copyOf(data));
        }

        private static Map<String, Object> operation(String name, Object... fields) {
            var row = new LinkedHashMap<String, Object>();
            row.put("op", name);
            for (int i = 0; i < fields.length; i += 2)
                row.put((String) fields[i], Objects.requireNonNull(fields[i + 1]));
            return row;
        }
    }
}
