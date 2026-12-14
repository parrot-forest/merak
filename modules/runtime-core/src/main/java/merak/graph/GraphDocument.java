package merak.graph;

import merak.api.Values;
import merak.internal.ExpansionValues;
import merak.internal.JsonConfiguration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Executable graph data; never contains a task instance, factory, executor or engine. */
public final class GraphDocument {
    public static final int DOCUMENT_VERSION = 1;
    private final Values graph;
    private final Values envelope;
    private final String contentHash;
    private final int bytes;

    private GraphDocument(Values definition) {
        graph = JsonConfiguration.freeze(definition);
        if (!(graph.get("schemaVersion").orElse(null) instanceof Integer version)
                || version != ActorAgentGraph.SCHEMA_VERSION)
            throw new IllegalArgumentException(
                    "Graph document requires an explicit supported graph schema version");
        var data = new java.util.LinkedHashMap<String, Object>();
        data.put("documentVersion", DOCUMENT_VERSION);
        data.put("graph", graph.asMap());
        envelope = JsonConfiguration.freeze(Values.copyOf(data));
        bytes =
                ExpansionValues.bytes(
                        envelope.asMap(), GraphCompilerLimits.defaults().maxDocumentBytes());
        contentHash = JsonConfiguration.fingerprint(envelope);
    }

    /** Freezes an ordinary schemaVersion=1 graph document, retaining configuration number types. */
    public static GraphDocument of(Values graph) {
        return new GraphDocument(Objects.requireNonNull(graph, "graph"));
    }

    /** Parses the versioned envelope using the strict JSON {@link GraphDocumentCodec}. */
    public static GraphDocument parse(String json) {
        return parse(json, JsonGraphParser.codec());
    }

    /** Parses a graph document using any format-specific {@link GraphDocumentCodec} (JSON, Scheme, etc.). */
    public static GraphDocument parse(String source, GraphDocumentCodec codec) {
        return parse(source, codec, GraphCompilerLimits.defaults());
    }

    /** Parses a graph document using any {@link GraphDocumentCodec} and explicit {@link GraphCompilerLimits}. */
    public static GraphDocument parse(
            String source, GraphDocumentCodec codec, GraphCompilerLimits limits) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(limits, "limits");
        return codec.decodeDocument(source, limits);
    }

    public static GraphDocument fromValues(Values data) {
        Values frozen = JsonConfiguration.freeze(data);
        if (!frozen.asMap().keySet().equals(Set.of("documentVersion", "graph"))
                || !(frozen.get("documentVersion").orElse(null) instanceof Integer version)
                || version != DOCUMENT_VERSION
                || !(frozen.get("graph").orElse(null) instanceof Map<?, ?>))
            throw new IllegalArgumentException("Invalid graph document envelope");
        @SuppressWarnings("unchecked")
        var definition = (Map<String, Object>) frozen.get("graph").orElseThrow();
        return of(Values.copyOf(definition));
    }

    public Values graph() {
        return graph;
    }

    public Values toValues() {
        return envelope;
    }

    public String contentHash() {
        return contentHash;
    }

    public int documentBytes() {
        return bytes;
    }

    /** Pure compilation. Execution permission and runtime resource admission remain separate. */
    public ActorAgentGraph compile(TaskRegistry registry) {
        return compile(registry, GraphCompilerLimits.defaults(), null);
    }

    public ActorAgentGraph compile(
            TaskRegistry registry, GraphCompilerLimits limits, GraphRegistry graphs) {
        return compile(registry, limits, graphs, null);
    }

    public ActorAgentGraph compile(
            TaskRegistry registry, JsonGraphParser.Limits limits, GraphRegistry graphs) {
        return compile(registry, Objects.requireNonNull(limits, "limits").toCompilerLimits(), graphs, null);
    }

    ActorAgentGraph compile(
            TaskRegistry registry,
            GraphCompilerLimits limits,
            GraphRegistry graphs,
            GraphEvolutionPolicy inheritedEvolution) {
        Objects.requireNonNull(limits, "limits");
        if (bytes > limits.maxDocumentBytes())
            throw new IllegalArgumentException("Graph document envelope exceeds byte limit");
        var compiled =
                new GraphDocumentCompiler(
                                Objects.requireNonNull(registry, "registry").snapshot(),
                                limits,
                                graphs == null ? null : graphs.snapshot(),
                                inheritedEvolution)
                        .compile(graph);
        var visited = Collections.newSetFromMap(new IdentityHashMap<ActorAgentGraph, Boolean>());
        requireVersionedBindings(compiled, visited);
        return compiled;
    }

    private static void requireVersionedBindings(
            ActorAgentGraph graph, Set<ActorAgentGraph> visited) {
        if (!visited.add(graph)) return;
        for (var node : graph.nodes().values()) {
            for (var factory : node.pipeline())
                if (!(factory instanceof TaskBinding binding))
                    throw new IllegalArgumentException(
                            "Executable graph documents require exact versioned task bindings");
            node.fanOuts()
                    .values()
                    .forEach(definition -> requireVersionedBindings(definition.graph(), visited));
            node.loops()
                    .values()
                    .forEach(definition -> requireVersionedBindings(definition.graph(), visited));
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof GraphDocument document && contentHash.equals(document.contentHash);
    }

    @Override
    public int hashCode() {
        return contentHash.hashCode();
    }

    @Override
    public String toString() {
        return "GraphDocument{version="
                + DOCUMENT_VERSION
                + ", bytes="
                + bytes
                + ", hash="
                + contentHash
                + '}';
    }
}
