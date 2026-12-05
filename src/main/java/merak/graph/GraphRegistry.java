package merak.graph;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/** 有界内存发布表：版本只增，校验后原子发布及切换alias，历史版本保持可解析。 */
public final class GraphRegistry {
    private record Key(String graphId, String version) {}

    private record Alias(String graphId, String name) {}

    private record State(Map<Key, PublishedGraph> versions, Map<Alias, Key> aliases) {
        State {
            versions = Collections.unmodifiableMap(new LinkedHashMap<>(versions));
            aliases = Collections.unmodifiableMap(new LinkedHashMap<>(aliases));
        }
    }

    private final AtomicReference<State> state;
    private final int maxVersions, maxAliases;
    private final boolean readOnly;

    public GraphRegistry() {
        this(10_000, 10_000);
    }

    public GraphRegistry(int maxVersions, int maxAliases) {
        this(new State(Map.of(), Map.of()), maxVersions, maxAliases, false);
    }

    private GraphRegistry(State state, int maxVersions, int maxAliases, boolean readOnly) {
        if (maxVersions < 1 || maxAliases < 0)
            throw new IllegalArgumentException("Invalid graph registry limits");
        this.state = new AtomicReference<>(state);
        this.maxVersions = maxVersions;
        this.maxAliases = maxAliases;
        this.readOnly = readOnly;
    }

    public GraphRegistry snapshot() {
        return new GraphRegistry(state.get(), maxVersions, maxAliases, true);
    }

    /** 维护窗口中替换注册表：保留显式运行引用及全部alias目标；原表和历史快照不变。 */
    public GraphRegistry copyRetaining(java.util.Collection<GraphReference> required) {
        Objects.requireNonNull(required, "required");
        if (required.size() > maxVersions)
            throw new IllegalArgumentException("Too many retained graph references");
        State current = state.get();
        var keys = new java.util.HashSet<Key>(current.aliases().values());
        for (var reference : required) {
            Objects.requireNonNull(reference, "reference");
            exact(current, reference);
            keys.add(key(reference));
        }
        var versions = new LinkedHashMap<Key, PublishedGraph>();
        current.versions()
                .forEach(
                        (key, graph) -> {
                            if (keys.contains(key)) versions.put(key, graph);
                        });
        return new GraphRegistry(
                new State(versions, current.aliases()), maxVersions, maxAliases, false);
    }

    private void writable() {
        if (readOnly)
            throw new UnsupportedOperationException("Graph registry snapshot is read-only");
    }

    public PublishedGraph publish(
            String graphId,
            String version,
            String handlerVersion,
            ActorAgentGraph graph,
            String alias) {
        writable();
        var prepared = PublishedGraph.prepare(graphId, version, handlerVersion, graph);
        publish(prepared, alias);
        return prepared;
    }

    public GraphRegistry publish(PublishedGraph graph) {
        return publish(graph, null);
    }

    public GraphRegistry publish(PublishedGraph graph, String alias) {
        writable();
        Objects.requireNonNull(graph, "graph");
        if (alias != null) TaskReference.requireName(alias, "alias");
        Key key = key(graph.reference());
        Alias target = alias == null ? null : new Alias(key.graphId(), alias);
        for (; ; ) {
            State current = state.get();
            if (current.versions().containsKey(key))
                throw new IllegalArgumentException("Graph version already published");
            if (current.versions().size() >= maxVersions)
                throw new IllegalStateException("Graph version capacity exceeded");
            var versions = new LinkedHashMap<>(current.versions());
            var aliases = new LinkedHashMap<>(current.aliases());
            versions.put(key, graph);
            if (target != null) aliases.put(target, key);
            if (aliases.size() > maxAliases)
                throw new IllegalStateException("Graph alias capacity exceeded");
            if (state.compareAndSet(current, new State(versions, aliases))) return this;
        }
    }

    public GraphRegistry activate(String alias, GraphReference reference) {
        writable();
        TaskReference.requireName(alias, "alias");
        Objects.requireNonNull(reference, "reference");
        Alias name = new Alias(reference.graphId(), alias);
        for (; ; ) {
            State current = state.get();
            exact(current, reference);
            var aliases = new LinkedHashMap<>(current.aliases());
            aliases.put(name, key(reference));
            if (aliases.size() > maxAliases)
                throw new IllegalStateException("Graph alias capacity exceeded");
            if (state.compareAndSet(current, new State(current.versions(), aliases))) return this;
        }
    }

    public boolean compareAndSetAlias(String alias, GraphReference expected, GraphReference next) {
        writable();
        TaskReference.requireName(alias, "alias");
        Objects.requireNonNull(next, "next");
        if (expected != null && !expected.graphId().equals(next.graphId()))
            throw new IllegalArgumentException("Alias graph identity mismatch");
        Alias name = new Alias(next.graphId(), alias);
        for (; ; ) {
            State current = state.get();
            exact(current, next);
            Key existing = current.aliases().get(name);
            GraphReference actual =
                    existing == null ? null : current.versions().get(existing).reference();
            if (!Objects.equals(expected, actual)) return false;
            var aliases = new LinkedHashMap<>(current.aliases());
            aliases.put(name, key(next));
            if (aliases.size() > maxAliases)
                throw new IllegalStateException("Graph alias capacity exceeded");
            if (state.compareAndSet(current, new State(current.versions(), aliases))) return true;
        }
    }

    public PublishedGraph resolve(GraphReference reference) {
        return exact(state.get(), Objects.requireNonNull(reference, "reference"));
    }

    public PublishedGraph resolveVersion(String graphId, String version) {
        TaskReference.requireName(graphId, "graphId");
        TaskReference.requireName(version, "graphVersion");
        return require(state.get().versions().get(new Key(graphId, version)));
    }

    public PublishedGraph resolveAlias(String graphId, String alias) {
        TaskReference.requireName(graphId, "graphId");
        TaskReference.requireName(alias, "alias");
        State current = state.get();
        Key key = current.aliases().get(new Alias(graphId, alias));
        return require(key == null ? null : current.versions().get(key));
    }

    public List<GraphReference> versions() {
        return state.get().versions().values().stream().map(PublishedGraph::reference).toList();
    }

    public Map<String, GraphReference> aliases(String graphId) {
        TaskReference.requireName(graphId, "graphId");
        State current = state.get();
        var aliases = new LinkedHashMap<String, GraphReference>();
        current.aliases()
                .forEach(
                        (name, key) -> {
                            if (name.graphId().equals(graphId))
                                aliases.put(name.name(), current.versions().get(key).reference());
                        });
        return Collections.unmodifiableMap(aliases);
    }

    private static Key key(GraphReference reference) {
        return new Key(reference.graphId(), reference.graphVersion());
    }

    private static PublishedGraph require(PublishedGraph graph) {
        if (graph == null) throw new IllegalArgumentException("Unknown published graph");
        return graph;
    }

    private static PublishedGraph exact(State state, GraphReference reference) {
        var graph = require(state.versions().get(key(reference)));
        if (!graph.reference().equals(reference))
            throw new IllegalArgumentException("Published graph identity mismatch");
        return graph;
    }

    public Selection selectVersion(String graphId, String version) {
        return new Selection(this, graphId, version, null, null);
    }

    public Selection selectAlias(String graphId, String alias) {
        return new Selection(this, graphId, null, alias, null);
    }

    public Selection select(GraphReference reference) {
        return new Selection(
                this,
                Objects.requireNonNull(reference, "reference").graphId(),
                null,
                null,
                reference);
    }

    /** 只保存查找条件，在接收提交时解析，不在任务或owner中调用宿主函数。 */
    public static final class Selection {
        private final GraphRegistry registry;
        private final String graphId, version, alias;
        private final GraphReference reference;

        private Selection(
                GraphRegistry registry,
                String graphId,
                String version,
                String alias,
                GraphReference reference) {
            TaskReference.requireName(graphId, "graphId");
            if (version != null) TaskReference.requireName(version, "graphVersion");
            if (alias != null) TaskReference.requireName(alias, "alias");
            this.registry = registry;
            this.graphId = graphId;
            this.version = version;
            this.alias = alias;
            this.reference = reference;
        }

        public PublishedGraph resolve() {
            return reference != null
                    ? registry.resolve(reference)
                    : version != null
                            ? registry.resolveVersion(graphId, version)
                            : registry.resolveAlias(graphId, alias);
        }

        @Override
        public String toString() {
            return "GraphSelection{exact="
                    + (reference != null)
                    + ", alias="
                    + (alias != null)
                    + '}';
        }
    }

    @Override
    public String toString() {
        State current = state.get();
        return "GraphRegistry{versions="
                + current.versions().size()
                + ", aliases="
                + current.aliases().size()
                + '}';
    }
}
