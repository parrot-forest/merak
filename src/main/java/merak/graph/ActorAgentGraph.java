package merak.graph;

import merak.api.Task;

import java.util.ArrayDeque;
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
    private final Map<String, Node> nodes;

    private ActorAgentGraph(Map<String, Node> nodes) {
        if (nodes.isEmpty()) throw new IllegalArgumentException("Graph must contain a node");
        this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        validate();
    }

    public static Builder builder() { return new Builder(); }
    public Map<String, Node> nodes() { return nodes; }

    private void validate() {
        Map<String, Integer> degree = new LinkedHashMap<>();
        Map<String, List<String>> successors = new LinkedHashMap<>();
        nodes.keySet().forEach(id -> successors.put(id, new ArrayList<>()));
        nodes.forEach((id, node) -> {
            degree.put(id, node.dependencies().size());
            node.dependencies().forEach(dependency -> {
                if (!nodes.containsKey(dependency)) throw new IllegalArgumentException("Unknown dependency: " + dependency);
                successors.get(dependency).add(id);
            });
        });
        ArrayDeque<String> ready = new ArrayDeque<>();
        degree.forEach((id, count) -> { if (count == 0) ready.add(id); });
        int visited = 0;
        while (!ready.isEmpty()) {
            String id = ready.remove();
            visited++;
            for (String successor : successors.get(id)) {
                if (degree.compute(successor, (key, count) -> count - 1) == 0) ready.add(successor);
            }
        }
        if (visited != nodes.size()) throw new IllegalArgumentException("Graph contains a cycle");
    }

    public record Node(String id, Set<String> dependencies, List<Supplier<? extends Task>> pipeline) {
        public Node {
            if (id == null || !id.matches("[A-Za-z0-9_.-]+")) throw new IllegalArgumentException("Invalid node id: " + id);
            dependencies = Collections.unmodifiableSet(new LinkedHashSet<>(Objects.requireNonNull(dependencies, "dependencies")));
            dependencies.forEach(dependency -> Objects.requireNonNull(dependency, "dependency"));
            pipeline = List.copyOf(Objects.requireNonNull(pipeline, "pipeline"));
            if (pipeline.isEmpty()) throw new IllegalArgumentException("Node pipeline must contain a task");
        }
    }

    public static final class Builder {
        private final Map<String, Node> nodes = new LinkedHashMap<>();

        private Builder() { }

        @SafeVarargs
        public final Builder node(String id, List<String> dependencies, Supplier<? extends Task>... tasks) {
            Objects.requireNonNull(dependencies, "dependencies");
            if (new LinkedHashSet<>(dependencies).size() != dependencies.size()) {
                throw new IllegalArgumentException("Duplicate dependency for node: " + id);
            }
            List<Supplier<? extends Task>> pipeline = new ArrayList<>();
            for (Supplier<? extends Task> task : tasks) pipeline.add(task);
            Node node = new Node(id, new LinkedHashSet<>(dependencies), pipeline);
            if (nodes.putIfAbsent(id, node) != null) throw new IllegalArgumentException("Duplicate node: " + id);
            return this;
        }

        public ActorAgentGraph build() { return new ActorAgentGraph(nodes); }
    }
}
