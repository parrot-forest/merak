package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import java.util.*;

/** Immutable owner topology revision; preparing a candidate never changes the current revision. */
final class RuntimeTopology {
    record NodeVersion(UUID instanceId, long declarationIndex, long generation) {
        NodeVersion {
            Objects.requireNonNull(instanceId);
            if (declarationIndex < 0 || generation < 0)
                throw new IllegalArgumentException("Negative node version");
        }
    }

    record Tombstone(UUID instanceId, long declarationIndex, String nodeId, long generation) {
        static Tombstone of(String id, NodeVersion node) {
            return new Tombstone(node.instanceId(), node.declarationIndex(), id, node.generation());
        }
    }

    record Change(
            RuntimeTopology before,
            RuntimeTopology after,
            Set<String> changed,
            Set<String> added,
            Set<String> removed) {
        Change {
            changed = Set.copyOf(changed);
            added = Set.copyOf(added);
            removed = Set.copyOf(removed);
        }
    }

    private final ActorAgentGraph graph;
    private final long revision, nextDeclarationIndex;
    private final Map<String, NodeVersion> nodes;
    private final Map<UUID, Tombstone> tombstones;

    RuntimeTopology(ActorAgentGraph graph) {
        this.graph = Objects.requireNonNull(graph);
        revision = 0;
        var nodes = new LinkedHashMap<String, NodeVersion>();
        long index = 0;
        for (var id : graph.nodes().keySet())
            nodes.put(id, new NodeVersion(UUID.randomUUID(), index++, 0));
        this.nodes = Collections.unmodifiableMap(nodes);
        nextDeclarationIndex = index;
        tombstones = Map.of();
    }

    private RuntimeTopology(
            ActorAgentGraph graph,
            long revision,
            long next,
            Map<String, NodeVersion> nodes,
            Map<UUID, Tombstone> tombstones) {
        this.graph = graph;
        this.revision = revision;
        nextDeclarationIndex = next;
        this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        this.tombstones = Collections.unmodifiableMap(new LinkedHashMap<>(tombstones));
    }

    ActorAgentGraph graph() {
        return graph;
    }

    long revision() {
        return revision;
    }

    Map<String, NodeVersion> nodes() {
        return nodes;
    }

    Map<UUID, Tombstone> tombstones() {
        return tombstones;
    }

    long nextDeclarationIndex() {
        return nextDeclarationIndex;
    }

    static Set<String> changedNodes(
            ActorAgentGraph before, ActorAgentGraph after, Set<String> explicitlyReplaced) {
        var changed = new LinkedHashSet<String>();
        before.nodes()
                .forEach(
                        (id, node) -> {
                            var next = after.nodes().get(id);
                            if (next == null
                                    || explicitlyReplaced.contains(id)
                                    || !sameDefinition(node, next)) changed.add(id);
                        });
        after.nodes().keySet().stream()
                .filter(id -> !before.nodes().containsKey(id))
                .forEach(changed::add);
        return changed;
    }

    static RuntimeTopology restore(ActorAgentGraph graph, TopologyCheckpoint.Image image) {
        var active = new LinkedHashMap<String, NodeVersion>();
        image.active()
                .forEach(
                        (id, node) ->
                                active.put(
                                        id,
                                        new NodeVersion(
                                                node.instanceId(),
                                                node.declarationIndex(),
                                                node.generation())));
        var retired = new LinkedHashMap<UUID, Tombstone>();
        image.retired()
                .forEach(
                        (id, node) ->
                                retired.put(
                                        id,
                                        new Tombstone(
                                                id,
                                                node.declarationIndex(),
                                                node.node().identity().nodeId(),
                                                node.node().identity().generation())));
        return new RuntimeTopology(
                graph, image.revision(), image.nextDeclarationIndex(), active, retired);
    }

    Change prepare(
            ActorAgentGraph candidate,
            long expectedRevision,
            String source,
            Map<String, NodeSnapshot> states,
            Set<String> explicitlyReplaced) {
        return prepare(candidate, expectedRevision, source, states, explicitlyReplaced, Set.of());
    }

    Change prepare(
            ActorAgentGraph candidate,
            long expectedRevision,
            String source,
            Map<String, NodeSnapshot> states,
            Set<String> explicitlyReplaced,
            Set<String> revocableQueued) {
        return prepare(
                candidate,
                expectedRevision,
                source,
                states,
                explicitlyReplaced,
                revocableQueued,
                Map.of());
    }

    Change prepare(
            ActorAgentGraph candidate,
            long expectedRevision,
            String source,
            Map<String, NodeSnapshot> states,
            Set<String> explicitlyReplaced,
            Set<String> revocableQueued,
            Map<String, AttemptIdentity> confirmedStops) {
        Objects.requireNonNull(candidate);
        Objects.requireNonNull(states);
        Objects.requireNonNull(explicitlyReplaced);
        if (expectedRevision != revision)
            throw reject(GraphEvolutionException.Reason.REVISION_CONFLICT);
        if (!nodes.containsKey(source)
                || !candidate.nodes().containsKey(source)
                || explicitlyReplaced.contains(source))
            throw reject(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        if (!states.keySet().equals(nodes.keySet())
                || explicitlyReplaced.stream()
                        .anyMatch(
                                id -> !nodes.containsKey(id) || !candidate.nodes().containsKey(id)))
            throw reject(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        if (!graph.inputSchema().equals(candidate.inputSchema()))
            throw reject(GraphEvolutionException.Reason.INPUT_CONTRACT);
        var sourceState = states.get(source);
        if (sourceState.attemptsStarted() == 0
                || sourceState.state() != NodeState.RUNNING
                        && sourceState.state() != NodeState.CHILD_WAIT)
            throw reject(GraphEvolutionException.Reason.STALE_ATTEMPT);
        var changed = changedNodes(graph, candidate, explicitlyReplaced);
        var removed = new LinkedHashSet<String>();
        var added = new LinkedHashSet<String>();
        var next = new LinkedHashMap<String, NodeVersion>();
        var history = new LinkedHashMap<>(tombstones);
        long declaration = nextDeclarationIndex;
        for (var entry : nodes.entrySet()) {
            String id = entry.getKey();
            var current = entry.getValue();
            var replacement = candidate.nodes().get(id);
            var state = states.get(id);
            if (!id.equals(state.identity().nodeId())
                    || state.identity().generation() != current.generation())
                throw reject(GraphEvolutionException.Reason.INVALID_BOUNDARY);
            if (!state.identity().runId().equals(sourceState.identity().runId())
                    || !state.identity().path().equals(sourceState.identity().path())
                    || state.identity().iteration() != sourceState.identity().iteration())
                throw reject(GraphEvolutionException.Reason.INVALID_BOUNDARY);
            boolean altered = changed.contains(id);
            if (!altered) {
                next.put(id, current);
                continue;
            }
            boolean queued =
                    revocableQueued.contains(id)
                            && state.state() == NodeState.QUEUED
                            && state.attemptsStarted() == 1
                            && state.latestAttempt().orElseThrow().state() == AttemptState.QUEUED;
            boolean stopped =
                    state.state() == NodeState.CANCELLED
                            && state.latestAttempt()
                                    .filter(
                                            attempt ->
                                                    (attempt.state() == AttemptState.CANCELLED
                                                                    || attempt.state()
                                                                            == AttemptState.FAILED
                                                                    || attempt.state()
                                                                            == AttemptState
                                                                                    .TIMED_OUT)
                                                            && attempt.identity()
                                                                    .equals(confirmedStops.get(id)))
                                    .isPresent();
            if (id.equals(source)
                    || !queued
                            && !stopped
                            && (state.attemptsStarted() != 0
                                    || state.state() != NodeState.PENDING
                                            && state.state() != NodeState.READY))
                throw reject(GraphEvolutionException.Reason.TARGET_STARTED);
            history.put(current.instanceId(), Tombstone.of(id, current));
            if (replacement == null) {
                removed.add(id);
                continue;
            }
            next.put(
                    id,
                    new NodeVersion(
                            UUID.randomUUID(),
                            declaration++,
                            Math.incrementExact(current.generation())));
        }
        for (var node : candidate.nodes().values())
            if (!nodes.containsKey(node.id())) {
                long generation =
                        history.values().stream()
                                .filter(old -> old.nodeId().equals(node.id()))
                                .mapToLong(Tombstone::generation)
                                .max()
                                .stream()
                                .map(Math::incrementExact)
                                .findFirst()
                                .orElse(0);
                added.add(node.id());
                next.put(node.id(), new NodeVersion(UUID.randomUUID(), declaration++, generation));
            }
        if (changed.isEmpty()) throw reject(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        // Existing declaration order is stable; replacements and additions are appended
        // monotonically.
        var ordered = new LinkedHashMap<String, NodeVersion>();
        next.entrySet().stream()
                .sorted(Comparator.comparingLong(entry -> entry.getValue().declarationIndex()))
                .forEach(entry -> ordered.put(entry.getKey(), entry.getValue()));
        var merged =
                candidate.withNodes(ordered.keySet().stream().map(candidate.nodes()::get).toList());
        return new Change(
                this,
                new RuntimeTopology(
                        merged, Math.incrementExact(revision), declaration, ordered, history),
                changed,
                added,
                removed);
    }

    static boolean sameDefinition(ActorAgentGraph.Node left, ActorAgentGraph.Node right) {
        if (left == right) return true;
        return left.id().equals(right.id())
                && left.dependencies().equals(right.dependencies())
                && sameFactories(left.pipeline(), right.pipeline())
                && left.bindings().equals(right.bindings())
                && left.executionPolicy().equals(right.executionPolicy())
                && left.controls().equals(right.controls())
                && left.fanOuts().equals(right.fanOuts())
                && left.loops().equals(right.loops())
                && left.evolutionPolicy().equals(right.evolutionPolicy());
    }

    private static boolean sameFactories(List<?> left, List<?> right) {
        if (left.size() != right.size()) return false;
        for (int index = 0; index < left.size(); index++)
            if (left.get(index) != right.get(index)) return false;
        return true;
    }

    private static GraphEvolutionException reject(GraphEvolutionException.Reason reason) {
        return new GraphEvolutionException(reason);
    }
}
