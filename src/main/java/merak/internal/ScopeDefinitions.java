package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 按真实接纳顺序恢复定义；不创建任务、不调度、不重新调用规划器。 */
final class ScopeDefinitions {
    record Revision(String path, long revision) {}

    record Definition(ActorAgentGraph graph, Map<String, Long> generations) {
        Definition {
            generations = ordered(generations);
        }
    }

    record Image(
            Map<String, ActorAgentGraph> initial,
            Map<String, ActorAgentGraph> current,
            Map<Revision, Definition> history) {
        Image {
            initial = ordered(initial);
            current = ordered(current);
            history = ordered(history);
        }

        ActorAgentGraph source(AttemptIdentity source, long revision) {
            var definition = history.get(new Revision(source.node().path(), revision));
            if (definition == null
                    || !Objects.equals(
                            definition.generations().get(source.node().nodeId()),
                            source.node().generation()))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            return definition.graph();
        }
    }

    private record Version(
            ActorAgentGraph graph,
            long revision,
            Map<String, Long> generations,
            Map<String, Long> history,
            long instances) {
        Version {
            generations = ordered(generations);
            history = ordered(history);
        }
    }

    private final ScopeHistoryCheckpoint.Image archive;
    private final EvolutionOperations operations;
    private final Map<String, ActorAgentGraph> initial = new LinkedHashMap<>();
    private final Map<String, NavigableMap<Long, Version>> versions = new LinkedHashMap<>();

    private ScopeDefinitions(ScopeHistoryCheckpoint.Image archive, EvolutionOperations operations) {
        this.archive = archive;
        this.operations = operations;
    }

    static Image restore(
            ActorAgentGraph root,
            ScopeHistoryCheckpoint.Image archive,
            EvolutionOperations operations) {
        try {
            return new ScopeDefinitions(archive, operations).restore(root);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        }
    }

    private Image restore(ActorAgentGraph root) {
        var rootScope = archive.scopes().get("/");
        if (rootScope == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
        seed(rootScope, root, root.graphReference().orElseThrow().handlerVersion());
        for (var entry : operations.admitted()) {
            var source = entry.source();
            var before = resolve(source.node().path());
            if (!Objects.equals(
                    before.generations().get(source.node().nodeId()), source.node().generation()))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var compiled = operations.recompileDefinition(entry, before.graph());
            var admission = entry.admission().orElseThrow();
            if (entry.mode() == GraphEvolutionMode.PATCH_SCOPE) {
                if (admission.beforeRevision() != before.revision()
                        || admission.afterRevision() != Math.incrementExact(before.revision()))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                var next = apply(before, compiled.graph(), compiled.replacedNodes());
                if (next.instances() - before.instances() != admission.instanceNodes())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                versions.get(source.node().path()).put(next.revision(), next);
            } else {
                var scope = archive.scopes().get(admission.scope());
                var origin = scope == null ? null : scope.origin();
                if (origin == null
                        || origin.kind() != ScopeHistoryCheckpoint.Kind.EVOLUTION
                        || !origin.definition().equals(entry.request().operationId())
                        || !origin.mode().equals(Optional.of(entry.mode()))
                        || origin.parentRevision() != before.revision()
                        || !owned(origin.parent().orElseThrow(), source.ownerEpoch())
                                .equals(source))
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                var policy =
                        before.graph()
                                .nodes()
                                .get(source.node().nodeId())
                                .evolutionPolicy()
                                .orElseThrow();
                if (origin.depthLimit()
                        != Math.min(
                                archive.scopes().get(source.node().path()).origin().depthLimit(),
                                policy.limits().maxDepth()))
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                seed(scope, compiled.graph(), admission.manifest().handlerVersion());
            }
        }
        var current = new LinkedHashMap<String, ActorAgentGraph>();
        for (var scope : archive.scopes().values()) {
            var origin = scope.origin();
            var version = resolve(origin.path());
            var graph = version.graph();
            if (!graph.plan().definitionHash(origin.handlerVersion()).equals(scope.effectiveHash())
                    || version.revision() != scope.topology().revision()
                    || version.instances() != scope.topology().nextDeclarationIndex()
                    || !List.copyOf(graph.nodes().keySet())
                            .equals(List.copyOf(scope.topology().active().keySet())))
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            for (var active : scope.topology().active().entrySet())
                if (!Objects.equals(
                        version.generations().get(active.getKey()), active.getValue().generation()))
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            current.put(origin.path(), graph);
        }
        var history = new LinkedHashMap<Revision, Definition>();
        versions.forEach(
                (path, revisions) ->
                        revisions.forEach(
                                (revision, version) ->
                                        history.put(
                                                new Revision(path, revision),
                                                new Definition(
                                                        version.graph(), version.generations()))));
        var image = new Image(initial, current, history);
        ScopeHistoryCheckpoint.validateDefinitions(archive, image);
        return image;
    }

    private void seed(ScopeHistoryCheckpoint.Scope scope, ActorAgentGraph graph, String handler) {
        var origin = scope.origin();
        if (!origin.handlerVersion().equals(handler)
                || !graph.plan().definitionHash(handler).equals(scope.initialHash())
                || initial.putIfAbsent(origin.path(), graph) != null)
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        var generations = new LinkedHashMap<String, Long>();
        graph.nodes().keySet().forEach(id -> generations.put(id, 0L));
        var history = new TreeMap<Long, Version>();
        history.put(0L, new Version(graph, 0, generations, generations, graph.nodes().size()));
        versions.put(origin.path(), history);
    }

    private Version resolve(String path) {
        var known = versions.get(path);
        if (known != null) return known.lastEntry().getValue();
        var scope = archive.scopes().get(path);
        if (scope == null) throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        var origin = scope.origin();
        if (origin.kind() == ScopeHistoryCheckpoint.Kind.ROOT
                || origin.kind() == ScopeHistoryCheckpoint.Kind.EVOLUTION)
            throw invalid(InvalidCheckpointException.Reason.STATE);
        var parent = origin.parent().orElseThrow();
        resolve(parent.node().path());
        var before = versions.get(parent.node().path()).get(origin.parentRevision());
        if (before == null
                || !Objects.equals(
                        before.generations().get(parent.node().nodeId()),
                        parent.node().generation()))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        var node = before.graph().nodes().get(parent.node().nodeId());
        ActorAgentGraph graph;
        int depthLimit;
        if (origin.kind() == ScopeHistoryCheckpoint.Kind.FAN_OUT) {
            var definition = node.fanOuts().get(origin.definition());
            if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
            graph = definition.graph();
            depthLimit = definition.limits().maxDepth();
        } else {
            var definition = node.loops().get(origin.definition());
            if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
            graph = definition.graph();
            depthLimit = definition.limits().maxDepth();
        }
        var owner = archive.scopes().get(parent.node().path()).origin();
        if (origin.depthLimit() != Math.min(owner.depthLimit(), depthLimit))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        seed(
                scope,
                graph,
                graph.graphReference()
                        .map(merak.graph.GraphReference::handlerVersion)
                        .orElse(owner.handlerVersion()));
        return versions.get(path).lastEntry().getValue();
    }

    private static Version apply(Version before, ActorAgentGraph candidate, Set<String> replaced) {
        var unchanged = new ArrayList<ActorAgentGraph.Node>();
        var changed = new ArrayList<ActorAgentGraph.Node>();
        var generations = new LinkedHashMap<String, Long>();
        var history = new LinkedHashMap<>(before.history());
        long instances = before.instances();
        for (var node : before.graph().nodes().values()) {
            var next = candidate.nodes().get(node.id());
            if (next == null) continue;
            if (!replaced.contains(node.id()) && RuntimeTopology.sameDefinition(node, next)) {
                unchanged.add(next);
                generations.put(node.id(), before.generations().get(node.id()));
            } else {
                changed.add(next);
                long generation = Math.incrementExact(before.generations().get(node.id()));
                generations.put(node.id(), generation);
                history.put(node.id(), generation);
                instances = Math.incrementExact(instances);
            }
        }
        for (var node : candidate.nodes().values())
            if (!before.graph().nodes().containsKey(node.id())) {
                changed.add(node);
                long generation =
                        history.containsKey(node.id())
                                ? Math.incrementExact(history.get(node.id()))
                                : 0;
                generations.put(node.id(), generation);
                history.put(node.id(), generation);
                instances = Math.incrementExact(instances);
            }
        // 与原拓扑一致：保留声明顺序，替换及新增代际追加，历史代际只保留纯计数。
        unchanged.addAll(changed);
        return new Version(
                candidate.withNodes(unchanged),
                Math.incrementExact(before.revision()),
                generations,
                history,
                instances);
    }
}
