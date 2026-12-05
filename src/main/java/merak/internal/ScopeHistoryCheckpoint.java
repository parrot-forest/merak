package merak.internal;

import merak.api.*;
import merak.graph.GraphPlan;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Supplier;
import static merak.internal.CheckpointValues.*;

/** 原索引中的scope来源及退出历史；只保存身份和图计划，不持协调器或任务工厂。 */
final class ScopeHistoryCheckpoint {
    enum Kind {
        ROOT,
        FAN_OUT,
        LOOP,
        EVOLUTION
    }

    record ControlOrigin(
            Kind kind,
            AttemptIdentity source,
            String definition,
            long parentRevision,
            int depth,
            int depthLimit,
            String templateHash) {
        ControlOrigin {
            Objects.requireNonNull(kind);
            Objects.requireNonNull(source);
            Objects.requireNonNull(definition);
            hash(templateHash);
            if (kind != Kind.FAN_OUT && kind != Kind.LOOP
                    || !definition.matches("[A-Za-z0-9_.-]{1,256}")
                    || parentRevision < 0
                    || depth < 0
                    || depth > depthLimit) throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    record Origin(
            String path,
            long iteration,
            Kind kind,
            Optional<AttemptIdentity> parent,
            String definition,
            long ordinal,
            long parentRevision,
            int depth,
            int depthLimit,
            String handlerVersion,
            Optional<GraphEvolutionMode> mode) {
        Origin {
            Objects.requireNonNull(path);
            Objects.requireNonNull(kind);
            Objects.requireNonNull(parent);
            Objects.requireNonNull(definition);
            Objects.requireNonNull(handlerVersion);
            Objects.requireNonNull(mode);
            if (iteration < 0 || parentRevision < 0 || depth < 0 || depthLimit < depth)
                throw invalid(InvalidCheckpointException.Reason.STATE);
            if (kind == Kind.ROOT) {
                if (!path.equals("/")
                        || iteration != 0
                        || parent.isPresent()
                        || !definition.isEmpty()
                        || ordinal != -1
                        || parentRevision != 0
                        || depth != 0
                        || depthLimit != Integer.MAX_VALUE
                        || mode.isPresent())
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            } else {
                if (parent.isEmpty()
                        || definition.isBlank()
                        || !path.equals(childPath(kind, parent.orElseThrow(), ordinal, iteration))
                        || kind != Kind.FAN_OUT && ordinal != -1
                        || kind == Kind.FAN_OUT && ordinal < 0
                        || kind != Kind.LOOP && iteration != parent.orElseThrow().node().iteration()
                        || kind == Kind.LOOP && iteration < 1
                        || (kind == Kind.EVOLUTION) != mode.isPresent()
                        || mode.filter(value -> value == GraphEvolutionMode.PATCH_SCOPE)
                                .isPresent())
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
        }
    }

    record Scope(
            Origin origin,
            String initialHash,
            String effectiveHash,
            TopologyCheckpoint.Image topology,
            Map<String, NodeSnapshot> nodes) {
        Scope {
            Objects.requireNonNull(origin);
            hash(initialHash);
            hash(effectiveHash);
            Objects.requireNonNull(topology);
            nodes = ordered(nodes);
        }

        boolean closed() {
            return nodes.values().stream().allMatch(node -> node.state().terminal());
        }
    }

    record Image(UUID runId, Map<String, Scope> scopes, Map<UUID, ControlOrigin> controls) {
        Image(UUID runId, Map<String, Scope> scopes) {
            this(runId, scopes, Map.of());
        }

        Image {
            Objects.requireNonNull(runId);
            scopes = ordered(scopes);
            controls = ordered(controls);
        }

        Values checkpoint() {
            var rows = new ArrayList<Object>();
            for (var scope : scopes.values())
                rows.add(
                        Map.of(
                                "origin",
                                origin(scope.origin()),
                                "initialHash",
                                scope.initialHash(),
                                "effectiveHash",
                                scope.effectiveHash(),
                                "topology",
                                TopologyCheckpoint.encode(scope.topology()).asMap(),
                                "nodes",
                                nodeData(scope.nodes())));
            var data =
                    new LinkedHashMap<String, Object>(
                            Map.of(
                                    "formatVersion",
                                    controls.isEmpty() ? 1 : 2,
                                    "runId",
                                    runId.toString(),
                                    "scopes",
                                    rows));
            if (!controls.isEmpty())
                data.put(
                        "controls",
                        controls.values().stream().map(ScopeHistoryCheckpoint::control).toList());
            return JsonConfiguration.freeze(Values.copyOf(data));
        }

        long instanceNodes() {
            long total = 0;
            for (var scope : scopes.values())
                total = Math.addExact(total, scope.topology().nextDeclarationIndex());
            return total;
        }

        long attempts() {
            long total = 0;
            for (var scope : scopes.values()) {
                for (var node : scope.nodes().values())
                    total = Math.addExact(total, node.attemptsStarted());
                for (var retired : scope.topology().retired().values())
                    total = Math.addExact(total, retired.node().attemptsStarted());
            }
            return total;
        }

        Map<NodeIdentity, NodeSnapshot> retiredNodes() {
            var result = new LinkedHashMap<NodeIdentity, NodeSnapshot>();
            for (var scope : scopes.values())
                for (var retired : scope.topology().retired().values()) {
                    if (result.put(retired.node().identity(), retired.node()) != null)
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                }
            return ordered(result);
        }
    }

    record Capture(
            Origin origin,
            GraphPlan initialPlan,
            GraphPlan effectivePlan,
            TopologyCheckpoint.Image topology,
            Map<String, NodeSnapshot> nodes) {
        Capture {
            nodes = ordered(nodes);
        }

        Scope encode() {
            try {
                return new Scope(
                        origin,
                        initialPlan.definitionHash(origin.handlerVersion()),
                        effectivePlan.definitionHash(origin.handlerVersion()),
                        topology,
                        nodes);
            } catch (IllegalArgumentException failure) {
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            }
        }
    }

    private ScopeHistoryCheckpoint() {}

    static boolean required(merak.graph.ActorAgentGraph root) {
        var pending = new ArrayDeque<merak.graph.ActorAgentGraph>();
        var seen =
                Collections.newSetFromMap(
                        new IdentityHashMap<merak.graph.ActorAgentGraph, Boolean>());
        pending.add(root);
        while (!pending.isEmpty()) {
            var graph = pending.remove();
            if (!seen.add(graph)) continue;
            if (!graph.plan().evolutionPolicies().isEmpty()) return true;
            for (var node : graph.nodes().values()) {
                node.fanOuts().values().forEach(definition -> pending.add(definition.graph()));
                node.loops().values().forEach(definition -> pending.add(definition.graph()));
            }
        }
        return false;
    }

    static void validateHistory(Image scopes, IndexCheckpoint.Image history, long epoch) {
        validateHistory(scopes, history, epoch, Set.of());
    }

    static void validateHistory(
            Image scopes,
            IndexCheckpoint.Image history,
            long epoch,
            Set<AttemptIdentity> stopping) {
        var expected = new LinkedHashMap<String, NodeSnapshot>();
        for (var scope : scopes.scopes().values())
            for (var saved : scope.nodes().values()) {
                var latest =
                        saved.latestAttempt()
                                .map(
                                        attempt ->
                                                saved.state().terminal()
                                                                || stopping.contains(
                                                                        attempt.identity())
                                                        ? attempt
                                                        : new AttemptSnapshot(
                                                                owned(attempt.identity(), epoch),
                                                                attempt.state()));
                var node =
                        new NodeSnapshot(
                                saved.identity(), saved.state(), saved.attemptsStarted(), latest);
                if (expected.put(IndexCheckpoint.key(node.identity()), node) != null)
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
        if (!expected.equals(history.nodes()))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        var sources = new HashSet<UUID>();
        for (var fanOut : history.fanOuts())
            validateControl(scopes, Kind.FAN_OUT, fanOut.parent(), fanOut.definition(), sources);
        for (var loop : history.loops())
            validateControl(scopes, Kind.LOOP, loop.parent(), loop.definition(), sources);
        if (!sources.equals(scopes.controls().keySet()))
            throw invalid(InvalidCheckpointException.Reason.STATE);
    }

    private static void validateControl(
            Image image, Kind kind, AttemptIdentity source, String definition, Set<UUID> sources) {
        var origin = image.controls().get(source.id());
        if (origin == null
                || origin.kind() != kind
                || !origin.definition().equals(definition)
                || !owned(origin.source(), source.ownerEpoch()).equals(source)
                || !sources.add(source.id()))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
    }

    static void validateDefinitions(Image image, ScopeDefinitions.Image definitions) {
        for (var origin : image.controls().values()) {
            var graph = definitions.source(origin.source(), origin.parentRevision());
            var node = graph.plan().nodes().get(origin.source().node().nodeId());
            String hash;
            if (origin.kind() == Kind.FAN_OUT) {
                var definition = node.fanOuts().get(origin.definition());
                if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
                hash = definition.templateHash();
            } else {
                var definition = node.loops().get(origin.definition());
                if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
                hash = definition.templateHash();
            }
            if (!origin.templateHash().equals(hash))
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
        }
    }

    static Image legacyControls(
            Image image, ScopeDefinitions.Image definitions, IndexCheckpoint.Image history) {
        if (!image.controls().isEmpty() || history.fanOuts().isEmpty() && history.loops().isEmpty())
            return image;
        if (image.scopes().values().stream().anyMatch(scope -> scope.topology().revision() != 0))
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        var controls = new LinkedHashMap<UUID, ControlOrigin>();
        for (var fanOut : history.fanOuts())
            legacyControl(
                    image,
                    definitions,
                    controls,
                    Kind.FAN_OUT,
                    fanOut.parent(),
                    fanOut.definition());
        for (var loop : history.loops())
            legacyControl(
                    image, definitions, controls, Kind.LOOP, loop.parent(), loop.definition());
        return new Image(image.runId(), image.scopes(), controls);
    }

    private static void legacyControl(
            Image image,
            ScopeDefinitions.Image definitions,
            Map<UUID, ControlOrigin> controls,
            Kind kind,
            AttemptIdentity source,
            String name) {
        var scope = image.scopes().get(source.node().path());
        var graph = definitions.source(source, 0);
        var node = graph.plan().nodes().get(source.node().nodeId());
        String hash;
        if (scope == null) throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        if (kind == Kind.FAN_OUT) {
            var definition = node.fanOuts().get(name);
            if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
            hash = definition.templateHash();
        } else {
            var definition = node.loops().get(name);
            if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
            hash = definition.templateHash();
        }
        var origin =
                new ControlOrigin(
                        kind,
                        source,
                        name,
                        0,
                        scope.origin().depth(),
                        scope.origin().depthLimit(),
                        hash);
        if (controls.put(source.id(), origin) != null)
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
    }

    static Image legacy(
            merak.graph.ActorAgentGraph root,
            NodeSnapshotIndex index,
            IndexCheckpoint.Image history,
            int maximumNodes) {
        var active = new LinkedHashMap<String, Capture>();
        for (var capture : index.scopeHistory()) {
            if (capture.topology().revision() != 0)
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            active.put(capture.origin().path(), capture);
        }
        var groups = new LinkedHashMap<String, Map<String, NodeSnapshot>>();
        for (var node : history.nodes().values()) {
            if (node.identity().generation() != 0)
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            groups.computeIfAbsent(node.identity().path(), ignored -> new LinkedHashMap<>())
                    .put(node.identity().nodeId(), node);
        }
        var scopes = new LinkedHashMap<String, Scope>();
        var graphs = new LinkedHashMap<String, merak.graph.ActorAgentGraph>();
        var rootCapture = active.get("/");
        if (rootCapture == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
        scopes.put("/", rootCapture.encode());
        graphs.put("/", root);
        while (scopes.size() < groups.size()) {
            int previous = scopes.size();
            for (var fanOut : history.fanOuts()) {
                var owner = graphs.get(fanOut.parent().node().path());
                if (owner == null) continue;
                var node = owner.nodes().get(fanOut.parent().node().nodeId());
                var definition = node == null ? null : node.fanOuts().get(fanOut.definition());
                if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
                if (fanOut.expectedChildren() > maximumNodes)
                    throw invalid(InvalidCheckpointException.Reason.LIMIT);
                for (int i = 0; i < fanOut.expectedChildren(); i++)
                    legacyChild(
                            Kind.FAN_OUT,
                            fanOut.parent(),
                            fanOut.definition(),
                            i,
                            fanOut.parent().node().iteration(),
                            definition.graph(),
                            definition.limits().maxDepth(),
                            active,
                            groups,
                            scopes,
                            graphs);
            }
            for (var loop : history.loops()) {
                var owner = graphs.get(loop.parent().node().path());
                if (owner == null) continue;
                var node = owner.nodes().get(loop.parent().node().nodeId());
                var definition = node == null ? null : node.loops().get(loop.definition());
                if (definition == null) throw invalid(InvalidCheckpointException.Reason.GRAPH);
                if (loop.startedIterations() > maximumNodes)
                    throw invalid(InvalidCheckpointException.Reason.LIMIT);
                for (int i = 1; i <= loop.startedIterations(); i++)
                    legacyChild(
                            Kind.LOOP,
                            loop.parent(),
                            loop.definition(),
                            -1,
                            i,
                            definition.graph(),
                            definition.limits().maxDepth(),
                            active,
                            groups,
                            scopes,
                            graphs);
            }
            if (scopes.size() == previous) throw invalid(InvalidCheckpointException.Reason.GRAPH);
        }
        if (!scopes.keySet().equals(groups.keySet())
                || !scopes.keySet().containsAll(active.keySet()))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        var image =
                new Image(
                        rootCapture.nodes().values().iterator().next().identity().runId(), scopes);
        return legacyControls(
                image, ScopeDefinitions.restore(root, image, new EvolutionOperations()), history);
    }

    private static void legacyChild(
            Kind kind,
            AttemptIdentity parent,
            String definition,
            long ordinal,
            long iteration,
            merak.graph.ActorAgentGraph graph,
            int maxDepth,
            Map<String, Capture> active,
            Map<String, Map<String, NodeSnapshot>> groups,
            Map<String, Scope> scopes,
            Map<String, merak.graph.ActorAgentGraph> graphs) {
        String path = childPath(kind, parent, ordinal, iteration);
        if (!groups.containsKey(path) || scopes.containsKey(path)) return;
        var owner = scopes.get(parent.node().path()).origin();
        String handler =
                graph.graphReference()
                        .map(merak.graph.GraphReference::handlerVersion)
                        .orElse(owner.handlerVersion());
        var origin =
                new Origin(
                        path,
                        iteration,
                        kind,
                        Optional.of(parent),
                        definition,
                        ordinal,
                        0,
                        owner.depth() + 1,
                        Math.min(owner.depthLimit(), maxDepth),
                        handler,
                        Optional.empty());
        Scope scope;
        if (active.containsKey(path)) {
            scope = active.get(path).encode();
            if (!scope.origin().equals(origin))
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        } else {
            var nodes = new LinkedHashMap<String, NodeSnapshot>();
            for (String id : graph.nodes().keySet()) {
                var node = groups.get(path).get(id);
                if (node == null || !node.state().terminal())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                nodes.put(id, node);
            }
            if (!nodes.keySet().equals(groups.get(path).keySet()))
                throw invalid(InvalidCheckpointException.Reason.GRAPH);
            var topology = new RuntimeTopology(graph);
            var image =
                    TopologyCheckpoint.capture(
                            topology,
                            new ScopeTopologySnapshot(
                                    path, iteration, 0, graph.plan(), Map.of(), Map.of()));
            var hash = graph.plan().definitionHash(handler);
            scope = new Scope(origin, hash, hash, image, nodes);
        }
        scopes.put(path, scope);
        graphs.put(path, graph);
    }

    static Supplier<Values> capture(UUID runId, NodeSnapshotIndex index) {
        var captures = index.scopeHistory();
        var controls = index.controlOrigins();
        return () -> {
            var scopes = new LinkedHashMap<String, Scope>();
            for (var capture : captures) {
                var scope = capture.encode();
                if (scopes.put(scope.origin().path(), scope) != null)
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            return new Image(runId, scopes, controls).checkpoint();
        };
    }

    static Image decode(
            UUID runId,
            long nextEpoch,
            long savedOwnerEpoch,
            long maximumRevision,
            int maximumNodes,
            int maximumControls,
            Values raw) {
        return decode(
                runId,
                nextEpoch,
                savedOwnerEpoch,
                maximumRevision,
                maximumNodes,
                maximumControls,
                raw,
                Set.of());
    }

    static Image decode(
            UUID runId,
            long nextEpoch,
            long savedOwnerEpoch,
            long maximumRevision,
            int maximumNodes,
            int maximumControls,
            Values raw,
            Set<AttemptIdentity> stopping) {
        try {
            var data = JsonConfiguration.freeze(raw);
            long format = number(data, "formatVersion");
            if (format == 1) fields(data, "formatVersion", "runId", "scopes");
            else if (format == 2) fields(data, "formatVersion", "runId", "scopes", "controls");
            else throw invalid(InvalidCheckpointException.Reason.DATA);
            if (!text(data, "runId").equals(runId.toString())
                    || nextEpoch < 1
                    || savedOwnerEpoch < 0
                    || savedOwnerEpoch >= nextEpoch
                    || maximumRevision < 0)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var rows = list(data, "scopes");
            if (rows.isEmpty() || maximumNodes < 1 || rows.size() > maximumNodes)
                throw invalid(InvalidCheckpointException.Reason.LIMIT);
            var scopes = new LinkedHashMap<String, Scope>();
            var instances = new HashSet<UUID>();
            long total = 0;
            for (var rawScope : rows) {
                var row = object(rawScope);
                fields(row, "origin", "initialHash", "effectiveHash", "topology", "nodes");
                var origin = origin(get(row, "origin"));
                var topology = TopologyCheckpoint.decode(object(get(row, "topology")));
                if (origin.handlerVersion().isEmpty()
                        || scopes.isEmpty() != (origin.kind() == Kind.ROOT))
                    throw invalid(InvalidCheckpointException.Reason.GRAPH);
                var nodes = new LinkedHashMap<String, NodeSnapshot>();
                for (var rawNode : list(row, "nodes")) {
                    var node = object(rawNode);
                    fields(node, "identity", "snapshot");
                    var identity = node(get(node, "identity"));
                    var snapshot = snapshot(identity, get(node, "snapshot"));
                    if (!snapshot.identity().equals(identity)
                            || !identity.runId().equals(runId)
                            || !identity.path().equals(origin.path())
                            || identity.iteration() != origin.iteration()
                            || nodes.put(identity.nodeId(), snapshot) != null
                            || !ExecutionCoordinator.validNodeState(snapshot))
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                    snapshot.latestAttempt()
                            .ifPresent(
                                    attempt -> {
                                        if (attempt.identity().ownerEpoch() > savedOwnerEpoch
                                                || !snapshot.state().terminal()
                                                        && !stopping.contains(attempt.identity())
                                                        && attempt.identity().ownerEpoch()
                                                                != savedOwnerEpoch
                                                || attempt.identity().createdRevision()
                                                        > maximumRevision)
                                            throw invalid(
                                                    InvalidCheckpointException.Reason.IDENTITY);
                                    });
                }
                if (nodes.isEmpty()) throw invalid(InvalidCheckpointException.Reason.STATE);
                var protocol =
                        new CoordinatorCheckpoint.Protocol(
                                savedOwnerEpoch, maximumRevision, 0, 0, Optional.empty(), Map.of());
                TopologyCheckpoint.validate(
                        topology,
                        runId,
                        origin.path(),
                        origin.iteration(),
                        List.copyOf(nodes.keySet()),
                        nodes,
                        protocol);
                for (var active : topology.active().values())
                    if (!instances.add(active.instanceId()))
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                for (var retired : topology.retired().keySet())
                    if (!instances.add(retired))
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                total = Math.addExact(total, topology.nextDeclarationIndex());
                if (total > maximumNodes) throw invalid(InvalidCheckpointException.Reason.LIMIT);
                var scope =
                        new Scope(
                                origin,
                                text(row, "initialHash"),
                                text(row, "effectiveHash"),
                                topology,
                                nodes);
                if (origin.parent().isPresent())
                    validateParent(runId, savedOwnerEpoch + 1, maximumRevision, scope, scopes);
                if (scopes.put(origin.path(), scope) != null)
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            }
            var controls = new LinkedHashMap<UUID, ControlOrigin>();
            if (format == 2) {
                var controlRows = list(data, "controls");
                if (controlRows.isEmpty()
                        || maximumControls < 1
                        || controlRows.size() > maximumControls)
                    throw invalid(InvalidCheckpointException.Reason.LIMIT);
                for (var rawControl : controlRows) {
                    var origin = control(rawControl);
                    var source = origin.source();
                    var owner = scopes.get(source.node().path());
                    if (owner == null
                            || !source.node().runId().equals(runId)
                            || source.ownerEpoch() > savedOwnerEpoch
                            || source.createdRevision() > maximumRevision
                            || source.node().iteration() != owner.origin().iteration()
                            || origin.depth() != owner.origin().depth()
                            || origin.depthLimit() != owner.origin().depthLimit()
                            || origin.parentRevision() > owner.topology().revision()
                            || controls.put(source.id(), origin) != null)
                        throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                    validateSource(owner, source);
                }
            }
            return new Image(runId, scopes, controls);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private static void validateParent(
            UUID runId, long epoch, long revision, Scope scope, Map<String, Scope> scopes) {
        var origin = scope.origin();
        var parent = origin.parent().orElseThrow();
        var owner = scopes.get(parent.node().path());
        if (owner == null
                || !parent.node().runId().equals(runId)
                || parent.ownerEpoch() >= epoch
                || parent.createdRevision() > revision
                || parent.node().iteration() != owner.origin().iteration()
                || origin.parentRevision() > owner.topology().revision()
                || origin.depthLimit() > owner.origin().depthLimit()
                || origin.depth()
                        != owner.origin().depth()
                                + (origin.mode()
                                                .filter(
                                                        mode ->
                                                                mode
                                                                        == GraphEvolutionMode
                                                                                .CONTINUE_WITH_GRAPH)
                                                .isPresent()
                                        ? 0
                                        : 1))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        validateSource(owner, parent);
    }

    static void validateSource(Scope owner, AttemptIdentity parent) {
        var source = owner.nodes().get(parent.node().nodeId());
        if (source == null || !source.identity().equals(parent.node()))
            source =
                    owner.topology().retired().values().stream()
                            .map(ScopeTopologySnapshot.Instance::node)
                            .filter(node -> node.identity().equals(parent.node()))
                            .findFirst()
                            .orElse(null);
        if (source == null
                || parent.number() > source.attemptsStarted()
                || parent.number() == source.attemptsStarted()
                        && !CheckpointValues.owned(
                                        parent,
                                        source.latestAttempt()
                                                .orElseThrow()
                                                .identity()
                                                .ownerEpoch())
                                .equals(source.latestAttempt().orElseThrow().identity()))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
    }

    private static Map<String, Object> control(ControlOrigin origin) {
        return Map.of(
                "kind",
                origin.kind().name(),
                "source",
                attempt(origin.source()),
                "definition",
                origin.definition(),
                "parentRevision",
                origin.parentRevision(),
                "depth",
                origin.depth(),
                "depthLimit",
                origin.depthLimit(),
                "templateHash",
                origin.templateHash());
    }

    private static ControlOrigin control(Object raw) {
        var data = object(raw);
        fields(
                data,
                "kind",
                "source",
                "definition",
                "parentRevision",
                "depth",
                "depthLimit",
                "templateHash");
        return new ControlOrigin(
                Kind.valueOf(text(data, "kind")),
                attempt(get(data, "source")),
                text(data, "definition"),
                number(data, "parentRevision"),
                count(data, "depth"),
                count(data, "depthLimit"),
                text(data, "templateHash"));
    }

    private static String childPath(
            Kind kind, AttemptIdentity parent, long ordinal, long iteration) {
        if (kind == Kind.EVOLUTION) return parent.node().path() + "e." + parent.id() + "/";
        String token =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(parent.node().nodeId().getBytes(StandardCharsets.UTF_8));
        return parent.node().path()
                + (kind == Kind.FAN_OUT ? "expand." : "loop.")
                + token
                + "."
                + parent.id()
                + (kind == Kind.FAN_OUT ? "/item." + ordinal : "/iteration." + iteration)
                + "/";
    }

    private static List<Object> nodeData(Map<String, NodeSnapshot> nodes) {
        var rows = new ArrayList<Object>();
        nodes.values()
                .forEach(
                        value ->
                                rows.add(
                                        Map.of(
                                                "identity",
                                                node(value.identity()),
                                                "snapshot",
                                                snapshot(value))));
        return rows;
    }

    private static Map<String, Object> origin(Origin origin) {
        return Map.ofEntries(
                Map.entry("path", origin.path()),
                Map.entry("iteration", origin.iteration()),
                Map.entry("kind", origin.kind().name()),
                Map.entry(
                        "parent", origin.parent().map(CheckpointValues::attempt).stream().toList()),
                Map.entry("definition", origin.definition()),
                Map.entry("ordinal", origin.ordinal()),
                Map.entry("parentRevision", origin.parentRevision()),
                Map.entry("depth", origin.depth()),
                Map.entry("depthLimit", origin.depthLimit()),
                Map.entry("handlerVersion", origin.handlerVersion()),
                Map.entry("mode", origin.mode().map(Enum::name).stream().toList()));
    }

    private static Origin origin(Object raw) {
        var data = object(raw);
        fields(
                data,
                "path",
                "iteration",
                "kind",
                "parent",
                "definition",
                "ordinal",
                "parentRevision",
                "depth",
                "depthLimit",
                "handlerVersion",
                "mode");
        var parents = list(data, "parent");
        var modes = list(data, "mode");
        if (parents.size() > 1 || modes.size() > 1)
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return new Origin(
                text(data, "path"),
                number(data, "iteration"),
                Kind.valueOf(text(data, "kind")),
                parents.isEmpty() ? Optional.empty() : Optional.of(attempt(parents.get(0))),
                text(data, "definition"),
                number(data, "ordinal"),
                number(data, "parentRevision"),
                count(data, "depth"),
                count(data, "depthLimit"),
                text(data, "handlerVersion"),
                modes.isEmpty()
                        ? Optional.empty()
                        : Optional.of(GraphEvolutionMode.valueOf((String) modes.get(0))));
    }

    private static void hash(String value) {
        if (value == null || !value.matches("[a-f0-9]{64}"))
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
    }
}
