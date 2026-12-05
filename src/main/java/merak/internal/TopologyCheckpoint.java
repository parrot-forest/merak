package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 拓扑身份与退役事实的纯数据；定义由确切图重建，不保留旧工厂。 */
final class TopologyCheckpoint {
    record Active(UUID instanceId, long declarationIndex, long generation) {}

    record Image(
            long revision,
            long nextDeclarationIndex,
            Map<String, Active> active,
            Map<UUID, ScopeTopologySnapshot.Instance> retired) {
        Image {
            active = ordered(active);
            retired = ordered(retired);
        }
    }

    private TopologyCheckpoint() {}

    static Image capture(RuntimeTopology topology, ScopeTopologySnapshot snapshot) {
        var active = new LinkedHashMap<String, Active>();
        topology.nodes()
                .forEach(
                        (id, node) ->
                                active.put(
                                        id,
                                        new Active(
                                                node.instanceId(),
                                                node.declarationIndex(),
                                                node.generation())));
        return new Image(
                topology.revision(), topology.nextDeclarationIndex(), active, snapshot.retired());
    }

    static Values encode(Image image) {
        var active = new ArrayList<Object>();
        image.active()
                .forEach(
                        (id, node) ->
                                active.add(
                                        Map.of(
                                                "nodeId",
                                                id,
                                                "instanceId",
                                                node.instanceId().toString(),
                                                "declarationIndex",
                                                node.declarationIndex(),
                                                "generation",
                                                node.generation())));
        var retired = new ArrayList<Object>();
        image.retired()
                .forEach(
                        (id, node) ->
                                retired.add(
                                        Map.of(
                                                "instanceId",
                                                id.toString(),
                                                "declarationIndex",
                                                node.declarationIndex(),
                                                "identity",
                                                node(node.node().identity()),
                                                "snapshot",
                                                snapshot(node.node()))));
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "revision",
                        image.revision(),
                        "nextDeclarationIndex",
                        image.nextDeclarationIndex(),
                        "active",
                        active,
                        "retired",
                        retired));
    }

    static Image decode(Values data) {
        fields(data, "formatVersion", "revision", "nextDeclarationIndex", "active", "retired");
        if (number(data, "formatVersion") != 1)
            throw invalid(InvalidCheckpointException.Reason.DATA);
        var active = new LinkedHashMap<String, Active>();
        for (var raw : list(data, "active")) {
            var row = object(raw);
            fields(row, "nodeId", "instanceId", "declarationIndex", "generation");
            var node =
                    new Active(
                            UUID.fromString(text(row, "instanceId")),
                            number(row, "declarationIndex"),
                            number(row, "generation"));
            if (active.put(text(row, "nodeId"), node) != null)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        var retired = new LinkedHashMap<UUID, ScopeTopologySnapshot.Instance>();
        for (var raw : list(data, "retired")) {
            var row = object(raw);
            fields(row, "instanceId", "declarationIndex", "identity", "snapshot");
            var id = UUID.fromString(text(row, "instanceId"));
            var identity = node(get(row, "identity"));
            var node = snapshot(identity, get(row, "snapshot"));
            if (!node.identity().equals(identity)
                    || retired.put(
                                    id,
                                    new ScopeTopologySnapshot.Instance(
                                            id, number(row, "declarationIndex"), node))
                            != null) throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        return new Image(
                number(data, "revision"), number(data, "nextDeclarationIndex"), active, retired);
    }

    static void validate(
            Image image,
            UUID runId,
            String path,
            long iteration,
            ActorAgentGraph graph,
            Map<String, NodeSnapshot> nodes,
            CoordinatorCheckpoint.Protocol protocol) {
        validate(
                image,
                runId,
                path,
                iteration,
                List.copyOf(graph.nodes().keySet()),
                nodes,
                protocol);
    }

    static void validate(
            Image image,
            UUID runId,
            String path,
            long iteration,
            List<String> nodeOrder,
            Map<String, NodeSnapshot> nodes,
            CoordinatorCheckpoint.Protocol protocol) {
        if (image.revision() < 0
                || image.revision() == 0 && !image.retired().isEmpty()
                || image.revision() > protocol.revision()
                || image.nextDeclarationIndex()
                        != (long) image.active().size() + image.retired().size()
                || !List.copyOf(image.active().keySet()).equals(nodeOrder))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        var ids = new HashSet<UUID>();
        var declarations = new HashSet<Long>();
        var generations = new HashMap<String, NavigableMap<Long, Long>>();
        long previous = -1;
        for (var entry : image.active().entrySet()) {
            var value = entry.getValue();
            var node = nodes.get(entry.getKey());
            validateVersion(
                    image,
                    entry.getKey(),
                    value.instanceId(),
                    value.declarationIndex(),
                    value.generation(),
                    ids,
                    declarations,
                    generations);
            if (value.declarationIndex() <= previous
                    || node == null
                    || node.identity().generation() != value.generation())
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            previous = value.declarationIndex();
        }
        for (var retired : image.retired().values()) {
            var node = retired.node();
            var identity = node.identity();
            validateVersion(
                    image,
                    identity.nodeId(),
                    retired.instanceId(),
                    retired.declarationIndex(),
                    identity.generation(),
                    ids,
                    declarations,
                    generations);
            if (!identity.runId().equals(runId)
                    || !identity.path().equals(path)
                    || identity.iteration() != iteration
                    || node.state() != NodeState.PENDING
                            && node.state() != NodeState.READY
                            && node.state() != NodeState.CANCELLED
                    || !ExecutionCoordinator.validNodeState(node))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            node.latestAttempt()
                    .ifPresent(
                            attempt -> {
                                if (attempt.identity().ownerEpoch() > protocol.ownerEpoch()
                                        || attempt.identity().createdRevision()
                                                > protocol.revision())
                                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                            });
        }
        for (var entry : generations.entrySet()) {
            long generation = 0, declaration = -1;
            for (var version : entry.getValue().entrySet()) {
                if (version.getKey() != generation++ || version.getValue() <= declaration)
                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                declaration = version.getValue();
            }
            var active = image.active().get(entry.getKey());
            if (active != null && active.generation() != generation - 1)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
    }

    private static void validateVersion(
            Image image,
            String nodeId,
            UUID instance,
            long declaration,
            long generation,
            Set<UUID> instances,
            Set<Long> declarations,
            Map<String, NavigableMap<Long, Long>> generations) {
        if (!nodeId.matches("[A-Za-z0-9_.-]+")
                || declaration < 0
                || declaration >= image.nextDeclarationIndex()
                || generation < 0
                || generation > image.revision()
                || !instances.add(instance)
                || !declarations.add(declaration)
                || generations
                                .computeIfAbsent(nodeId, ignored -> new TreeMap<>())
                                .put(generation, declaration)
                        != null) throw invalid(InvalidCheckpointException.Reason.IDENTITY);
    }
}
