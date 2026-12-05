package merak.internal;

import merak.api.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 原协调器的传输快照，不拥有调度状态，也不调用任务或工厂。 */
final class CoordinatorCheckpoint {
    record Protocol(
            long ownerEpoch,
            long revision,
            long sequence,
            long accepted,
            Optional<AttemptIdentity> lastAttempt,
            Map<CompletionRejection, Long> rejections) {
        Protocol {
            rejections = Map.copyOf(rejections);
        }
    }

    record Scope(
            UUID runId,
            String definitionHash,
            String path,
            long iteration,
            Values parameters,
            Map<String, NodeSnapshot> nodes,
            Map<String, InputOutcome> outcomes,
            Map<String, Map<String, NodeState>> edges,
            Map<String, String> winners,
            Map<String, Map<String, NodeState>> selectedInputs,
            List<String> ready,
            boolean finished,
            Protocol protocol,
            Optional<TopologyCheckpoint.Image> topology,
            Map<String, Set<String>> branchSelections,
            Map<String, UUID> held,
            Set<UUID> claimedHolds,
            Map<String, AttemptIdentity> stopping) {
        Scope {
            nodes = ordered(nodes);
            outcomes = ordered(outcomes);
            edges = nested(edges);
            winners = ordered(winners);
            selectedInputs = nested(selectedInputs);
            ready = List.copyOf(ready);
            var branches = new LinkedHashMap<String, Set<String>>();
            branchSelections.forEach((id, ports) -> branches.put(id, Set.copyOf(ports)));
            branchSelections = ordered(branches);
            held = ordered(held);
            claimedHolds = Set.copyOf(claimedHolds);
            stopping = ordered(stopping);
        }
    }

    private CoordinatorCheckpoint() {}

    static Values encode(Scope scope) {
        try {
            var nodes = new LinkedHashMap<String, Object>();
            scope.nodes().forEach((key, value) -> nodes.put(key, snapshot(value)));
            var outcomes = new LinkedHashMap<String, Object>();
            scope.outcomes().forEach((key, value) -> outcomes.put(key, outcome(value)));
            var data =
                    new LinkedHashMap<String, Object>(
                            Map.ofEntries(
                                    Map.entry("formatVersion", 1),
                                    Map.entry("runId", scope.runId().toString()),
                                    Map.entry("definitionHash", scope.definitionHash()),
                                    Map.entry("path", scope.path()),
                                    Map.entry("iteration", scope.iteration()),
                                    Map.entry(
                                            "parameters",
                                            ExpansionValues.document(scope.parameters())),
                                    Map.entry("nodes", nodes),
                                    Map.entry("outcomes", outcomes),
                                    Map.entry("edges", states(scope.edges())),
                                    Map.entry("winners", scope.winners()),
                                    Map.entry("selectedInputs", states(scope.selectedInputs())),
                                    Map.entry("ready", scope.ready()),
                                    Map.entry("finished", scope.finished()),
                                    Map.entry("protocol", protocol(scope.protocol()).asMap())));
            scope.topology()
                    .ifPresent(
                            topology -> {
                                data.put("formatVersion", 2);
                                data.put("topology", TopologyCheckpoint.encode(topology).asMap());
                                var branches = new LinkedHashMap<String, Object>();
                                scope.branchSelections()
                                        .forEach(
                                                (id, ports) ->
                                                        branches.put(
                                                                id,
                                                                ports.stream().sorted().toList()));
                                data.put("branchSelections", branches);
                            });
            if (!scope.held().isEmpty()) {
                if (scope.topology().isEmpty())
                    throw invalid(InvalidCheckpointException.Reason.STATE);
                data.put("formatVersion", 3);
                var held = new LinkedHashMap<String, Object>();
                scope.held().forEach((id, lease) -> held.put(id, lease.toString()));
                data.put("held", held);
                data.put(
                        "claimedHolds",
                        scope.claimedHolds().stream().map(UUID::toString).sorted().toList());
            }
            if (!scope.stopping().isEmpty()) {
                if (scope.held().isEmpty()) throw invalid(InvalidCheckpointException.Reason.STATE);
                data.put("formatVersion", 4);
                var stopping = new LinkedHashMap<String, Object>();
                scope.stopping().forEach((id, source) -> stopping.put(id, attempt(source)));
                data.put("stopping", stopping);
            }
            return JsonConfiguration.freeze(Values.copyOf(data));
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException | NullPointerException failure) {
            throw invalid(InvalidCheckpointException.Reason.LIMIT);
        }
    }

    static Scope decode(Values raw) {
        try {
            var data = JsonConfiguration.freeze(raw);
            long format = number(data, "formatVersion");
            if (format == 1)
                fields(
                        data,
                        "formatVersion",
                        "runId",
                        "definitionHash",
                        "path",
                        "iteration",
                        "parameters",
                        "nodes",
                        "outcomes",
                        "edges",
                        "winners",
                        "selectedInputs",
                        "ready",
                        "finished",
                        "protocol");
            else if (format == 2)
                fields(
                        data,
                        "formatVersion",
                        "runId",
                        "definitionHash",
                        "path",
                        "iteration",
                        "parameters",
                        "nodes",
                        "outcomes",
                        "edges",
                        "winners",
                        "selectedInputs",
                        "ready",
                        "finished",
                        "protocol",
                        "topology",
                        "branchSelections");
            else if (format == 3)
                fields(
                        data,
                        "formatVersion",
                        "runId",
                        "definitionHash",
                        "path",
                        "iteration",
                        "parameters",
                        "nodes",
                        "outcomes",
                        "edges",
                        "winners",
                        "selectedInputs",
                        "ready",
                        "finished",
                        "protocol",
                        "topology",
                        "branchSelections",
                        "held",
                        "claimedHolds");
            else if (format == 4)
                fields(
                        data,
                        "formatVersion",
                        "runId",
                        "definitionHash",
                        "path",
                        "iteration",
                        "parameters",
                        "nodes",
                        "outcomes",
                        "edges",
                        "winners",
                        "selectedInputs",
                        "ready",
                        "finished",
                        "protocol",
                        "topology",
                        "branchSelections",
                        "held",
                        "claimedHolds",
                        "stopping");
            else throw invalid(InvalidCheckpointException.Reason.DATA);
            UUID runId = UUID.fromString(text(data, "runId"));
            String path = text(data, "path");
            long iteration = number(data, "iteration");
            var nodes = new LinkedHashMap<String, NodeSnapshot>();
            object(get(data, "nodes"))
                    .asMap()
                    .forEach(
                            (id, value) ->
                                    nodes.put(
                                            id,
                                            snapshot(
                                                    new NodeIdentity(runId, path, id, iteration),
                                                    value)));
            var outcomes = new LinkedHashMap<String, InputOutcome>();
            object(get(data, "outcomes"))
                    .asMap()
                    .forEach((id, value) -> outcomes.put(id, outcome(value)));
            var winners = new LinkedHashMap<String, String>();
            object(get(data, "winners"))
                    .asMap()
                    .forEach(
                            (id, value) -> {
                                if (!(value instanceof String winner))
                                    throw invalid(InvalidCheckpointException.Reason.DATA);
                                winners.put(id, (String) value);
                            });
            var ready = new ArrayList<String>();
            for (var id : list(data, "ready")) {
                if (!(id instanceof String name))
                    throw invalid(InvalidCheckpointException.Reason.DATA);
                ready.add((String) id);
            }
            var branches = new LinkedHashMap<String, Set<String>>();
            if (format >= 2)
                object(get(data, "branchSelections"))
                        .asMap()
                        .forEach(
                                (id, value) -> {
                                    if (!(value instanceof List<?> values))
                                        throw invalid(InvalidCheckpointException.Reason.DATA);
                                    var ports = new LinkedHashSet<String>();
                                    for (var port : values)
                                        if (!(port instanceof String name) || !ports.add(name))
                                            throw invalid(InvalidCheckpointException.Reason.DATA);
                                    branches.put(id, ports);
                                });
            var held = new LinkedHashMap<String, UUID>();
            if (format >= 3) {
                object(get(data, "held"))
                        .asMap()
                        .forEach((id, value) -> held.put(id, UUID.fromString((String) value)));
                if (held.isEmpty()) throw invalid(InvalidCheckpointException.Reason.STATE);
            }
            var claimed = new HashSet<UUID>();
            if (format >= 3)
                for (var value : list(data, "claimedHolds"))
                    if (!claimed.add(UUID.fromString((String) value)))
                        throw invalid(InvalidCheckpointException.Reason.STATE);
            if (!new HashSet<>(held.values()).containsAll(claimed))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            var stopping = new LinkedHashMap<String, AttemptIdentity>();
            if (format == 4) {
                object(get(data, "stopping"))
                        .asMap()
                        .forEach((id, value) -> stopping.put(id, attempt(value)));
                if (stopping.isEmpty()) throw invalid(InvalidCheckpointException.Reason.STATE);
            }
            return new Scope(
                    runId,
                    text(data, "definitionHash"),
                    path,
                    iteration,
                    ExpansionValues.fromDocument(get(data, "parameters")),
                    nodes,
                    outcomes,
                    states(get(data, "edges")),
                    winners,
                    states(get(data, "selectedInputs")),
                    ready,
                    flag(data, "finished"),
                    protocol(get(data, "protocol")),
                    format == 1
                            ? Optional.empty()
                            : Optional.of(TopologyCheckpoint.decode(object(get(data, "topology")))),
                    branches,
                    held,
                    claimed,
                    stopping);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | NullPointerException
                | NoSuchElementException
                | ClassCastException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    static Values protocol(Protocol protocol) {
        var rejected = new LinkedHashMap<String, Object>();
        protocol.rejections().forEach((key, value) -> rejected.put(key.name(), value));
        return Values.copyOf(
                Map.of(
                        "ownerEpoch",
                        protocol.ownerEpoch(),
                        "revision",
                        protocol.revision(),
                        "sequence",
                        protocol.sequence(),
                        "accepted",
                        protocol.accepted(),
                        "lastAttempt",
                        protocol.lastAttempt().map(CheckpointValues::attempt).stream().toList(),
                        "rejections",
                        rejected));
    }

    private static Protocol protocol(Object raw) {
        var data = object(raw);
        fields(data, "ownerEpoch", "revision", "sequence", "accepted", "lastAttempt", "rejections");
        var latest = list(data, "lastAttempt");
        if (latest.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        var rejected = new EnumMap<CompletionRejection, Long>(CompletionRejection.class);
        var rejections = object(get(data, "rejections"));
        rejections
                .asMap()
                .forEach(
                        (key, value) ->
                                rejected.put(
                                        CompletionRejection.valueOf(key), number(rejections, key)));
        return new Protocol(
                number(data, "ownerEpoch"),
                number(data, "revision"),
                number(data, "sequence"),
                number(data, "accepted"),
                latest.isEmpty() ? Optional.empty() : Optional.of(attempt(latest.get(0))),
                rejected);
    }

    private static Map<String, Object> states(Map<String, Map<String, NodeState>> states) {
        var result = new LinkedHashMap<String, Object>();
        states.forEach(
                (id, edges) -> {
                    var mapped = new LinkedHashMap<String, Object>();
                    edges.forEach((source, state) -> mapped.put(source, state.name()));
                    result.put(id, mapped);
                });
        return result;
    }

    private static Map<String, Map<String, NodeState>> states(Object raw) {
        var result = new LinkedHashMap<String, Map<String, NodeState>>();
        object(raw)
                .asMap()
                .forEach(
                        (id, value) -> {
                            var edges = new LinkedHashMap<String, NodeState>();
                            object(value)
                                    .asMap()
                                    .forEach(
                                            (source, state) -> {
                                                if (!(state instanceof String name))
                                                    throw invalid(
                                                            InvalidCheckpointException.Reason.DATA);
                                                edges.put(
                                                        source, NodeState.valueOf((String) state));
                                            });
                            result.put(id, edges);
                        });
        return result;
    }

    private static Map<String, Map<String, NodeState>> nested(
            Map<String, Map<String, NodeState>> source) {
        var result = new LinkedHashMap<String, Map<String, NodeState>>();
        source.forEach((key, value) -> result.put(key, ordered(value)));
        return ordered(result);
    }
}
