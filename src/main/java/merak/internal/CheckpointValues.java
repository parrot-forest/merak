package merak.internal;

import merak.api.*;
import java.util.*;

/** 纯数据编解码；不反射类名，不重建Throwable，不执行宿主代码。 */
final class CheckpointValues {
    private CheckpointValues() {}

    static InvalidCheckpointException invalid(InvalidCheckpointException.Reason reason) {
        return new InvalidCheckpointException(reason);
    }

    static Values object(Object raw) {
        if (!(raw instanceof Map<?, ?> map)) throw invalid(InvalidCheckpointException.Reason.DATA);
        var result = new LinkedHashMap<String, Object>();
        map.forEach(
                (key, value) -> {
                    if (!(key instanceof String name) || value == null)
                        throw invalid(InvalidCheckpointException.Reason.DATA);
                    result.put((String) key, value);
                });
        return Values.copyOf(result);
    }

    static Object get(Values data, String key) {
        return data.get(key).orElseThrow(() -> invalid(InvalidCheckpointException.Reason.DATA));
    }

    static String text(Values data, String key) {
        if (!(get(data, key) instanceof String value))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return value;
    }

    static long number(Values data, String key) {
        var raw = get(data, key);
        if (raw instanceof Byte
                || raw instanceof Short
                || raw instanceof Integer
                || raw instanceof Long) return ((Number) raw).longValue();
        throw invalid(InvalidCheckpointException.Reason.DATA);
    }

    static int count(Values data, String key) {
        long value = number(data, key);
        if (value < 0 || value > Integer.MAX_VALUE)
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return (int) value;
    }

    static boolean flag(Values data, String key) {
        if (!(get(data, key) instanceof Boolean value))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return value;
    }

    static List<?> list(Values data, String key) {
        if (!(get(data, key) instanceof List<?> value))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return value;
    }

    static void fields(Values data, String... fields) {
        if (!data.asMap().keySet().equals(Set.of(fields)))
            throw invalid(InvalidCheckpointException.Reason.DATA);
    }

    static Map<String, Object> node(NodeIdentity node) {
        var data = new LinkedHashMap<String, Object>();
        data.put("runId", node.runId().toString());
        data.put("path", node.path());
        data.put("nodeId", node.nodeId());
        data.put("iteration", node.iteration());
        if (node.generation() != 0) data.put("generation", node.generation());
        return data;
    }

    static NodeIdentity node(Object raw) {
        var data = object(raw);
        if (data.get("generation").isPresent())
            fields(data, "runId", "path", "nodeId", "iteration", "generation");
        else fields(data, "runId", "path", "nodeId", "iteration");
        return new NodeIdentity(
                UUID.fromString(text(data, "runId")),
                text(data, "path"),
                text(data, "nodeId"),
                number(data, "iteration"),
                data.get("generation").isPresent() ? number(data, "generation") : 0);
    }

    static Map<String, Object> attempt(AttemptIdentity attempt) {
        return Map.of(
                "node",
                node(attempt.node()),
                "number",
                attempt.number(),
                "id",
                attempt.id().toString(),
                "ownerEpoch",
                attempt.ownerEpoch(),
                "createdRevision",
                attempt.createdRevision());
    }

    static AttemptIdentity attempt(Object raw) {
        var data = object(raw);
        fields(data, "node", "number", "id", "ownerEpoch", "createdRevision");
        return new AttemptIdentity(
                node(get(data, "node")),
                number(data, "number"),
                UUID.fromString(text(data, "id")),
                number(data, "ownerEpoch"),
                number(data, "createdRevision"));
    }

    static Map<String, Object> snapshot(NodeSnapshot snapshot) {
        var latest =
                snapshot.latestAttempt()
                        .map(
                                attempt ->
                                        Map.<String, Object>of(
                                                "id",
                                                attempt.identity().id().toString(),
                                                "ownerEpoch",
                                                attempt.identity().ownerEpoch(),
                                                "createdRevision",
                                                attempt.identity().createdRevision(),
                                                "state",
                                                attempt.state().name()))
                        .map(List::of)
                        .orElseGet(List::of);
        var data = new LinkedHashMap<String, Object>();
        data.put("state", snapshot.state().name());
        data.put("attempts", snapshot.attemptsStarted());
        data.put("latest", latest);
        if (snapshot.identity().generation() != 0)
            data.put("generation", snapshot.identity().generation());
        return data;
    }

    static NodeSnapshot snapshot(NodeIdentity node, Object raw) {
        var data = object(raw);
        if (data.get("generation").isPresent()) {
            fields(data, "state", "attempts", "latest", "generation");
            long generation = number(data, "generation");
            if (node.generation() != 0 && node.generation() != generation)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            node =
                    new NodeIdentity(
                            node.runId(), node.path(), node.nodeId(), node.iteration(), generation);
        } else fields(data, "state", "attempts", "latest");
        var latest = list(data, "latest");
        long count = number(data, "attempts");
        if (latest.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        Optional<AttemptSnapshot> attempt = Optional.empty();
        if (!latest.isEmpty()) {
            var value = object(latest.get(0));
            fields(value, "id", "ownerEpoch", "createdRevision", "state");
            attempt =
                    Optional.of(
                            new AttemptSnapshot(
                                    new AttemptIdentity(
                                            node,
                                            count,
                                            UUID.fromString(text(value, "id")),
                                            number(value, "ownerEpoch"),
                                            number(value, "createdRevision")),
                                    AttemptState.valueOf(text(value, "state"))));
        }
        return new NodeSnapshot(node, NodeState.valueOf(text(data, "state")), count, attempt);
    }

    static Map<String, Object> outcome(InputOutcome outcome) {
        return Map.of(
                "state",
                outcome.state().name(),
                "output",
                ExpansionValues.document(outcome.output()),
                "result",
                ExpansionValues.document(outcome.result()),
                "failureType",
                outcome.failureType().stream().toList());
    }

    static InputOutcome outcome(Object raw) {
        var data = object(raw);
        fields(data, "state", "output", "result", "failureType");
        var failure = list(data, "failureType");
        if (failure.size() > 1
                || !failure.isEmpty()
                        && (!(failure.get(0) instanceof String text) || text.isBlank()))
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return new InputOutcome(
                NodeState.valueOf(text(data, "state")),
                ExpansionValues.fromDocument(get(data, "output")),
                ExpansionValues.fromDocument(get(data, "result")),
                failure.isEmpty() ? Optional.empty() : Optional.of((String) failure.get(0)));
    }

    static AttemptIdentity owned(AttemptIdentity source, long ownerEpoch) {
        return new AttemptIdentity(
                source.node(), source.number(), source.id(), ownerEpoch, source.createdRevision());
    }

    static Map<String, Object> reference(merak.graph.GraphReference reference) {
        return Map.of(
                "graphId",
                reference.graphId(),
                "graphVersion",
                reference.graphVersion(),
                "schemaVersion",
                reference.schemaVersion(),
                "definitionHash",
                reference.definitionHash(),
                "handlerVersion",
                reference.handlerVersion());
    }

    static merak.graph.GraphReference reference(Object raw) {
        var data = object(raw);
        fields(
                data,
                "graphId",
                "graphVersion",
                "schemaVersion",
                "definitionHash",
                "handlerVersion");
        return new merak.graph.GraphReference(
                text(data, "graphId"),
                text(data, "graphVersion"),
                count(data, "schemaVersion"),
                text(data, "definitionHash"),
                text(data, "handlerVersion"));
    }

    static Map<String, Object> waitSnapshot(WaitSnapshot snapshot) {
        var request = snapshot.request();
        return Map.of(
                "waitId",
                snapshot.waitId().toString(),
                "attempt",
                attempt(snapshot.attempt()),
                "expiresAt",
                snapshot.expiresAt().toString(),
                "phase",
                snapshot.phase().name(),
                "acceptedEventId",
                snapshot.acceptedEventId().map(UUID::toString).stream().toList(),
                "request",
                Map.of(
                        "key",
                        request.key(),
                        "metadata",
                        request.metadata().asMap(),
                        "schema",
                        request.eventSchema().json(),
                        "timeoutNanos",
                        request.timeout().toNanos(),
                        "maxEventBytes",
                        request.maxEventBytes()));
    }

    static WaitSnapshot waitSnapshot(Object raw) {
        var data = object(raw);
        fields(data, "waitId", "attempt", "expiresAt", "phase", "acceptedEventId", "request");
        var request = object(get(data, "request"));
        fields(request, "key", "metadata", "schema", "timeoutNanos", "maxEventBytes");
        var restored =
                new WaitRequest(
                        text(request, "key"),
                        object(get(request, "metadata")),
                        merak.graph.ConfigurationSchema.of(text(request, "schema")),
                        java.time.Duration.ofNanos(number(request, "timeoutNanos")),
                        count(request, "maxEventBytes"));
        var accepted = list(data, "acceptedEventId");
        if (accepted.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        return new WaitSnapshot(
                UUID.fromString(text(data, "waitId")),
                attempt(get(data, "attempt")),
                restored,
                java.time.Instant.parse(text(data, "expiresAt")),
                WaitSnapshot.Phase.valueOf(text(data, "phase")),
                accepted.isEmpty()
                        ? Optional.empty()
                        : Optional.of(UUID.fromString((String) accepted.get(0))));
    }

    static String definitionHash(merak.graph.ActorAgentGraph graph) {
        try {
            return graph.plan().definitionHash("checkpoint.1");
        } catch (IllegalArgumentException | IllegalStateException failure) {
            throw invalid(InvalidCheckpointException.Reason.GRAPH);
        }
    }

    static Values contract(merak.graph.FanOutDefinition definition) {
        var limits = definition.limits();
        var contract =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "name",
                                definition.name(),
                                "graph",
                                definitionHash(definition.graph()),
                                "failurePolicy",
                                definition.failurePolicy().name(),
                                "limits",
                                List.of(
                                        limits.maxChildren(),
                                        limits.maxNodes(),
                                        limits.maxDepth(),
                                        limits.maxConcurrency(),
                                        limits.maxInputBytes(),
                                        limits.maxOutputBytes())));
        if (definition.resultMode() != merak.graph.FanOutDefinition.ResultMode.AGGREGATE)
            contract.put("resultMode", definition.resultMode().name());
        return Values.copyOf(contract);
    }

    static Values contract(merak.graph.LoopDefinition definition) {
        var limits = definition.limits();
        return Values.copyOf(
                Map.of(
                        "name",
                        definition.name(),
                        "graph",
                        definitionHash(definition.graph()),
                        "limits",
                        List.of(
                                limits.maxIterations(),
                                limits.maxNodes(),
                                limits.maxDepth(),
                                limits.maxStateBytes(),
                                limits.maxHistoryEntries(),
                                limits.maxHistoryBytes(),
                                limits.maxOutputBytes())));
    }

    static <K, V> Map<K, V> ordered(Map<K, V> map) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }
}
