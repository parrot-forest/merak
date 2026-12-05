package merak.internal;

import merak.api.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 冻结原SDK的只读恢复视图，后续任务状态写入不能改变它。 */
final class StopRecoveryViewCheckpoint {
    private StopRecoveryViewCheckpoint() {}

    static Values capture(TaskCheckpointView view) {
        var states = new LinkedHashMap<String, Object>();
        view.taskStates()
                .forEach(
                        (key, state) ->
                                states.put(
                                        key,
                                        Map.of(
                                                "revision",
                                                state.revision(),
                                                "data",
                                                state.data().asMap())));
        var scopes = new LinkedHashMap<String, Object>();
        view.scopeParameters()
                .forEach(
                        (path, parameters) ->
                                scopes.put(path, ExpansionValues.document(parameters)));
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "formatVersion",
                                view.scopeParents().isEmpty() ? 1 : 2,
                                "runId",
                                view.runId().toString(),
                                "ownerEpoch",
                                view.ownerEpoch(),
                                "parameters",
                                ExpansionValues.document(view.parameters()),
                                "taskStates",
                                states,
                                "scopeParameters",
                                scopes,
                                "nodes",
                                view.nodes().entrySet().stream()
                                        .map(
                                                entry ->
                                                        Map.of(
                                                                "key",
                                                                entry.getKey(),
                                                                "node",
                                                                node(entry.getValue().identity()),
                                                                "snapshot",
                                                                snapshot(entry.getValue())))
                                        .toList()));
        if (!view.scopeParents().isEmpty()) {
            var parents = new LinkedHashMap<String, Object>();
            view.scopeParents()
                    .forEach(
                            (path, parent) ->
                                    parents.put(
                                            path,
                                            Map.of(
                                                    "attempt",
                                                    attempt(parent.attempt()),
                                                    "definition",
                                                    parent.definition())));
            data.put("scopeParents", parents);
        }
        return JsonConfiguration.freeze(Values.copyOf(data));
    }

    static TaskCheckpointView decode(Values data, merak.MerakConfigurator configuration) {
        long format = number(data, "formatVersion");
        if (format == 1)
            fields(
                    data,
                    "formatVersion",
                    "runId",
                    "ownerEpoch",
                    "parameters",
                    "taskStates",
                    "scopeParameters",
                    "nodes");
        else if (format == 2)
            fields(
                    data,
                    "formatVersion",
                    "runId",
                    "ownerEpoch",
                    "parameters",
                    "taskStates",
                    "scopeParameters",
                    "nodes",
                    "scopeParents");
        else throw invalid(InvalidCheckpointException.Reason.DATA);
        var states =
                new TaskStates(
                        configuration.eventHistoryCapacity(),
                        configuration.maxEventBytes(),
                        null,
                        null,
                        null);
        states.restore(object(get(data, "taskStates")));
        var rows = list(data, "nodes");
        var parameters = object(get(data, "scopeParameters"));
        if (rows.size() > configuration.maxNodesPerRun()
                || parameters.size() > configuration.maxNodesPerRun())
            throw invalid(InvalidCheckpointException.Reason.LIMIT);
        var nodes = new LinkedHashMap<String, NodeSnapshot>();
        var scopes = new LinkedHashMap<String, Values>();
        for (var raw : rows) {
            var row = object(raw);
            fields(row, "key", "node", "snapshot");
            var identity = node(get(row, "node"));
            var key = text(row, "key");
            var node = snapshot(identity, get(row, "snapshot"));
            if (!IndexCheckpoint.key(identity).equals(key)
                    || !ExecutionCoordinator.validNodeState(node)
                    || nodes.put(key, node) != null)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        }
        parameters
                .asMap()
                .forEach((path, value) -> scopes.put(path, ExpansionValues.fromDocument(value)));
        var parents = new LinkedHashMap<String, TaskScopeParent>();
        if (format == 2) {
            var saved = object(get(data, "scopeParents"));
            if (saved.size() == 0 || saved.size() > configuration.maxNodesPerRun())
                throw invalid(InvalidCheckpointException.Reason.LIMIT);
            saved.asMap()
                    .forEach(
                            (path, raw) -> {
                                var row = object(raw);
                                fields(row, "attempt", "definition");
                                parents.put(
                                        path,
                                        new TaskScopeParent(
                                                attempt(get(row, "attempt")),
                                                text(row, "definition")));
                            });
        }
        return new TaskCheckpointView(
                UUID.fromString(text(data, "runId")),
                number(data, "ownerEpoch"),
                true,
                ExpansionValues.fromDocument(get(data, "parameters")),
                states.snapshots(),
                nodes,
                scopes,
                parents);
    }

    static void validate(
            TaskCheckpointView view,
            AttemptIdentity source,
            UUID runId,
            Values parameters,
            Map<String, TaskStateSnapshot> currentStates,
            ScopeHistoryCheckpoint.Image scopes,
            long savedEpoch,
            long savedRevision) {
        if (!view.runId().equals(runId)
                || !scopes.runId().equals(runId)
                || view.ownerEpoch() < source.ownerEpoch()
                || view.ownerEpoch() > savedEpoch
                || !view.parameters().equals(parameters)
                || !parameters.equals(view.scopeParameters().get("/")))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        view.taskStates()
                .forEach(
                        (key, previous) -> {
                            var current = currentStates.get(key);
                            if (current == null
                                    || current.revision() < previous.revision()
                                    || current.revision() == previous.revision()
                                            && !current.data().equals(previous.data()))
                                throw invalid(InvalidCheckpointException.Reason.STATE);
                        });
        if (!scopes.scopes().keySet().containsAll(view.scopeParameters().keySet()))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        view.scopeParents()
                .forEach(
                        (path, parent) -> {
                            var scope = scopes.scopes().get(path);
                            if (scope == null
                                    || !scope.origin()
                                            .parent()
                                            .equals(Optional.of(parent.attempt()))
                                    || !scope.origin().definition().equals(parent.definition()))
                                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                        });
        for (var node : view.nodes().values()) {
            var scope = scopes.scopes().get(node.identity().path());
            if (scope == null
                    || !node.identity().runId().equals(runId)
                    || node.identity().iteration() != scope.origin().iteration())
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var current = scope.nodes().get(node.identity().nodeId());
            if (current == null || !current.identity().equals(node.identity()))
                current =
                        scope.topology().retired().values().stream()
                                .map(ScopeTopologySnapshot.Instance::node)
                                .filter(value -> value.identity().equals(node.identity()))
                                .findFirst()
                                .orElse(null);
            if (current == null || node.attemptsStarted() > current.attemptsStarted())
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            node.latestAttempt()
                    .ifPresent(
                            attempt -> {
                                if (attempt.identity().ownerEpoch() > view.ownerEpoch()
                                        || attempt.identity().createdRevision() > savedRevision)
                                    throw invalid(InvalidCheckpointException.Reason.IDENTITY);
                                ScopeHistoryCheckpoint.validateSource(scope, attempt.identity());
                            });
        }
    }
}
