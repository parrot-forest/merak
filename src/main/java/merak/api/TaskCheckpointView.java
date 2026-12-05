package merak.api;

import java.util.*;

/** 接管前的只读数据；epoch为已保存owner，不授予执行权限，不包含工厂或存储入口。 */
public record TaskCheckpointView(
        UUID runId,
        long ownerEpoch,
        boolean restoring,
        Values parameters,
        Map<String, TaskStateSnapshot> taskStates,
        Map<String, NodeSnapshot> nodes,
        Map<String, Values> scopeParameters,
        Map<String, TaskScopeParent> scopeParents) {
    public TaskCheckpointView(
            UUID runId,
            long ownerEpoch,
            boolean restoring,
            Values parameters,
            Map<String, TaskStateSnapshot> taskStates,
            Map<String, NodeSnapshot> nodes,
            Map<String, Values> scopeParameters) {
        this(
                runId,
                ownerEpoch,
                restoring,
                parameters,
                taskStates,
                nodes,
                scopeParameters,
                Map.of());
    }

    public TaskCheckpointView {
        Objects.requireNonNull(runId);
        if (ownerEpoch < 0) throw new IllegalArgumentException("Invalid checkpoint epoch");
        parameters = merak.internal.ExpansionValues.freeze(parameters);
        taskStates = Collections.unmodifiableMap(new LinkedHashMap<>(taskStates));
        nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        var scopes = new LinkedHashMap<String, Values>();
        scopeParameters.forEach(
                (path, values) ->
                        scopes.put(
                                Objects.requireNonNull(path),
                                merak.internal.ExpansionValues.freeze(values)));
        scopeParameters = Collections.unmodifiableMap(scopes);
        var parents = new LinkedHashMap<String, TaskScopeParent>();
        scopeParents.forEach(
                (path, parent) -> {
                    Objects.requireNonNull(path);
                    Objects.requireNonNull(parent);
                    if (path.equals("/")
                            || !path.startsWith(parent.attempt().node().path())
                            || !path.endsWith("/")
                            || !parent.attempt().node().runId().equals(runId)
                            || parent.attempt().ownerEpoch() > ownerEpoch)
                        throw new IllegalArgumentException("Invalid scope parent identity");
                    parents.put(path, parent);
                });
        scopeParents = Collections.unmodifiableMap(parents);
    }
}
