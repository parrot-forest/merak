package merak.agent;

import merak.api.*;
import java.util.*;

/** 原存储准备执行面的纯合同核对；不调用模型、工具、授权器或任务工厂。 */
final class AgentCheckpointValidation {
    private AgentCheckpointValidation() {}

    static void validateNamed(
            AgentDefinition definition,
            String contract,
            String sessionKey,
            String metaKey,
            TaskCheckpointView checkpoint) {
        for (var reference : definition.allowedTools()) {
            var binding = definition.tools().resolve(reference);
            if (binding.descriptor().recovery() == merak.graph.TaskDescriptor.Recovery.RECONCILE
                    && !(binding.client() instanceof ReconcilingToolClient)) throw invalid();
        }
        if (!checkpoint.restoring()) return;
        var metaSnap = checkpoint.taskStates().get(metaKey);
        if (metaSnap != null) {
            Values meta = metaSnap.data();
            AgentDocuments.fields(
                    meta,
                    "formatVersion",
                    "ownerNodePath",
                    "contractHash",
                    "epoch",
                    "status",
                    "cumulativeTokens",
                    "cumulativeCostMicros");
            if (!Integer.valueOf(1).equals(meta.get("formatVersion").orElseThrow())) throw invalid();
            if (!contract.equals(meta.require("contractHash", String.class))) throw invalid();
        }
        var saved = checkpoint.taskStates().get(sessionKey);
        if (saved == null) return;
        var format = saved.data().get("formatVersion").orElseThrow();
        if (!Integer.valueOf(AgentSessionState.FORMAT_VERSION).equals(format)) throw invalid();
        var state =
                AgentSessionState.restore(
                        contract,
                        definition.limits(),
                        definition.allowedTools().stream()
                                .map(
                                        reference ->
                                                definition.tools().resolve(reference).descriptor())
                                .toList(),
                        saved.data());
        for (var operation : state.operations()) {
            if (operation.phase() == AgentSessionState.Phase.SUCCEEDED) {
                validateResult(definition, operation);
            }
        }
    }

    static void validate(
            AgentDefinition definition, String contract, TaskCheckpointView checkpoint) {
        var input =
                AgentInput.fromValues(
                        AgentDocuments.object(
                                checkpoint.parameters().get("agentInput").orElseThrow()));
        AgentWindow.initial(definition, input);
        for (var reference : definition.allowedTools()) {
            var binding = definition.tools().resolve(reference);
            if (binding.descriptor().recovery() == merak.graph.TaskDescriptor.Recovery.RECONCILE
                    && !(binding.client() instanceof ReconcilingToolClient)) throw invalid();
        }
        if (!checkpoint.restoring()) return;
        var saved = checkpoint.taskStates().get(AgentSessionAccess.KEY);
        if (saved == null) {
            if (checkpoint.nodes().values().stream()
                    .anyMatch(
                            node ->
                                    !node.identity().path().equals("/")
                                            || node.identity().nodeId().equals("agent.loop")
                                                    && node.state() == NodeState.CHILD_WAIT))
                throw invalid();
            return;
        }
        var format = saved.data().get("formatVersion").orElseThrow();
        if (!Integer.valueOf(AgentSessionState.FORMAT_VERSION).equals(format)) throw invalid();
        var state =
                AgentSessionState.restore(
                        contract,
                        definition.limits(),
                        definition.allowedTools().stream()
                                .map(
                                        reference ->
                                                definition.tools().resolve(reference).descriptor())
                                .toList(),
                        saved.data());
        if (!state.planFeedbackKeys().isEmpty() && definition.graphPolicy().isEmpty())
            throw invalid();
        if (!state.batchTurns().isEmpty()
                && definition
                        .graphPolicy()
                        .filter(policy -> !policy.toolAdapters().isEmpty())
                        .isEmpty()) throw invalid();
        var rounds = roundScopes(checkpoint);
        var toolScopes = toolScopes(checkpoint, rounds);
        var graphTools = graphToolScopes(definition, checkpoint, state, rounds);
        var batches = new HashSet<String>();
        for (var node : checkpoint.nodes().values())
            if (rounds.contains(node.identity().path()) && scatter(node))
                batches.add(AgentCallContext.operationKey(node.identity()));
        graphTools.values().forEach(tool -> batches.add(tool.batch()));
        if (!batches.containsAll(state.batchKeys())) throw invalid();
        var feedback = new HashSet<String>();
        checkpoint.nodes().values().stream()
                .filter(
                        node ->
                                rounds.contains(node.identity().path())
                                        && node.identity().nodeId().equals("after.plan"))
                .forEach(node -> feedback.add(AgentCallContext.operationKey(node.identity())));
        if (!feedback.containsAll(state.planFeedbackKeys())
                || state.planRepairs()
                        > definition.graphPolicy().map(AgentGraphPolicy::maxPlanRepairs).orElse(0))
            throw invalid();
        for (var entry : checkpoint.scopeParameters().entrySet()) {
            var parameters = entry.getValue();
            if (rounds.contains(entry.getKey()))
                AgentWindow.fromValues(definition, input, parameters);
            else if (graphTools.containsKey(entry.getKey())) {
                AgentDocuments.fields(parameters, "batch", "action");
                var tool = graphTools.get(entry.getKey());
                var action =
                        (AgentAction.CallTools)
                                AgentActionCodec.fromValues(
                                        AgentDocuments.object(
                                                parameters.get("action").orElseThrow()));
                if (!parameters.require("batch", String.class).equals(tool.batch())
                        || !action.calls().equals(List.of(tool.call()))) throw invalid();
            } else if (toolScopes.contains(entry.getKey())) {
                AgentDocuments.fields(parameters, "slot", "batch", "call");
                int slot =
                        AgentDocuments.integer(parameters.get("slot").orElseThrow())
                                .intValueExact();
                if (slot < 0 || slot >= definition.limits().maxCallsPerTurn()) throw invalid();
                var action =
                        (AgentAction.CallTools)
                                AgentActionCodec.fromValues(
                                        AgentDocuments.object(
                                                parameters.get("call").orElseThrow()));
                var operation =
                        state.operation(
                                        AgentSessionState.toolKey(
                                                parameters.require("batch", String.class), slot))
                                .orElseThrow();
                if (!operation.call().equals(Optional.of(action.calls().get(0)))
                        || action.calls().size() != 1) throw invalid();
            }
        }
        for (var operation : state.operations()) {
            var intent = state.intent(operation.key());
            if (intent.isEmpty()) {
                if (operation.phase() != AgentSessionState.Phase.PLANNED
                        && operation.phase() != AgentSessionState.Phase.CANCELLED) throw invalid();
            } else {
                var attempt = intent.get();
                var identity = attempt.node();
                var node =
                        checkpoint
                                .nodes()
                                .get(
                                        identity.path().equals("/")
                                                ? identity.nodeId()
                                                : identity.path() + identity.nodeId());
                if (!identity.runId().equals(checkpoint.runId())
                        || attempt.ownerEpoch() > checkpoint.ownerEpoch()
                        || node == null
                        || !node.identity().equals(identity)) throw invalid();
                var latest = node.latestAttempt().orElseThrow().identity();
                boolean nextAfterProof =
                        operation.phase() == AgentSessionState.Phase.NOT_STARTED
                                && latest.number() > attempt.number()
                                && latest.createdRevision() > attempt.createdRevision();
                if (!nextAfterProof
                        && (!latest.id().equals(attempt.id())
                                || latest.number() != attempt.number()
                                || latest.createdRevision() != attempt.createdRevision()))
                    throw invalid();
                if (operation.call().isEmpty()) {
                    if (!rounds.contains(identity.path()) || !identity.nodeId().equals("model"))
                        throw invalid();
                    var parameters = checkpoint.scopeParameters().get(identity.path());
                    if (parameters != null
                            && !operation
                                    .requestHash()
                                    .equals(
                                            AgentData.hash(
                                                    AgentWindow.fromValues(
                                                                    definition, input, parameters)
                                                            .toValues()))) throw invalid();
                } else if (graphTools.containsKey(identity.path())) {
                    var tool = graphTools.get(identity.path());
                    if (!identity.nodeId().equals("tool.invoke")
                            || !operation.key().equals(AgentSessionState.toolKey(tool.batch(), 0))
                            || !operation.call().equals(Optional.of(tool.call()))) throw invalid();
                } else if (!toolScopes.contains(identity.path())
                        || !identity.nodeId().startsWith("tool.")) throw invalid();
            }
            if (operation.phase() == AgentSessionState.Phase.SUCCEEDED)
                validateResult(definition, operation);
        }
    }

    private record GraphToolScope(String batch, ToolCall call) {}

    private static Map<String, GraphToolScope> graphToolScopes(
            AgentDefinition definition,
            TaskCheckpointView checkpoint,
            AgentSessionState state,
            Set<String> rounds) {
        var adapters =
                definition.graphPolicy().map(AgentGraphPolicy::toolAdapters).orElse(Map.of());
        if (adapters.isEmpty()) return Map.of();
        var definitions = new HashMap<String, merak.graph.TaskReference>();
        adapters.forEach(
                (task, tool) -> definitions.put(AgentGraphPolicy.toolDefinition(task, tool), tool));
        var scopes = new LinkedHashMap<String, GraphToolScope>();
        // Parent identities and definitions come from the already validated runtime scope archive.
        checkpoint
                .scopeParents()
                .forEach(
                        (path, origin) -> {
                            var tool = definitions.get(origin.definition());
                            if (tool == null) return;
                            var parent = origin.attempt();
                            var identity = parent.node();
                            if (!path.equals(
                                    identity.path()
                                            + "expand."
                                            + segment(identity.nodeId())
                                            + "."
                                            + parent.id()
                                            + "/item.0/")) throw invalid();
                            var batch = AgentCallContext.operationKey(identity);
                            var operation = state.operation(AgentSessionState.toolKey(batch, 0));
                            if (operation.isEmpty()) return;
                            var call =
                                    operation
                                            .orElseThrow()
                                            .call()
                                            .orElseThrow(AgentCheckpointValidation::invalid);
                            if (!call.id().equals(batch)
                                    || !call.tool().equals(tool)
                                    || state.operation(AgentSessionState.toolKey(batch, 1))
                                            .isPresent()) throw invalid();
                            var modelKey = state.batchTurns().get(batch);
                            if (modelKey == null) throw invalid();
                            var model =
                                    state.operation(modelKey)
                                            .orElseThrow(AgentCheckpointValidation::invalid);
                            var intent =
                                    state.intent(modelKey)
                                            .orElseThrow(AgentCheckpointValidation::invalid);
                            if (model.call().isPresent()
                                    || model.phase() != AgentSessionState.Phase.SUCCEEDED
                                    || !rounds.contains(intent.node().path())
                                    || !identity.path().startsWith(intent.node().path())
                                    || !(AgentActionCodec.fromValues(
                                                    AgentDocuments.object(
                                                            model.result()
                                                                    .get("action")
                                                                    .orElseThrow()))
                                            instanceof AgentAction.EvolveGraph)) throw invalid();
                            for (var name :
                                    List.of(
                                            "tool.authorize",
                                            "tool.reserve",
                                            "tool.invoke",
                                            "tool.collect")) {
                                var node = checkpoint.nodes().get(path + name);
                                if (node == null
                                        || !node.identity().path().equals(path)
                                        || !node.identity().nodeId().equals(name)
                                        || node.identity().iteration() != identity.iteration())
                                    throw invalid();
                            }
                            scopes.put(path, new GraphToolScope(batch, call));
                        });
        return Map.copyOf(scopes);
    }

    private static Set<String> roundScopes(TaskCheckpointView checkpoint) {
        var root = checkpoint.nodes().get("agent.loop");
        if (root == null || !root.identity().path().equals("/")) throw invalid();
        var attempt = root.latestAttempt().orElseThrow().identity();
        String prefix = "/loop." + segment("agent.loop") + "." + attempt.id() + "/iteration.";
        var paths = new HashSet<String>();
        for (var node : checkpoint.nodes().values())
            if (node.identity().nodeId().equals("model")
                    && node.identity().path().equals(prefix + node.identity().iteration() + "/"))
                paths.add(node.identity().path());
        return paths;
    }

    private static Set<String> toolScopes(TaskCheckpointView checkpoint, Set<String> rounds) {
        var prefixes = new HashSet<String>();
        for (var node : checkpoint.nodes().values())
            if (rounds.contains(node.identity().path()) && scatter(node))
                node.latestAttempt()
                        .ifPresent(
                                attempt ->
                                        prefixes.add(
                                                node.identity().path()
                                                        + "expand."
                                                        + segment(node.identity().nodeId())
                                                        + "."
                                                        + attempt.identity().id()
                                                        + "/item."));
        var paths = new HashSet<String>();
        for (var path : checkpoint.scopeParameters().keySet())
            for (var prefix : prefixes)
                if (path.startsWith(prefix)
                        && path.substring(prefix.length()).matches("(0|[1-9][0-9]*)/"))
                    paths.add(path);
        // 已完成scope不再携带参数，但其意图仍需按原父尝试验证。
        for (var node : checkpoint.nodes().values())
            for (var prefix : prefixes) {
                var path = node.identity().path();
                if (path.startsWith(prefix)
                        && path.substring(prefix.length()).matches("(0|[1-9][0-9]*)/"))
                    paths.add(path);
            }
        return paths;
    }

    private static boolean scatter(NodeSnapshot node) {
        return node.identity().nodeId().equals("scatter")
                || node.identity().nodeId().equals("approved.scatter");
    }

    private static String segment(String id) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(id.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static void validateResult(
            AgentDefinition definition, AgentSessionState.Operation operation) {
        if (operation.result().get("failureType").isPresent()) {
            AgentDocuments.fields(operation.result(), "failureType");
            var type = operation.result().require("failureType", String.class);
            if (type.length() > 256 || !type.matches("[A-Za-z0-9_.$]+")) throw invalid();
            return;
        }
        if (operation.call().isPresent()) {
            AgentDocuments.fields(operation.result(), "value");
            var descriptor = definition.tools().resolve(operation.call().get().tool()).descriptor();
            var value =
                    descriptor
                            .outputSchema()
                            .validateAndFreeze(
                                    AgentDocuments.object(
                                            operation.result().get("value").orElseThrow()));
            AgentData.bytes(value.asMap(), definition.limits().maxToolOutputBytes());
        } else {
            AgentDocuments.fields(operation.result(), "action");
            var action =
                    AgentActionCodec.fromValues(
                            AgentDocuments.object(operation.result().get("action").orElseThrow()));
            AgentResponseContract.of(definition).validate(action);
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid Agent checkpoint contract");
    }
}
