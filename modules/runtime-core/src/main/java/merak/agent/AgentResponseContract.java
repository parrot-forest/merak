package merak.agent;

import merak.graph.*;
import java.time.Duration;
import java.util.*;

/** 仅持不可变数据合同；SDK长期回调不捕获客户端、凭证、系统规则或运行输入。 */
final class AgentResponseContract {
    private final ConfigurationSchema output;
    private final Map<TaskReference, ToolDescriptor> tools;
    private final Set<String> scopes;
    private final int maxCalls;
    private final Duration maxWait;
    private final Set<merak.api.GraphEvolutionMode> graphModes;
    private final int graphBytes;

    private AgentResponseContract(AgentDefinition definition) {
        output = definition.outputSchema();
        scopes = definition.grantedScopes();
        maxCalls = definition.limits().maxCallsPerTurn();
        maxWait = definition.limits().maxApprovalWait();
        var descriptors = new LinkedHashMap<TaskReference, ToolDescriptor>();
        for (var reference : definition.allowedTools())
            descriptors.put(reference, definition.tools().resolve(reference).descriptor());
        tools = Collections.unmodifiableMap(descriptors);
        graphModes =
                definition.graphPolicy().map(policy -> policy.evolution().modes()).orElse(Set.of());
        graphBytes =
                definition
                        .graphPolicy()
                        .map(policy -> policy.evolution().limits().maxDocumentBytes())
                        .orElse(0);
    }

    static AgentResponseContract of(AgentDefinition definition) {
        return new AgentResponseContract(definition);
    }

    void validate(AgentAction action) {
        if (action instanceof AgentAction.Finish finish) output.validateAndFreeze(finish.output());
        else if (action instanceof AgentAction.CallTools calls) calls(calls.calls());
        else if (action instanceof AgentAction.AwaitEvent wait) {
            calls(wait.calls());
            if (wait.timeout().compareTo(maxWait) > 0)
                throw new AgentExecutionException("INVALID_APPROVAL_TIMEOUT");
        } else if (action instanceof AgentAction.EvolveGraph graph) {
            if (graphModes.isEmpty()) throw new AgentExecutionException("GRAPH_PLANS_DISABLED");
            if (!graphModes.contains(graph.plan().mode()))
                throw new AgentExecutionException("GRAPH_MODE_NOT_ALLOWED");
            if (graph.plan().documentBytes() > graphBytes)
                throw new AgentBudgetExceededException("Graph plan document budget exhausted");
        }
    }

    private void calls(List<ToolCall> calls) {
        if (calls.size() > maxCalls) throw new AgentExecutionException("TOOL_BATCH_LIMIT");
        for (var call : calls) {
            var descriptor = tools.get(call.tool());
            if (descriptor == null) throw new AgentExecutionException("TOOL_NOT_ALLOWED");
            if (!scopes.containsAll(descriptor.requiredScopes()))
                throw new AgentExecutionException("TOOL_PERMISSION_DENIED");
            descriptor.inputSchema().validateAndFreeze(call.arguments());
        }
    }
}
