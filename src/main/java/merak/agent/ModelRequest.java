package merak.agent;

import merak.api.Values;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.util.*;

/** 不含凭证或可执行工具；reservedTokens为本次总用量预留，供应商上限由适配器传递。 */
public record ModelRequest(
        TaskReference model,
        Values configuration,
        String goal,
        List<AgentMessage> context,
        List<ToolDescriptor> tools,
        long reservedTokens,
        long reservedEstimatedCostMicros,
        merak.graph.ConfigurationSchema outputSchema,
        AgentUsage usage,
        int remainingToolCalls,
        int remainingTurns,
        Values graphCapabilities) {
    public ModelRequest(
            TaskReference model,
            Values configuration,
            String goal,
            List<AgentMessage> context,
            List<ToolDescriptor> tools,
            long reservedTokens,
            long reservedEstimatedCostMicros,
            merak.graph.ConfigurationSchema outputSchema,
            AgentUsage usage,
            int remainingToolCalls,
            int remainingTurns) {
        this(
                model,
                configuration,
                goal,
                context,
                tools,
                reservedTokens,
                reservedEstimatedCostMicros,
                outputSchema,
                usage,
                remainingToolCalls,
                remainingTurns,
                Values.empty());
    }

    public ModelRequest(
            TaskReference model,
            Values configuration,
            String goal,
            List<AgentMessage> context,
            List<ToolDescriptor> tools,
            long reservedTokens,
            long reservedEstimatedCostMicros) {
        this(
                model,
                configuration,
                goal,
                context,
                tools,
                reservedTokens,
                reservedEstimatedCostMicros,
                merak.graph.ConfigurationSchema.anyObject(),
                new AgentUsage(
                        0,
                        0,
                        0,
                        0,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        false),
                0,
                0);
    }

    public ModelRequest {
        Objects.requireNonNull(model, "model");
        configuration = JsonConfiguration.freeze(configuration);
        if (goal == null || goal.isBlank() || reservedTokens < 1 || reservedEstimatedCostMicros < 0)
            throw new IllegalArgumentException("Invalid model request");
        context = List.copyOf(context);
        tools = List.copyOf(tools);
        Objects.requireNonNull(outputSchema, "outputSchema");
        Objects.requireNonNull(usage, "usage");
        if (remainingToolCalls < 0 || remainingTurns < 0)
            throw new IllegalArgumentException("Invalid remaining Agent budget");
        graphCapabilities =
                JsonConfiguration.freeze(
                        Objects.requireNonNull(graphCapabilities, "graphCapabilities"));
    }

    public merak.graph.ConfigurationSchema actionSchema() {
        return AgentActionCodec.schema(graphCapabilities.size() != 0);
    }

    @Override
    public String toString() {
        return "ModelRequest{model="
                + model
                + ", messages="
                + context.size()
                + ", tools="
                + tools.size()
                + "}";
    }
}
