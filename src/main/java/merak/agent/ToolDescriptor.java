package merak.agent;

import merak.graph.*;
import java.time.Duration;
import java.util.*;

/** 工具合同来自宿主登记，不采信模型/工具文本自报的权限或幂等能力。 */
public record ToolDescriptor(
        TaskReference reference,
        ConfigurationSchema inputSchema,
        ConfigurationSchema outputSchema,
        TaskDescriptor.Effect effect,
        TaskDescriptor.Recovery recovery,
        Duration timeout,
        String category,
        int maxConcurrency,
        long estimatedCostReservationMicros,
        Set<String> requiredScopes,
        boolean requiresApproval,
        CancellationCapability cancellationCapability) {
    public ToolDescriptor(
            TaskReference reference,
            ConfigurationSchema inputSchema,
            ConfigurationSchema outputSchema,
            TaskDescriptor.Effect effect,
            TaskDescriptor.Recovery recovery,
            Duration timeout,
            String category,
            int maxConcurrency,
            long estimatedCostReservationMicros,
            Set<String> requiredScopes,
            boolean requiresApproval) {
        this(
                reference,
                inputSchema,
                outputSchema,
                effect,
                recovery,
                timeout,
                category,
                maxConcurrency,
                estimatedCostReservationMicros,
                requiredScopes,
                requiresApproval,
                CancellationCapability.UNSPECIFIED);
    }

    public ToolDescriptor {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(inputSchema, "inputSchema");
        Objects.requireNonNull(outputSchema, "outputSchema");
        new TaskDescriptor(reference, inputSchema, effect, recovery);
        Objects.requireNonNull(cancellationCapability, "cancellationCapability");
        if (effect == TaskDescriptor.Effect.UNKNOWN
                || merak.internal.Durations.checkedNanos(timeout) == 0
                || maxConcurrency < 1
                || estimatedCostReservationMicros < 0)
            throw new IllegalArgumentException("Tools require declared effects and finite limits");
        merak.api.AsyncTask.validateOperationCategory(category);
        var scopes = new TreeSet<String>();
        Objects.requireNonNull(requiredScopes, "requiredScopes")
                .forEach(
                        scope -> {
                            AgentData.identifier(scope, "permission scope");
                            scopes.add(scope);
                        });
        requiredScopes = Collections.unmodifiableSet(scopes);
    }
}
