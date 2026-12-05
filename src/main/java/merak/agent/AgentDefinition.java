package merak.agent;

import merak.api.Values;
import merak.graph.*;
import merak.internal.JsonConfiguration;
import java.util.*;

/** 不可变宿主配置；客户端闭包可持凭证，但数据合同、计划和上下文不保存凭证。 */
public record AgentDefinition(
        TaskReference model,
        ModelClient modelClient,
        Values modelConfiguration,
        String systemInstructions,
        ToolRegistry tools,
        Set<TaskReference> allowedTools,
        Set<String> grantedScopes,
        ConfigurationSchema outputSchema,
        AgentLimits limits,
        ToolAuthorizationPolicy authorizationPolicy,
        Optional<AgentGraphPolicy> graphPolicy) {
    public AgentDefinition(
            TaskReference model,
            ModelClient modelClient,
            Values modelConfiguration,
            String systemInstructions,
            ToolRegistry tools,
            Set<TaskReference> allowedTools,
            Set<String> grantedScopes,
            ConfigurationSchema outputSchema,
            AgentLimits limits,
            ToolAuthorizationPolicy authorizationPolicy) {
        this(
                model,
                modelClient,
                modelConfiguration,
                systemInstructions,
                tools,
                allowedTools,
                grantedScopes,
                outputSchema,
                limits,
                authorizationPolicy,
                Optional.empty());
    }

    public AgentDefinition(
            TaskReference model,
            ModelClient modelClient,
            Values modelConfiguration,
            String systemInstructions,
            ToolRegistry tools,
            Set<TaskReference> allowedTools,
            Set<String> grantedScopes,
            ConfigurationSchema outputSchema,
            AgentLimits limits) {
        this(
                model,
                modelClient,
                modelConfiguration,
                systemInstructions,
                tools,
                allowedTools,
                grantedScopes,
                outputSchema,
                limits,
                ToolAuthorizationPolicy.declaredScopes());
    }

    public AgentDefinition {
        Objects.requireNonNull(model, "model");
        Objects.requireNonNull(modelClient, "modelClient");
        modelConfiguration = JsonConfiguration.freeze(modelConfiguration);
        if (systemInstructions == null) throw new NullPointerException("systemInstructions");
        JsonConfiguration.freeze(Values.of("instructions", systemInstructions));
        tools = Objects.requireNonNull(tools, "tools").snapshot();
        allowedTools = Collections.unmodifiableSet(new LinkedHashSet<>(allowedTools));
        for (var reference : allowedTools) tools.resolve(reference);
        var scopes = new TreeSet<String>();
        Objects.requireNonNull(grantedScopes, "grantedScopes")
                .forEach(
                        scope -> {
                            AgentData.identifier(scope, "permission scope");
                            scopes.add(scope);
                        });
        grantedScopes = Collections.unmodifiableSet(scopes);
        Objects.requireNonNull(outputSchema, "outputSchema");
        Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(authorizationPolicy, "authorizationPolicy");
        graphPolicy = Objects.requireNonNull(graphPolicy, "graphPolicy");
        AgentData.bytes(
                Map.of("system", systemInstructions, "configuration", modelConfiguration.asMap()),
                limits.maxContextBytes());
        if (graphPolicy.isPresent()) {
            for (var tool : graphPolicy.orElseThrow().toolAdapters().values())
                if (!allowedTools.contains(tool))
                    throw new IllegalArgumentException(
                            "Graph tool adapter requires an allowed ToolRegistry version");
            if (graphPolicy.orElseThrow().maxFeedbackBytes() > limits.maxContextBytes())
                throw new IllegalArgumentException(
                        "Graph feedback exceeds the Agent context budget");
            var selected = graphPolicy.orElseThrow();
            var runtime = selected.runtimePolicy(grantedScopes, limits);
            AgentData.bytes(
                    Map.of(
                            "system",
                            systemInstructions,
                            "configuration",
                            modelConfiguration.asMap(),
                            "graphCapabilities",
                            selected.capabilities().mergedWith(runtime.capabilities()).asMap(),
                            "actionSchema",
                            AgentActionCodec.schema(true).json()),
                    limits.maxContextBytes());
        }
    }

    public AgentDefinition withGraphPolicy(AgentGraphPolicy policy) {
        return new AgentDefinition(
                model,
                modelClient,
                modelConfiguration,
                systemInstructions,
                tools,
                allowedTools,
                grantedScopes,
                outputSchema,
                limits,
                authorizationPolicy,
                Optional.of(Objects.requireNonNull(policy)));
    }

    @Override
    public String toString() {
        return "AgentDefinition{model=" + model + ", allowedTools=" + allowedTools.size() + "}";
    }
}
