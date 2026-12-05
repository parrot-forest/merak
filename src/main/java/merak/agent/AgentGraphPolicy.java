package merak.agent;

import merak.api.Values;
import merak.graph.GraphEvolutionPolicy;
import merak.graph.GraphEvolutionAuthorization;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.util.*;

/** 显式授予Agent的图能力；模型只能看到只读清单，执行仍进入宿主原owner。 */
public record AgentGraphPolicy(
        GraphEvolutionPolicy evolution,
        int maxFeedbackBytes,
        int maxPlanRepairs,
        Optional<AgentGraphAuthorizationPolicy> authorization,
        Map<TaskReference, TaskReference> toolAdapters) {
    public AgentGraphPolicy(
            GraphEvolutionPolicy evolution,
            int maxFeedbackBytes,
            int maxPlanRepairs,
            Optional<AgentGraphAuthorizationPolicy> authorization) {
        this(evolution, maxFeedbackBytes, maxPlanRepairs, authorization, Map.of());
    }

    public AgentGraphPolicy(
            GraphEvolutionPolicy evolution, int maxFeedbackBytes, int maxPlanRepairs) {
        this(evolution, maxFeedbackBytes, maxPlanRepairs, Optional.empty());
    }

    public AgentGraphPolicy(GraphEvolutionPolicy evolution, int maxFeedbackBytes) {
        this(evolution, maxFeedbackBytes, 2);
    }

    public AgentGraphPolicy {
        Objects.requireNonNull(evolution, "evolution");
        Objects.requireNonNull(authorization, "authorization");
        var adapters =
                new TreeMap<TaskReference, TaskReference>(
                        Comparator.comparing(TaskReference::type)
                                .thenComparing(TaskReference::version));
        Objects.requireNonNull(toolAdapters, "toolAdapters")
                .forEach(
                        (task, tool) ->
                                adapters.put(
                                        Objects.requireNonNull(task),
                                        Objects.requireNonNull(tool)));
        toolAdapters = Collections.unmodifiableMap(new LinkedHashMap<>(adapters));
        if (evolution.modes().isEmpty() || maxFeedbackBytes < 1024 || maxFeedbackBytes > 1_048_576)
            throw new IllegalArgumentException("Invalid Agent graph policy");
        if (maxPlanRepairs < 0 || maxPlanRepairs > 10000)
            throw new IllegalArgumentException("Invalid Agent plan repair limit");
        if (evolution.capabilities().require("tasks", List.class).isEmpty()
                && toolAdapters.isEmpty())
            throw new IllegalArgumentException(
                    "Agent graph policy needs an explicit executable task capability");
    }

    public static AgentGraphPolicy of(GraphEvolutionPolicy evolution) {
        return new AgentGraphPolicy(evolution, 65536);
    }

    /** 映射key为计划公开任务版本，value为已允许的ToolRegistry确切版本。 */
    public static AgentGraphPolicy of(
            GraphEvolutionPolicy evolution, Map<TaskReference, TaskReference> adapters) {
        return new AgentGraphPolicy(evolution, 65536, 2, Optional.empty(), adapters);
    }

    public AgentGraphPolicy withToolAdapters(Map<TaskReference, TaskReference> adapters) {
        return new AgentGraphPolicy(
                evolution, maxFeedbackBytes, maxPlanRepairs, authorization, adapters);
    }

    public AgentGraphPolicy withAuthorization(AgentGraphAuthorizationPolicy policy) {
        return new AgentGraphPolicy(
                evolution,
                maxFeedbackBytes,
                maxPlanRepairs,
                Optional.of(Objects.requireNonNull(policy)),
                toolAdapters);
    }

    public boolean requiresApproval() {
        return authorization.map(AgentGraphAuthorizationPolicy::requiresApproval).orElse(false)
                || evolution
                        .authorization()
                        .flatMap(GraphEvolutionAuthorization::approval)
                        .isPresent();
    }

    GraphEvolutionPolicy runtimePolicy(Set<String> granted, AgentLimits limits) {
        var previous = evolution.authorization();
        if (authorization.isEmpty() && previous.isEmpty()) return evolution;
        var timeout =
                previous.map(GraphEvolutionAuthorization::timeout)
                        .filter(value -> value.compareTo(limits.modelTimeout()) < 0)
                        .orElse(limits.modelTimeout());
        var approval = previous.flatMap(GraphEvolutionAuthorization::approval);
        if (requiresApproval() && approval.isEmpty())
            approval =
                    Optional.of(
                            new GraphEvolutionAuthorization.Approval(
                                    limits.maxApprovalWait(), limits.maxEventBytes()));
        approval =
                approval.map(
                        value ->
                                new GraphEvolutionAuthorization.Approval(
                                        value.timeout().compareTo(limits.maxApprovalWait()) < 0
                                                ? value.timeout()
                                                : limits.maxApprovalWait(),
                                        Math.min(value.maxEventBytes(), limits.maxEventBytes())));
        if (authorization.isEmpty()) {
            var original = previous.orElseThrow();
            return evolution.withAuthorization(
                    new GraphEvolutionAuthorization(
                            original.reference(), timeout, approval, original.authorizer()));
        }
        var host = authorization.orElseThrow();
        var scopes = Set.copyOf(granted);
        var contract = new LinkedHashMap<String, Object>();
        contract.put("agent", host.contract().asMap());
        contract.put("grantedScopes", scopes.stream().sorted().toList());
        previous.ifPresent(value -> contract.put("previous", value.contract().asMap()));
        var reference =
                new TaskReference(
                        "merak.agent.graph-authorization", AgentData.hash(Values.copyOf(contract)));
        return evolution.withAuthorization(
                new GraphEvolutionAuthorization(
                        reference,
                        timeout,
                        approval,
                        request -> {
                            if (!scopes.containsAll(host.requiredScopes())) return false;
                            if (previous.isPresent()
                                    && !previous.orElseThrow().authorizer().authorize(request))
                                return false;
                            var stage =
                                    switch (request.stage()) {
                                        case BEFORE_COMPILE ->
                                                AgentGraphAuthorizationRequest.Stage.BEFORE_WAIT;
                                        case AFTER_APPROVAL ->
                                                AgentGraphAuthorizationRequest.Stage.AFTER_APPROVAL;
                                        case BEFORE_APPLY, BEFORE_COMMIT ->
                                                AgentGraphAuthorizationRequest.Stage
                                                        .BEFORE_EXECUTION;
                                        case BEFORE_RECOVERY ->
                                                AgentGraphAuthorizationRequest.Stage
                                                        .BEFORE_RECOVERY;
                                    };
                            var proposal =
                                    request.proposal()
                                            .withFailurePolicy(
                                                    merak.api.GraphEvolutionRequest.FailurePolicy
                                                            .FAIL_NODE);
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_COMPILE
                                    && !host.authorizer()
                                            .authorize(
                                                    new AgentGraphAuthorizationRequest(
                                                            request.attempt(),
                                                            proposal,
                                                            request.policyHash(),
                                                            scopes,
                                                            AgentGraphAuthorizationRequest.Stage
                                                                    .DECISION))) return false;
                            return host.authorizer()
                                    .authorize(
                                            new AgentGraphAuthorizationRequest(
                                                    request.attempt(),
                                                    proposal,
                                                    request.policyHash(),
                                                    scopes,
                                                    stage));
                        }));
    }

    public Values capabilities() {
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "maxFeedbackBytes",
                                maxFeedbackBytes,
                                "maxPlanRepairs",
                                maxPlanRepairs));
        if (!toolAdapters.isEmpty()) data.put("toolAdapters", adapterContracts());
        authorization.ifPresent(policy -> data.put("authorization", policy.contract().asMap()));
        return JsonConfiguration.freeze(evolution.capabilities().mergedWith(Values.copyOf(data)));
    }

    List<Map<String, String>> adapterContracts() {
        return toolAdapters.entrySet().stream()
                .map(
                        entry ->
                                Map.of(
                                        "type",
                                        entry.getKey().type(),
                                        "version",
                                        entry.getKey().version(),
                                        "toolType",
                                        entry.getValue().type(),
                                        "toolVersion",
                                        entry.getValue().version(),
                                        "adapterVersion",
                                        "1"))
                .toList();
    }

    static String toolDefinition(TaskReference task, TaskReference tool) {
        return "graph-tool."
                + AgentData.hash(
                        Values.copyOf(
                                Map.of(
                                        "task",
                                        Map.of("type", task.type(), "version", task.version()),
                                        "tool",
                                        Map.of("type", tool.type(), "version", tool.version()))));
    }

    @Override
    public String toString() {
        return "AgentGraphPolicy{policyHash=" + evolution.contractHash() + '}';
    }
}
