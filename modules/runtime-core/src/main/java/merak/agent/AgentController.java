package merak.agent;

import merak.api.*;
import merak.graph.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.function.Function;

/** 无运行可变字段的普通图适配器；只生成现有控制请求，不创建另一套运行时。 */
final class AgentController {
    private static final int CONTROL_BYTES = 1_048_576;
    private static final ConfigurationSchema APPROVAL_SCHEMA =
            ConfigurationSchema.of(
                    "{\"type\":\"object\",\"required\":[\"approved\",\"contentHash\"],\"properties\":{\"approved\":{\"type\":\"boolean\"},\"contentHash\":{\"type\":\"string\",\"pattern\":\"^[a-f0-9]{64}$\"}},\"additionalProperties\":false}");
    private static final ConfigurationSchema GRAPH_TOOL_SCHEMA =
            ConfigurationSchema.of(
                    "{\"type\":\"object\",\"properties\":{\"arguments\":{\"type\":\"object\"}},\"additionalProperties\":false}");
    private final AgentDefinition definition;
    private final AgentLimits limits;
    private final List<ToolRegistry.Binding> tools;
    private final Optional<TaskReference> modelRecovery;
    private final Map<TaskReference, TaskReference> toolRecovery;
    private final String contract;
    private final AgentResponseContract responses;
    private final Values graphCapabilities;
    private final Optional<GraphEvolutionPolicy> graphEvolution;
    private final Optional<GraphEvolutionPolicy> baseGraphEvolution;
    private final CancellationCapability modelCancellation;
    private final String sessionKey;
    private final String diagnosticKey;
    private final String sessionName;
    private final boolean durableNamed;
    private final boolean resumeNamed;

    private record Pending(String key, ToolCall call, Optional<Instant> approvalExpiry) {
        Pending(String key, ToolCall call) {
            this(key, call, Optional.empty());
        }

        void checkApproval() {
            if (approvalExpiry.filter(expiry -> !expiry.isAfter(Instant.now())).isPresent())
                throw new ToolAuthorizationException(ToolAuthorizationException.Reason.DENIED);
        }
    }

    /** 只展示已确认修订，较慢的旧回执不能覆盖新诊断。 */
    private record Projection(TaskDiagnostic diagnostic) {
        <T> AgentSessionAccess.Committed<T> publish(AgentSessionAccess.Committed<T> saved) {
            diagnostic.updateIfNewer(
                    saved.revision(), Values.of("usage", AgentDocuments.usage(saved.usage())));
            return saved;
        }
    }

    AgentController(AgentDefinition definition) {
        this(definition, null, false, false);
    }

    AgentController(AgentDefinition definition, String sessionName) {
        this(definition, sessionName, false, false);
    }

    AgentController(
            AgentDefinition definition,
            String sessionName,
            boolean durableNamed,
            boolean resumeNamed) {
        this.sessionName = sessionName;
        this.durableNamed = sessionName != null && durableNamed;
        this.resumeNamed = this.durableNamed && resumeNamed;
        sessionKey =
                sessionName == null
                        ? AgentSessionAccess.KEY
                        : AgentSessionAccess.namedKey(sessionName);
        diagnosticKey = sessionName == null ? "agent" : "agent." + sessionName;
        this.definition = definition;
        modelCancellation =
                Objects.requireNonNull(
                        definition.modelClient().cancellationCapability(),
                        "modelCancellationCapability");
        limits = definition.limits();
        responses = AgentResponseContract.of(definition);
        baseGraphEvolution =
                definition
                        .graphPolicy()
                        .map(policy -> policy.runtimePolicy(definition.grantedScopes(), limits));
        tools =
                definition.allowedTools().stream()
                        .sorted(
                                Comparator.comparing(TaskReference::type)
                                        .thenComparing(TaskReference::version))
                        .map(definition.tools()::resolve)
                        .toList();
        modelRecovery =
                definition.modelClient() instanceof ReconcilingModelClient client
                        ? Optional.of(Objects.requireNonNull(client.recoveryReference()))
                        : Optional.empty();
        var recoveries = new LinkedHashMap<TaskReference, TaskReference>();
        for (var binding : tools)
            if (binding.client() instanceof ReconcilingToolClient client)
                recoveries.put(
                        binding.descriptor().reference(),
                        Objects.requireNonNull(client.recoveryReference()));
        toolRecovery = Collections.unmodifiableMap(recoveries);
        contract =
                AgentData.hash(
                        Values.copyOf(
                                Map.of(
                                        "model",
                                        Map.of(
                                                "type",
                                                definition.model().type(),
                                                "version",
                                                definition.model().version()),
                                        "contract",
                                        modelContract().asMap(),
                                        "tools",
                                        tools.stream()
                                                .map(
                                                        binding ->
                                                                toolContract(binding.descriptor())
                                                                        .asMap())
                                                .toList())));
        graphEvolution = baseGraphEvolution.map(this::installGraphTools);
        graphCapabilities =
                definition
                        .graphPolicy()
                        .map(
                                policy ->
                                        policy.capabilities()
                                                .mergedWith(
                                                        graphEvolution
                                                                .orElseThrow()
                                                                .capabilities()))
                        .orElse(Values.empty());
        if (definition.graphPolicy().isPresent())
            AgentData.bytes(
                    Map.of(
                            "system",
                            definition.systemInstructions(),
                            "configuration",
                            definition.modelConfiguration().asMap(),
                            "graphCapabilities",
                            graphCapabilities.asMap(),
                            "actionSchema",
                            AgentActionCodec.schema(true).json()),
                    limits.maxContextBytes());
    }

    ActorAgentGraph graph() {
        var body = round();
        var loop =
                new LoopDefinition(
                        "agent.rounds",
                        body,
                        new LoopLimits(
                                limits.maxTurns(),
                                Math.multiplyExact(limits.maxTurns(), body.nodes().size()),
                                8,
                                CONTROL_BYTES,
                                0,
                                CONTROL_BYTES,
                                CONTROL_BYTES));
        var total =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                1, Duration.ZERO, Duration.ZERO, 1, 0, limits.deadline(), Set.of()),
                        null);
        return ActorAgentGraph.builder()
                .inputSchema(
                        ConfigurationSchema.of(
                                "{\"type\":\"object\",\"required\":[\"agentInput\"],\"properties\":{\"agentInput\":{\"type\":\"object\"}}}"))
                .dynamicNode(
                        "agent.loop",
                        List.of(),
                        NodeBindings.none(),
                        total,
                        NodeControls.defaults(),
                        Map.of(),
                        Map.of(loop.name(), loop),
                        control(
                                "initialize",
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    var sink = context.events();
                                                    var agentInput =
                                                            AgentInput.fromValues(
                                                                    AgentDocuments.object(
                                                                            context.parameters()
                                                                                    .get("agentInput")
                                                                                    .orElseThrow()));
                                                    var freshInitial =
                                                            AgentWindow.initial(
                                                                            definition, agentInput)
                                                                    .toValues();
                                                    return projection(context)
                                                            .thenCompose(
                                                                    view -> {
                                                                        var ledger =
                                                                                session(
                                                                                        context
                                                                                                .state());
                                                                        if (sessionKey.equals(
                                                                                AgentSessionAccess
                                                                                        .KEY)) {
                                                                            return ledger.update(
                                                                                            state ->
                                                                                                    Values
                                                                                                            .empty())
                                                                                    .thenApply(
                                                                                            view
                                                                                                    ::publish)
                                                                                    .thenApply(
                                                                                            saved ->
                                                                                                    new AgentSessionAccess
                                                                                                            .NamedInitOutcome(
                                                                                                            saved,
                                                                                                            Optional
                                                                                                                    .empty(),
                                                                                                            1));
                                                                        }
                                                                        if (durableNamed) {
                                                                            var nodeId =
                                                                                    context.attemptIdentity()
                                                                                            .node();
                                                                            String ownerPath =
                                                                                    nodeId.path()
                                                                                            + nodeId.nodeId();
                                                                            return ledger.initializeNamedDurable(
                                                                                            ownerPath,
                                                                                            resumeNamed)
                                                                                    .thenApply(
                                                                                            outcome ->
                                                                                                    new AgentSessionAccess
                                                                                                            .NamedInitOutcome(
                                                                                                            view.publish(
                                                                                                                    outcome
                                                                                                                            .committed()),
                                                                                                            outcome
                                                                                                                    .restoredWindow(),
                                                                                                            outcome
                                                                                                                    .epoch()));
                                                                        }
                                                                        return ledger.initializeNamed()
                                                                                .thenApply(
                                                                                        view
                                                                                                ::publish)
                                                                                .thenApply(
                                                                                        saved ->
                                                                                                new AgentSessionAccess
                                                                                                        .NamedInitOutcome(
                                                                                                        saved,
                                                                                                        Optional
                                                                                                                .empty(),
                                                                                                        1));
                                                                    })
                                                            .thenApply(
                                                                    outcome -> {
                                                                        budgetEvent(
                                                                                sink,
                                                                                outcome.committed()
                                                                                        .usage());
                                                                        Values startWindow =
                                                                                outcome.restoredWindow()
                                                                                        .map(
                                                                                                prior ->
                                                                                                        AgentWindow
                                                                                                                .fromValues(
                                                                                                                        definition,
                                                                                                                        prior)
                                                                                                                .resumeWith(
                                                                                                                        agentInput)
                                                                                                                .toValues())
                                                                                        .orElse(
                                                                                                freshInitial);
                                                                        return TaskOutcome.looping(
                                                                                Values.empty(),
                                                                                Values.empty(),
                                                                                new LoopRequest(
                                                                                        loop.name(),
                                                                                        startWindow,
                                                                                        java.util
                                                                                                .Optional
                                                                                                .empty()));
                                                                    });
                                                }))
                .node(
                        "agent.result",
                        List.of("agent.loop"),
                        task(
                                "result",
                                context ->
                                        LoopResult.from(context.input("agent.loop"))
                                                .output()
                                                .asMap()
                                                .forEach(context::setResult)))
                .build();
    }

    private ActorAgentGraph round() {
        var modelDescriptor =
                new TaskDescriptor(
                        definition.model(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        modelRecovery.isPresent()
                                ? TaskDescriptor.Recovery.RECONCILE
                                : TaskDescriptor.Recovery.NONE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var modelTasks =
                new TaskRegistry()
                        .registerVersion(
                                modelDescriptor,
                                modelRecovery.isPresent()
                                        ? new ResumeFactory(this::modelTask)
                                        : configuration -> modelTask());
        var ports =
                new LinkedHashMap<>(
                        Map.of(
                                "finish",
                                "finish",
                                "continue",
                                "continue",
                                "tools",
                                "scatter",
                                "wait",
                                "wait",
                                "fail",
                                "fail"));
        if (definition.graphPolicy().isPresent()) ports.put("plan", "plan");
        var builder =
                ActorAgentGraph.builder()
                        .policyNode(
                                "model",
                                List.of(),
                                sdkPolicy(limits.modelTimeout(), modelRecovery.isPresent()),
                                modelTasks.bind(definition.model(), modelContract()))
                        .controlledNode(
                                "decide",
                                List.of("model"),
                                NodeControls.branch(ports),
                                control("decide", () -> preparedUsage(this::decide)))
                        .node(
                                "finish",
                                List.of("decide"),
                                control(
                                        "finish",
                                        () ->
                                                durableNamed
                                                        ? finishDurableNamedTask()
                                                        : preparedState(
                                                                (context, state) -> {
                                                                    state.close();
                                                                    return Values.empty();
                                                                },
                                                                (context, data) -> {
                                                                    var finish =
                                                                            (AgentAction.Finish)
                                                                                    action(
                                                                                            context.input(
                                                                                                    "decide"));
                                                                    var output =
                                                                            definition
                                                                                    .outputSchema()
                                                                                    .validateAndFreeze(
                                                                                            finish
                                                                                                    .output());
                                                                    var usage =
                                                                            AgentDocuments.usage(
                                                                                    data.get(
                                                                                                    "usage")
                                                                                            .orElseThrow());
                                                                    return TaskOutcome.result(
                                                                            LoopStep.finish(
                                                                                            context
                                                                                                    .parameters(),
                                                                                            new AgentResult(
                                                                                                            output,
                                                                                                            usage,
                                                                                                            AgentWindow
                                                                                                                    .fromValues(
                                                                                                                            definition,
                                                                                                                            context
                                                                                                                                    .parameters())
                                                                                                                    .droppedMessages())
                                                                                                    .toValues())
                                                                                    .toValues());
                                                                })))
                        .node(
                                "continue",
                                List.of("decide"),
                                task(
                                        "continue",
                                        context ->
                                                step(
                                                        context,
                                                        LoopStep.next(
                                                                window(context)
                                                                        .append(
                                                                                new AgentMessage(
                                                                                        AgentMessage
                                                                                                .Source
                                                                                                .ASSISTANT,
                                                                                        ((AgentAction
                                                                                                                .Continue)
                                                                                                        action(
                                                                                                                context
                                                                                                                        .input(
                                                                                                                                "decide")))
                                                                                                .context()))
                                                                        .toValues()))))
                        .node(
                                "fail",
                                List.of("decide"),
                                task(
                                        "fail",
                                        context -> {
                                            throw new AgentExecutionException(
                                                    ((AgentAction.Fail)
                                                                    action(context.input("decide")))
                                                            .code());
                                        }))
                        .node("wait", List.of("decide"), task("wait", this::await))
                        .controlledNode(
                                "after.wait",
                                List.of("wait"),
                                NodeControls.branch(
                                        Map.of(
                                                "tools",
                                                "approved.scatter",
                                                "continue",
                                                "wait.continue")),
                                task("after.wait", this::afterWait))
                        .node(
                                "wait.continue",
                                List.of("after.wait"),
                                task(
                                        "wait.continue",
                                        context -> {
                                            var data = context.input("after.wait");
                                            var next =
                                                    window(context)
                                                            .append(
                                                                    new AgentMessage(
                                                                            AgentMessage.Source
                                                                                    .ASSISTANT,
                                                                            AgentActionCodec
                                                                                    .toValues(
                                                                                            action(
                                                                                                    data))))
                                                            .append(
                                                                    new AgentMessage(
                                                                            AgentMessage.Source
                                                                                    .RUNTIME,
                                                                            AgentDocuments.object(
                                                                                    data.get(
                                                                                                    "eventData")
                                                                                            .orElseThrow())));
                                            step(context, LoopStep.next(next.toValues()));
                                        }));
        var child = toolGraph();
        var declarations = new LinkedHashMap<String, FanOutDefinition>();
        var windows = new TreeSet<Integer>();
        windows.add(
                Math.min(
                        limits.maxCallsPerTurn(),
                        Math.min(limits.maxParallelTools(), limits.maxInFlightRequests())));
        for (var binding : tools)
            windows.add(Math.min(windows.last(), binding.descriptor().maxConcurrency()));
        for (int window : windows) {
            String name = "tools." + window;
            declarations.put(
                    name,
                    new FanOutDefinition(
                            name,
                            child,
                            new FanOutLimits(
                                    limits.maxCallsPerTurn(),
                                    Math.multiplyExact(
                                            limits.maxCallsPerTurn(), child.nodes().size()),
                                    8,
                                    window,
                                    CONTROL_BYTES,
                                    CONTROL_BYTES),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE));
        }
        scatter(builder, "scatter", "decide", false, declarations);
        scatter(builder, "approved.scatter", "after.wait", true, declarations);
        definition.graphPolicy().ifPresent(policy -> plan(builder, policy));
        return builder.build();
    }

    private void plan(ActorAgentGraph.Builder builder, AgentGraphPolicy policy) {
        // One entry scope protects the Agent loop; its only node compiles the actual model-supplied
        // topology.
        var entry =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "execute",
                                List.of(),
                                graphEvolution.orElseThrow(),
                                task(
                                        "plan.execute",
                                        context -> {
                                            var action =
                                                    (AgentAction.EvolveGraph)
                                                            AgentActionCodec.fromValues(
                                                                    AgentDocuments.object(
                                                                            context.parameters()
                                                                                    .get("action")
                                                                                    .orElseThrow()));
                                            if (context.isCancelled())
                                                throw new CancellationException(
                                                        "Agent graph attempt cancelled");
                                            var request =
                                                    action.plan()
                                                            .withFailurePolicy(
                                                                    GraphEvolutionRequest
                                                                            .FailurePolicy
                                                                            .RETURN_OUTCOME);
                                            context.requestGraphEvolution(request);
                                        }))
                        .build();
        var scope =
                new FanOutDefinition(
                        "agent.plans",
                        entry,
                        new FanOutLimits(1, 1, 8, 1, CONTROL_BYTES, CONTROL_BYTES),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        builder.expandingNode(
                        "plan",
                        List.of("decide"),
                        NodeBindings.none(),
                        NodeExecutionPolicy.defaults(),
                        NodeControls.defaults(),
                        Map.of(scope.name(), scope),
                        task(
                                "plan",
                                context -> {
                                    var input = context.inputs().values().iterator().next();
                                    var action = (AgentAction.EvolveGraph) action(input);
                                    if (context.isCancelled())
                                        throw new CancellationException(
                                                "Agent graph attempt cancelled");
                                    context.setOutput(
                                            "action", AgentActionCodec.toValues(action).asMap());
                                    var parameters = new LinkedHashMap<String, Object>();
                                    parameters.put(
                                            "action", AgentActionCodec.toValues(action).asMap());
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    scope.name(),
                                                    List.of(
                                                            new FanOutItem(
                                                                    "plan",
                                                                    Values.copyOf(parameters)))));
                                }))
                .node(
                        "after.plan",
                        List.of("plan"),
                        control(
                                "after.plan",
                                () ->
                                        preparedState(
                                                (context, state) -> {
                                                    var action =
                                                            (AgentAction.EvolveGraph)
                                                                    action(context.input("plan"));
                                                    var items =
                                                            FanOutResult.from(context.input("plan"))
                                                                    .items();
                                                    if (items.size() != 1
                                                            || items.get(0).state()
                                                                    != NodeState.SUCCEEDED)
                                                        throw new AgentExecutionException(
                                                                "GRAPH_PLAN_FAILED");
                                                    var item = items.get(0);
                                                    var outcome =
                                                            GraphEvolutionResult.from(
                                                                    merak.internal.ExpansionValues
                                                                            .fromDocument(
                                                                                    item.output()
                                                                                            .get(
                                                                                                    "execute")
                                                                                            .orElseThrow()));
                                                    boolean repair = false;
                                                    Values feedback;
                                                    if (outcome.succeeded())
                                                        feedback =
                                                                planFeedback(
                                                                        action,
                                                                        item,
                                                                        policy.maxFeedbackBytes());
                                                    else {
                                                        var reason =
                                                                outcome.failureReason()
                                                                        .orElseThrow();
                                                        if (outcome.status()
                                                                == GraphEvolutionResult.Status
                                                                        .EXECUTION_FAILED)
                                                            throw new AgentExecutionException(
                                                                    "GRAPH_PLAN_EXECUTION_FAILED");
                                                        if (!Set.of(
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .INVALID_DOCUMENT,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .UNKNOWN_TASK,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .REVISION_CONFLICT,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .TARGET_STARTED,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .INVALID_BOUNDARY,
                                                                        GraphEvolutionException
                                                                                .Reason.CYCLE,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .INPUT_CONTRACT,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .HOLD_CONFLICT,
                                                                        GraphEvolutionException
                                                                                .Reason
                                                                                .HOLD_EXPIRED)
                                                                .contains(reason)) {
                                                            if (reason
                                                                    == GraphEvolutionException
                                                                            .Reason.LIMIT)
                                                                throw new AgentBudgetExceededException(
                                                                        "Graph plan runtime budget exhausted");
                                                            throw new AgentExecutionException(
                                                                    "GRAPH_PLAN_" + reason.name());
                                                        }
                                                        feedback =
                                                                Values.copyOf(
                                                                        Map.of(
                                                                                "kind",
                                                                                "graphPlan",
                                                                                "operationId",
                                                                                action.plan()
                                                                                        .operationId(),
                                                                                "mode",
                                                                                action.plan()
                                                                                        .mode()
                                                                                        .name(),
                                                                                "contentHash",
                                                                                action.plan()
                                                                                        .contentHash(),
                                                                                "status",
                                                                                "REJECTED",
                                                                                "reason",
                                                                                reason.name()));
                                                        repair = true;
                                                    }
                                                    state.recordPlanFeedback(
                                                            AgentCallContext.operationKey(
                                                                    context.attemptIdentity()
                                                                            .node()),
                                                            AgentData.hash(feedback),
                                                            repair,
                                                            policy.maxPlanRepairs());
                                                    return Values.of("feedback", feedback.asMap());
                                                },
                                                (context, data) -> {
                                                    var action =
                                                            (AgentAction.EvolveGraph)
                                                                    action(context.input("plan"));
                                                    var next =
                                                            AgentWindow.fromValues(
                                                                            definition,
                                                                            context.parameters())
                                                                    .append(
                                                                            new AgentMessage(
                                                                                    AgentMessage
                                                                                            .Source
                                                                                            .ASSISTANT,
                                                                                    AgentActionCodec
                                                                                            .toValues(
                                                                                                    action)))
                                                                    .append(
                                                                            new AgentMessage(
                                                                                    AgentMessage
                                                                                            .Source
                                                                                            .RUNTIME,
                                                                                    AgentDocuments
                                                                                            .object(
                                                                                                    data.get(
                                                                                                                    "feedback")
                                                                                                            .orElseThrow())));
                                                    return TaskOutcome.result(
                                                            LoopStep.next(next.toValues())
                                                                    .toValues());
                                                })));
    }

    private void authorizePlan(
            AgentGraphPolicy policy,
            GraphEvolutionRequest plan,
            AttemptIdentity attempt,
            AgentGraphAuthorizationRequest.Stage stage) {
        policy.authorization()
                .ifPresent(
                        authorization -> {
                            if (!definition
                                    .grantedScopes()
                                    .containsAll(authorization.requiredScopes()))
                                throw new AgentExecutionException("GRAPH_PLAN_PERMISSION_DENIED");
                            boolean allowed;
                            try {
                                allowed =
                                        authorization
                                                .authorizer()
                                                .authorize(
                                                        new AgentGraphAuthorizationRequest(
                                                                attempt,
                                                                plan,
                                                                policy.evolution().contractHash(),
                                                                definition.grantedScopes(),
                                                                stage));
                            } catch (Exception invalid) {
                                throw new AgentExecutionException(
                                        "GRAPH_PLAN_AUTHORIZATION_POLICY_FAILED");
                            }
                            if (!allowed)
                                throw new AgentExecutionException(
                                        "GRAPH_PLAN_AUTHORIZATION_DENIED");
                        });
    }

    private static Values planFeedback(
            AgentAction.EvolveGraph action, FanOutResult.Item item, int maximum) {
        var plan = action.plan();
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("kind", "graphPlan");
        metadata.put("operationId", plan.operationId());
        metadata.put("mode", plan.mode().name());
        metadata.put("contentHash", plan.contentHash());
        metadata.put("status", "COMPLETED");
        var full = new LinkedHashMap<>(metadata);
        full.put("outputs", merak.internal.ExpansionValues.document(item.output()));
        full.put("result", merak.internal.ExpansionValues.document(item.result()));
        try {
            var frozen = merak.internal.JsonConfiguration.freeze(Values.copyOf(full));
            AgentData.bytes(frozen.asMap(), maximum);
            return frozen;
        } catch (IllegalArgumentException unavailable) {
            metadata.put("outputOmitted", true);
            var summary = merak.internal.JsonConfiguration.freeze(Values.copyOf(metadata));
            AgentData.bytes(summary.asMap(), maximum);
            return summary;
        }
    }

    private Values modelContract() {
        var bounds = new LinkedHashMap<String, Object>();
        bounds.put("maxTurns", limits.maxTurns());
        bounds.put("maxToolCalls", limits.maxToolCalls());
        bounds.put("maxCallsPerTurn", limits.maxCallsPerTurn());
        bounds.put("maxParallelTools", limits.maxParallelTools());
        bounds.put("maxInFlightRequests", limits.maxInFlightRequests());
        bounds.put("maxTokens", limits.maxTokens());
        bounds.put("maxEstimatedCostMicros", limits.maxEstimatedCostMicros());
        bounds.put("modelTokenReservation", limits.modelTokenReservation());
        bounds.put("modelCostReservationMicros", limits.modelCostReservationMicros());
        bounds.put("maxContextMessages", limits.maxContextMessages());
        bounds.put("maxContextBytes", limits.maxContextBytes());
        bounds.put("maxToolOutputBytes", limits.maxToolOutputBytes());
        bounds.put("maxEventBytes", limits.maxEventBytes());
        bounds.put("deadlineNanos", limits.deadline().toNanos());
        bounds.put("modelTimeoutNanos", limits.modelTimeout().toNanos());
        bounds.put("maxApprovalWaitNanos", limits.maxApprovalWait().toNanos());
        var data =
                new TreeMap<String, Object>(
                        Map.of(
                                "configuration",
                                definition.modelConfiguration().asMap(),
                                "outputSchema",
                                definition.outputSchema().json(),
                                "category",
                                "model",
                                "limits",
                                bounds,
                                "reconciliation",
                                recoveryData(modelRecovery),
                                "systemHash",
                                AgentData.hash(
                                        Values.of("instructions", definition.systemInstructions())),
                                "grantedScopes",
                                definition.grantedScopes().stream().sorted().toList(),
                                "authorizationPolicy",
                                new TreeMap<>(
                                        Map.of(
                                                "type",
                                                definition.authorizationPolicy().reference().type(),
                                                "version",
                                                definition
                                                        .authorizationPolicy()
                                                        .reference()
                                                        .version()))));
        data.put("cancellationCapability", modelCancellation.name());
        if (!sessionKey.equals(AgentSessionAccess.KEY)) data.put("sessionKey", sessionKey);
        definition
                .graphPolicy()
                .ifPresent(
                        policy -> {
                            var graph =
                                    new TreeMap<String, Object>(
                                            Map.of(
                                                    "policyHash",
                                                    baseGraphEvolution.orElseThrow().contractHash(),
                                                    "maxFeedbackBytes",
                                                    policy.maxFeedbackBytes(),
                                                    "maxPlanRepairs",
                                                    policy.maxPlanRepairs()));
                            if (!policy.toolAdapters().isEmpty())
                                graph.put(
                                        "toolAdapters",
                                        policy.adapterContracts().stream()
                                                .map(TreeMap::new)
                                                .toList());
                            policy.authorization()
                                    .ifPresent(
                                            authorization ->
                                                    graph.put(
                                                            "authorization",
                                                            new TreeMap<>(
                                                                    authorization
                                                                            .contract()
                                                                            .asMap())));
                            data.put("graphPlans", graph);
                        });
        return Values.copyOf(data);
    }

    private TaskBinding task(String role, Consumer<MerakTaskContext> body) {
        return control(role, () -> body::accept);
    }

    private record ResumeFactory(Supplier<? extends Task> factory) implements ResumableTaskFactory {
        @Override
        public Task apply(Values configuration) {
            return factory.get();
        }
    }

    private class ControlFactory implements CheckpointTaskFactory, ResumableTaskFactory {
        private final String role;
        private final Supplier<? extends Task> factory;

        ControlFactory(String role, Supplier<? extends Task> factory) {
            this.role = role;
            this.factory = factory;
        }

        @Override
        public Task apply(Values configuration) {
            return factory.get();
        }

        @Override
        public void validateCheckpoint(Values configuration, TaskCheckpointView checkpoint) {
            if (role.equals("initialize")) {
                if (durableNamed) {
                    AgentCheckpointValidation.validateNamed(
                            definition,
                            contract,
                            sessionKey,
                            AgentSessionAccess.metaKey(sessionName),
                            checkpoint);
                } else {
                    AgentCheckpointValidation.validate(definition, contract, checkpoint);
                }
            }
        }
    }

    private final class InitializationFactory extends ControlFactory
            implements FinalizingTaskFactory {
        InitializationFactory(Supplier<? extends Task> factory) {
            super("initialize", factory);
        }

        @Override
        public Map<String, Values> finalizeCheckpoint(
                Values configuration, TaskCheckpointView checkpoint, RunState state) {
            var saved = checkpoint.taskStates().get(sessionKey);
            if (saved == null) return Map.of();
            var session =
                    AgentSessionState.restore(
                            contract,
                            limits,
                            tools.stream().map(ToolRegistry.Binding::descriptor).toList(),
                            saved.data());
            session.close();
            Map<String, Values> updates = new LinkedHashMap<>();
            updates.put(sessionKey, session.checkpoint());
            if (durableNamed && sessionName != null) {
                String mKey = AgentSessionAccess.metaKey(sessionName);
                var metaSnap = checkpoint.taskStates().get(mKey);
                if (metaSnap != null) {
                    Values cur = metaSnap.data();
                    if ("ACTIVE".equals(cur.get("status").orElse(null))) {
                        String termStatus = state == RunState.SUCCEEDED ? "FINISHED" : "CLOSED";
                        Map<String, Object> nextMeta = new LinkedHashMap<>(cur.asMap());
                        nextMeta.put("status", termStatus);
                        updates.put(mKey, Values.copyOf(nextMeta));
                    }
                }
            }
            return Map.copyOf(updates);
        }
    }

    private NodeExecutionPolicy sdkPolicy(Duration timeout, boolean recoverable) {
        return new NodeExecutionPolicy(
                timeout,
                Duration.ZERO,
                recoverable
                        ? new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ZERO,
                                Set.of(RetryPolicy.FailureKind.TRANSIENT))
                        : RetryPolicy.none(),
                null);
    }

    private static Map<String, String> recoveryData(Optional<TaskReference> reference) {
        return reference
                .map(
                        value ->
                                (Map<String, String>)
                                        new TreeMap<>(
                                                Map.of(
                                                        "type",
                                                        value.type(),
                                                        "version",
                                                        value.version())))
                .orElse(Map.of("mode", "NONE"));
    }

    private TaskBinding control(String role, Supplier<? extends Task> factory) {
        boolean named = !sessionKey.equals(AgentSessionAccess.KEY);
        var descriptor =
                new TaskDescriptor(
                        new TaskReference(
                                "merak.agent." + role,
                                role.equals("initialize")
                                        ? named
                                                ? "7"
                                                : graphToolsEnabled()
                                                        ? "6"
                                                        : definition.graphPolicy().isPresent()
                                                                ? "5"
                                                                : "4"
                                        : "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        named && role.equals("initialize")
                                ? (durableNamed
                                        ? TaskDescriptor.Recovery.REPLAY_SAFE
                                        : TaskDescriptor.Recovery.NONE)
                                : TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                role.equals("initialize")
                                        ? new InitializationFactory(factory)
                                        : new ControlFactory(role, factory));
        return registry.bind(
                descriptor.reference(),
                role.equals("initialize")
                        ? Values.copyOf(
                                new TreeMap<>(
                                        Map.of(
                                                "sessionContract",
                                                contract,
                                                "checkpointContract",
                                                graphToolsEnabled()
                                                        ? "merak.agent.session.5"
                                                        : definition.graphPolicy().isPresent()
                                                                ? "merak.agent.session.4"
                                                                : "merak.agent.session.3")))
                        : Values.of("sessionContract", contract));
    }

    private boolean graphToolsEnabled() {
        return definition
                .graphPolicy()
                .filter(policy -> !policy.toolAdapters().isEmpty())
                .isPresent();
    }

    private AgentSessionAccess session(TaskStateAccess access) {
        return new AgentSessionAccess(
                access,
                contract,
                limits,
                tools.stream().map(ToolRegistry.Binding::descriptor).toList(),
                sessionKey);
    }

    private AsyncTask finishDurableNamedTask() {
        return context -> {
            var finish = (AgentAction.Finish) action(context.input("decide"));
            var output = definition.outputSchema().validateAndFreeze(finish.output());
            var window = AgentWindow.fromValues(definition, context.parameters());
            var sink = context.events();
            var ledger = session(context.state());
            return projection(context)
                    .thenCompose(
                            view ->
                                    ledger.update(
                                                    state -> {
                                                        state.close();
                                                        return Values.empty();
                                                    })
                                            .thenApply(view::publish))
                    .thenCompose(
                            saved -> {
                                budgetEvent(sink, saved.usage());
                                Values windowToSave =
                                        window.append(
                                                        new AgentMessage(
                                                                AgentMessage.Source.ASSISTANT,
                                                                output))
                                                .toValues();
                                return ledger.markNamedFinished(windowToSave, saved.usage())
                                        .thenApply(
                                                ignored ->
                                                        TaskOutcome.result(
                                                                LoopStep.finish(
                                                                                context.parameters(),
                                                                                new AgentResult(
                                                                                                output,
                                                                                                saved.usage(),
                                                                                                window.droppedMessages())
                                                                                        .toValues())
                                                                        .toValues()));
                            });
        };
    }

    private CompletionStage<Projection> projection(AsyncTaskContext context) {
        var channel = context.state().settlement();
        var ledger = session(channel);
        var initial =
                new TaskDiagnostic(
                        "agent",
                        Values.of(
                                "usage",
                                AgentDocuments.usage(
                                        new AgentUsage(
                                                0,
                                                0,
                                                0,
                                                0,
                                                java.math.BigInteger.ZERO,
                                                java.math.BigInteger.ZERO,
                                                java.math.BigInteger.ZERO,
                                                java.math.BigInteger.ZERO,
                                                false))));
        return context.events()
                .acquireDiagnostic(
                        diagnosticKey,
                        initial,
                        () ->
                                closeSession(ledger, new Projection(initial))
                                        .whenComplete((ignored, failure) -> channel.close()))
                .thenApply(
                        diagnostic -> {
                            if (diagnostic != initial) channel.close();
                            return new Projection(diagnostic);
                        });
    }

    private static CompletionStage<AgentSessionAccess.Committed<Values>> closeSession(
            AgentSessionAccess access, Projection projection) {
        return access.update(
                        state -> {
                            state.close();
                            return Values.empty();
                        })
                .thenApply(projection::publish);
    }

    private PreparedAsyncTask preparedUsage(
            BiFunction<AsyncTaskContext, Values, TaskOutcome> body) {
        return preparedState(null, body);
    }

    private PreparedAsyncTask preparedState(
            BiFunction<AsyncTaskContext, AgentSessionState, Values> transition,
            BiFunction<AsyncTaskContext, Values, TaskOutcome> body) {
        return new PreparedAsyncTask() {
            @Override
            public CompletionStage<Values> prepareAsync(AsyncTaskContext context) {
                var ledger = session(context.state());
                return projection(context)
                        .thenCompose(
                                view ->
                                        (transition == null
                                                        ? ledger.view(state -> Values.empty())
                                                        : ledger.update(
                                                                state ->
                                                                        transition.apply(
                                                                                context, state)))
                                                .thenApply(view::publish))
                        .thenApply(
                                saved ->
                                        saved.value()
                                                .mergedWith(
                                                        Values.of(
                                                                "usage",
                                                                AgentDocuments.usage(
                                                                        saved.usage()))));
            }

            @Override
            public CompletionStage<TaskOutcome> executePrepared(
                    AsyncTaskContext context, Values data) {
                budgetEvent(
                        context.events(), AgentDocuments.usage(data.get("usage").orElseThrow()));
                return CompletableFuture.completedStage(body.apply(context, data));
            }
        };
    }

    private AgentWindow window(MerakTaskContext context) {
        return AgentWindow.fromValues(definition, context.parameters());
    }

    private static void emit(TaskEventSink sink, AgentEvent.Type type, Values metadata) {
        sink.emit(new AgentEvent(type, metadata).toTaskEvent());
    }

    private static void budgetEvent(TaskEventSink sink, AgentUsage usage) {
        emit(sink, AgentEvent.Type.BUDGET_CHANGED, Values.of("usage", AgentDocuments.usage(usage)));
    }

    private static Values target(TaskReference reference, String kind) {
        return Values.of(kind, Map.of("type", reference.type(), "version", reference.version()));
    }

    private static void completionEvent(
            TaskEventSink sink, AgentEvent.Type type, Values target, Throwable failure) {
        var data = new LinkedHashMap<>(target.asMap());
        data.put(
                "status",
                failure == null
                        ? "SUCCEEDED"
                        : failure instanceof CancellationException
                                        || failure instanceof UncertainAsyncOperationException
                                ? "UNKNOWN"
                                : "FAILED");
        if (failure != null) {
            String name = failure.getClass().getName();
            data.put("failureType", name.substring(0, Math.min(256, name.length())));
        }
        emit(sink, type, Values.copyOf(data));
    }

    private static AgentAction action(Values values) {
        return AgentActionCodec.fromValues(
                AgentDocuments.object(values.get("action").orElseThrow()));
    }

    private static void step(MerakTaskContext context, LoopStep step) {
        step.toValues().asMap().forEach(context::setResult);
    }

    private List<ToolDescriptor> validateCalls(
            List<ToolCall> calls,
            boolean approved,
            AttemptIdentity attempt,
            ToolAuthorizationRequest.Stage stage) {
        if (calls.size() > limits.maxCallsPerTurn())
            throw new AgentBudgetExceededException("Agent tool call budget exhausted");
        var descriptors = new ArrayList<ToolDescriptor>();
        for (var call : calls) {
            if (!definition.allowedTools().contains(call.tool()))
                throw new AgentExecutionException("TOOL_NOT_ALLOWED");
            var descriptor = definition.tools().resolve(call.tool()).descriptor();
            if (!definition.grantedScopes().containsAll(descriptor.requiredScopes()))
                throw new AgentExecutionException("TOOL_PERMISSION_DENIED");
            descriptor.inputSchema().validateAndFreeze(call.arguments());
            if (!approved && descriptor.requiresApproval())
                throw new AgentExecutionException("TOOL_APPROVAL_REQUIRED");
            boolean authorized;
            try {
                authorized =
                        definition
                                .authorizationPolicy()
                                .authorizer()
                                .authorize(
                                        new ToolAuthorizationRequest(
                                                attempt,
                                                call,
                                                descriptor,
                                                definition.grantedScopes(),
                                                stage));
            } catch (Exception failedPolicy) {
                throw new ToolAuthorizationException(
                        ToolAuthorizationException.Reason.POLICY_FAILED);
            }
            if (!authorized)
                throw new ToolAuthorizationException(ToolAuthorizationException.Reason.DENIED);
            descriptors.add(descriptor);
        }
        return List.copyOf(descriptors);
    }

    private TaskOutcome decide(AsyncTaskContext context, Values data) {
        var usage = AgentDocuments.usage(data.get("usage").orElseThrow());
        var action = action(context.input("model"));
        if (!(action instanceof AgentAction.Finish)
                && !(action instanceof AgentAction.Fail)
                && usage.modelCalls() >= limits.maxTurns())
            throw new AgentBudgetExceededException("No Agent model turn remains");
        String port;
        if (action instanceof AgentAction.Finish finish) {
            definition.outputSchema().validateAndFreeze(finish.output());
            port = "finish";
        } else if (action instanceof AgentAction.Continue) port = "continue";
        else if (action instanceof AgentAction.Fail) port = "fail";
        else if (action instanceof AgentAction.CallTools requested) {
            remainingCalls(requested.calls(), usage);
            var descriptors =
                    validateCalls(
                            requested.calls(),
                            true,
                            context.attemptIdentity(),
                            ToolAuthorizationRequest.Stage.DECISION);
            if (descriptors.stream().anyMatch(ToolDescriptor::requiresApproval)) {
                action =
                        new AgentAction.AwaitEvent(
                                "approval", requested.calls(), limits.maxApprovalWait());
                port = "wait";
            } else port = "tools";
        } else if (action instanceof AgentAction.EvolveGraph graph) {
            var policy = definition.graphPolicy().orElseThrow();
            authorizePlan(
                    policy,
                    graph.plan(),
                    context.attemptIdentity(),
                    AgentGraphAuthorizationRequest.Stage.DECISION);
            if (context.isCancelled())
                throw new CancellationException("Agent graph attempt cancelled");
            port = "plan";
        } else {
            var wait = (AgentAction.AwaitEvent) action;
            validateCalls(
                    wait.calls(),
                    true,
                    context.attemptIdentity(),
                    ToolAuthorizationRequest.Stage.DECISION);
            remainingCalls(wait.calls(), usage);
            if (wait.timeout().compareTo(limits.maxApprovalWait()) > 0)
                throw new AgentBudgetExceededException("Agent event wait budget exceeded");
            port = "wait";
        }
        return TaskOutcome.routed(
                Values.of("action", AgentActionCodec.toValues(action).asMap()),
                Values.empty(),
                Set.of(port));
    }

    private void remainingCalls(List<ToolCall> calls, AgentUsage usage) {
        if ((long) usage.toolCalls() + calls.size() > limits.maxToolCalls())
            throw new AgentBudgetExceededException("Agent total tool call budget exhausted");
    }

    private void await(MerakTaskContext context) {
        var action = (AgentAction.AwaitEvent) action(context.input("decide"));
        context.setOutput("action", AgentActionCodec.toValues(action).asMap());
        Values metadata;
        ConfigurationSchema schema;
        if (action.calls().isEmpty()) {
            metadata = Values.of("kind", "event");
            schema = ConfigurationSchema.anyObject();
        } else {
            var scopes = new TreeSet<String>();
            validateCalls(
                            action.calls(),
                            true,
                            context.attemptIdentity().orElseThrow(),
                            ToolAuthorizationRequest.Stage.BEFORE_WAIT)
                    .forEach(descriptor -> scopes.addAll(descriptor.requiredScopes()));
            var approval =
                    new AgentApproval(
                            "approval." + context.attemptIdentity().orElseThrow().id(),
                            action.calls(),
                            scopes,
                            Instant.now().plus(action.timeout()));
            context.setOutput("approvalId", approval.id());
            context.setOutput("approvalExpiresAt", approval.expiresAt().toString());
            metadata =
                    Values.copyOf(
                            Map.of(
                                    "kind",
                                    "approval",
                                    "contentHash",
                                    approval.contentHash(),
                                    "expiresAt",
                                    approval.expiresAt().toString(),
                                    "scopes",
                                    List.copyOf(scopes),
                                    "action",
                                    AgentActionCodec.toValues(action).asMap()));
            schema = APPROVAL_SCHEMA;
        }
        var request =
                new WaitRequest(
                        action.key(), metadata, schema, action.timeout(), limits.maxEventBytes());
        emit(
                context.events(),
                AgentEvent.Type.WAIT_REQUESTED,
                Values.of("mode", action.calls().isEmpty() ? "EVENT" : "APPROVAL"));
        context.requestEventWait(request);
    }

    private void afterWait(MerakTaskContext context) {
        var data = context.input("wait");
        var action = (AgentAction.AwaitEvent) action(data);
        var event = WaitResult.from(data);
        emit(
                context.events(),
                AgentEvent.Type.WAIT_RESUMED,
                Values.of("mode", action.calls().isEmpty() ? "EVENT" : "APPROVAL"));
        if (action.calls().isEmpty()) {
            context.setOutput("eventData", event.payload().asMap());
            context.selectBranches(Set.of("continue"));
        } else {
            var scopes = new TreeSet<String>();
            validateCalls(
                            action.calls(),
                            true,
                            context.attemptIdentity().orElseThrow(),
                            ToolAuthorizationRequest.Stage.AFTER_APPROVAL)
                    .forEach(descriptor -> scopes.addAll(descriptor.requiredScopes()));
            var approval =
                    new AgentApproval(
                            data.require("approvalId", String.class),
                            action.calls(),
                            scopes,
                            Instant.parse(data.require("approvalExpiresAt", String.class)));
            if (!event.payload().require("approved", Boolean.class)
                    || !approval.accepts(
                            event.payload().require("contentHash", String.class), Instant.now()))
                throw new AgentExecutionException("APPROVAL_REJECTED");
            context.selectBranches(Set.of("tools"));
        }
        context.setOutput("action", AgentActionCodec.toValues(action).asMap());
    }

    private void scatter(
            ActorAgentGraph.Builder builder,
            String id,
            String source,
            boolean approved,
            Map<String, FanOutDefinition> declarations) {
        builder.expandingNode(
                        id,
                        List.of(source),
                        NodeBindings.none(),
                        NodeExecutionPolicy.defaults(),
                        NodeControls.defaults(),
                        declarations,
                        control(
                                id,
                                () ->
                                        new PreparedAsyncTask() {
                                            @Override
                                            public CompletionStage<Values> prepareAsync(
                                                    AsyncTaskContext context) {
                                                var action = action(context.input(source));
                                                var calls = calls(action);
                                                validateCalls(
                                                        calls,
                                                        approved,
                                                        context.attemptIdentity(),
                                                        ToolAuthorizationRequest.Stage
                                                                .BEFORE_BATCH);
                                                var batchKey =
                                                        AgentCallContext.operationKey(
                                                                context.attemptIdentity().node());
                                                return projection(context)
                                                        .thenCompose(
                                                                view ->
                                                                        session(context.state())
                                                                                .update(
                                                                                        state -> {
                                                                                            if (graphToolsEnabled())
                                                                                                state
                                                                                                        .reserveToolsInTurn(
                                                                                                                batchKey,
                                                                                                                calls);
                                                                                            else
                                                                                                state
                                                                                                        .reserveTools(
                                                                                                                batchKey,
                                                                                                                calls);
                                                                                            return Values
                                                                                                    .of(
                                                                                                            "batch",
                                                                                                            batchKey);
                                                                                        })
                                                                                .thenApply(
                                                                                        view
                                                                                                ::publish))
                                                        .thenApply(
                                                                saved ->
                                                                        saved.value()
                                                                                .mergedWith(
                                                                                        Values.of(
                                                                                                "usage",
                                                                                                AgentDocuments
                                                                                                        .usage(
                                                                                                                saved
                                                                                                                        .usage()))));
                                            }

                                            @Override
                                            public CompletionStage<TaskOutcome> executePrepared(
                                                    AsyncTaskContext context, Values prepared) {
                                                var action = action(context.input(source));
                                                var calls = calls(action);
                                                var items = new ArrayList<FanOutItem>();
                                                var batchKey =
                                                        prepared.require("batch", String.class);
                                                int concurrency =
                                                        Math.min(
                                                                limits.maxParallelTools(),
                                                                Math.min(
                                                                        limits
                                                                                .maxInFlightRequests(),
                                                                        limits.maxCallsPerTurn()));
                                                for (int i = 0; i < calls.size(); i++) {
                                                    var call = calls.get(i);
                                                    concurrency =
                                                            Math.min(
                                                                    concurrency,
                                                                    definition
                                                                            .tools()
                                                                            .resolve(call.tool())
                                                                            .descriptor()
                                                                            .maxConcurrency());
                                                    items.add(
                                                            new FanOutItem(
                                                                    "call." + i,
                                                                    Values.copyOf(
                                                                            Map.of(
                                                                                    "slot",
                                                                                    i,
                                                                                    "batch",
                                                                                    batchKey,
                                                                                    "call",
                                                                                    AgentActionCodec
                                                                                            .toValues(
                                                                                                    new AgentAction
                                                                                                            .CallTools(
                                                                                                            List
                                                                                                                    .of(
                                                                                                                            call)))
                                                                                            .asMap()))));
                                                }
                                                budgetEvent(
                                                        context.events(),
                                                        AgentDocuments.usage(
                                                                prepared.get("usage")
                                                                        .orElseThrow()));
                                                return CompletableFuture.completedStage(
                                                        TaskOutcome.expanding(
                                                                Values.of(
                                                                        "action",
                                                                        AgentActionCodec.toValues(
                                                                                        action)
                                                                                .asMap()),
                                                                Values.empty(),
                                                                new FanOutRequest(
                                                                        "tools." + concurrency,
                                                                        items)));
                                            }
                                        }))
                .node(
                        id + ".step",
                        List.of(id),
                        task(
                                id + ".step",
                                context -> {
                                    var data = context.input(id);
                                    var next =
                                            window(context)
                                                    .append(
                                                            new AgentMessage(
                                                                    AgentMessage.Source.ASSISTANT,
                                                                    AgentActionCodec.toValues(
                                                                            action(data))));
                                    for (var item : FanOutResult.from(data).items())
                                        next =
                                                next.append(
                                                        new AgentMessage(
                                                                AgentMessage.Source.TOOL,
                                                                AgentDocuments.object(
                                                                        item.result()
                                                                                .get("toolResult")
                                                                                .orElseThrow())));
                                    step(context, LoopStep.next(next.toValues()));
                                }));
    }

    private static List<ToolCall> calls(AgentAction action) {
        return action instanceof AgentAction.CallTools call
                ? call.calls()
                : ((AgentAction.AwaitEvent) action).calls();
    }

    private Pending pending(Values parameters) {
        int slot = parameters.require("slot", Integer.class);
        if (slot < 0 || slot >= limits.maxCallsPerTurn())
            throw new AgentExecutionException("STALE_TOOL_BATCH");
        var supplied =
                (AgentAction.CallTools)
                        AgentActionCodec.fromValues(
                                AgentDocuments.object(parameters.get("call").orElseThrow()));
        if (supplied.calls().size() != 1)
            throw new AgentExecutionException("TOOL_ARGUMENTS_CHANGED");
        return new Pending(
                AgentSessionState.toolKey(parameters.require("batch", String.class), slot),
                supplied.calls().get(0));
    }

    private Values toolContract(ToolDescriptor descriptor) {
        var data =
                new TreeMap<String, Object>(
                        Map.ofEntries(
                                Map.entry("type", descriptor.reference().type()),
                                Map.entry("version", descriptor.reference().version()),
                                Map.entry("inputSchema", descriptor.inputSchema().json()),
                                Map.entry("outputSchema", descriptor.outputSchema().json()),
                                Map.entry("category", descriptor.category()),
                                Map.entry("concurrency", descriptor.maxConcurrency()),
                                Map.entry(
                                        "estimatedCostMicros",
                                        descriptor.estimatedCostReservationMicros()),
                                Map.entry("scopes", List.copyOf(descriptor.requiredScopes())),
                                Map.entry("requiresApproval", descriptor.requiresApproval()),
                                Map.entry(
                                        "cancellationCapability",
                                        descriptor.cancellationCapability().name()),
                                Map.entry("timeoutNanos", descriptor.timeout().toNanos()),
                                Map.entry("effect", descriptor.effect().name()),
                                Map.entry("recovery", descriptor.recovery().name())));
        data.put(
                "reconciliation",
                recoveryData(Optional.ofNullable(toolRecovery.get(descriptor.reference()))));
        return Values.copyOf(data);
    }

    private GraphEvolutionPolicy installGraphTools(GraphEvolutionPolicy base) {
        var adapters = definition.graphPolicy().orElseThrow().toolAdapters();
        if (adapters.isEmpty()) return base;
        var registry = new TaskRegistry();
        adapters.forEach(
                (reference, tool) -> {
                    var binding = definition.tools().resolve(tool);
                    var descriptor = binding.descriptor();
                    String role = AgentGraphPolicy.toolDefinition(reference, tool);
                    var child = graphToolBody(binding, role);
                    var composition =
                            new FanOutDefinition(
                                    role,
                                    child,
                                    new FanOutLimits(
                                            1,
                                            child.nodes().size(),
                                            64,
                                            1,
                                            CONTROL_BYTES,
                                            CONTROL_BYTES),
                                    FanOutDefinition.FailurePolicy.FAIL_FAST,
                                    FanOutDefinition.ResultMode.SINGLE_CHILD);
                    registry.registerComposedVersion(
                            new TaskDescriptor(
                                    reference,
                                    GRAPH_TOOL_SCHEMA,
                                    descriptor.effect(),
                                    descriptor.recovery(),
                                    merak.graph.TaskDescriptor.StopContract.NONE),
                            composition,
                            configuration ->
                                    context -> {
                                        GRAPH_TOOL_SCHEMA.validateAndFreeze(context.boundInputs());
                                        var arguments =
                                                configuration
                                                        .get("arguments")
                                                        .map(AgentDocuments::object)
                                                        .orElse(Values.empty())
                                                        .mergedWith(
                                                                context.boundInputs()
                                                                        .get("arguments")
                                                                        .map(AgentDocuments::object)
                                                                        .orElse(Values.empty()));
                                        var call =
                                                new ToolCall(
                                                        AgentCallContext.operationKey(
                                                                context.attemptIdentity()
                                                                        .orElseThrow()
                                                                        .node()),
                                                        tool,
                                                        arguments);
                                        context.requestFanOut(
                                                new FanOutRequest(
                                                        composition.name(),
                                                        List.of(
                                                                new FanOutItem(
                                                                        "call",
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "batch",
                                                                                        call.id(),
                                                                                        "action",
                                                                                        AgentActionCodec
                                                                                                .toValues(
                                                                                                        new AgentAction
                                                                                                                .CallTools(
                                                                                                                List
                                                                                                                        .of(
                                                                                                                                call)))
                                                                                                .asMap()))))));
                                    });
                });
        return base.withTaskCapabilities(registry);
    }

    private ActorAgentGraph graphToolBody(ToolRegistry.Binding binding, String role) {
        var descriptor = binding.descriptor();
        var builder =
                ActorAgentGraph.builder()
                        .node(
                                "tool.authorize",
                                List.of(),
                                task(
                                        role + ".authorize",
                                        context -> {
                                            var call =
                                                    graphToolCall(context.parameters(), descriptor);
                                            validateCalls(
                                                    List.of(call),
                                                    true,
                                                    context.attemptIdentity().orElseThrow(),
                                                    ToolAuthorizationRequest.Stage.DECISION);
                                            context.setOutput(
                                                    "action",
                                                    AgentActionCodec.toValues(
                                                                    new AgentAction.CallTools(
                                                                            List.of(call)))
                                                            .asMap());
                                            if (descriptor.requiresApproval()) {
                                                validateCalls(
                                                        List.of(call),
                                                        true,
                                                        context.attemptIdentity().orElseThrow(),
                                                        ToolAuthorizationRequest.Stage.BEFORE_WAIT);
                                                var approval =
                                                        new AgentApproval(
                                                                "graph.approval."
                                                                        + context.attemptIdentity()
                                                                                .orElseThrow()
                                                                                .id()
                                                                        + "."
                                                                        + contract,
                                                                List.of(call),
                                                                descriptor.requiredScopes(),
                                                                Instant.now()
                                                                        .plus(
                                                                                limits
                                                                                        .maxApprovalWait()));
                                                context.setOutput("approvalId", approval.id());
                                                context.setOutput(
                                                        "approvalExpiresAt",
                                                        approval.expiresAt().toString());
                                                var metadata =
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "kind",
                                                                        "approval",
                                                                        "contentHash",
                                                                        approval.contentHash(),
                                                                        "expiresAt",
                                                                        approval.expiresAt()
                                                                                .toString(),
                                                                        "scopes",
                                                                        List.copyOf(
                                                                                approval
                                                                                        .requiredScopes()),
                                                                        "action",
                                                                        AgentActionCodec.toValues(
                                                                                        new AgentAction
                                                                                                .CallTools(
                                                                                                List
                                                                                                        .of(
                                                                                                                call)))
                                                                                .asMap()));
                                                emit(
                                                        context.events(),
                                                        AgentEvent.Type.WAIT_REQUESTED,
                                                        Values.of("mode", "APPROVAL"));
                                                context.requestEventWait(
                                                        new WaitRequest(
                                                                "graph.tool.approval",
                                                                metadata,
                                                                APPROVAL_SCHEMA,
                                                                limits.maxApprovalWait(),
                                                                limits.maxEventBytes()));
                                            }
                                        }))
                        .node(
                                "tool.reserve",
                                List.of("tool.authorize"),
                                control(
                                        role + ".reserve",
                                        () ->
                                                new PreparedAsyncTask() {
                                                    @Override
                                                    public CompletionStage<Values> prepareAsync(
                                                            AsyncTaskContext context) {
                                                        var source =
                                                                context.input("tool.authorize");
                                                        var call =
                                                                graphToolCall(source, descriptor);
                                                        if (descriptor.requiresApproval()) {
                                                            var event = WaitResult.from(source);
                                                            if (!event.payload()
                                                                            .require(
                                                                                    "approved",
                                                                                    Boolean.class)
                                                                    || !graphApproval(
                                                                                    source,
                                                                                    call,
                                                                                    descriptor)
                                                                            .accepts(
                                                                                    event.payload()
                                                                                            .require(
                                                                                                    "contentHash",
                                                                                                    String
                                                                                                            .class),
                                                                                    Instant.now()))
                                                                throw new AgentExecutionException(
                                                                        "APPROVAL_REJECTED");
                                                            validateCalls(
                                                                    List.of(call),
                                                                    true,
                                                                    context.attemptIdentity(),
                                                                    ToolAuthorizationRequest.Stage
                                                                            .AFTER_APPROVAL);
                                                            emit(
                                                                    context.events(),
                                                                    AgentEvent.Type.WAIT_RESUMED,
                                                                    Values.of("mode", "APPROVAL"));
                                                        }
                                                        validateCalls(
                                                                List.of(call),
                                                                !descriptor.requiresApproval()
                                                                        || WaitResult.from(source)
                                                                                .payload()
                                                                                .require(
                                                                                        "approved",
                                                                                        Boolean
                                                                                                .class),
                                                                context.attemptIdentity(),
                                                                ToolAuthorizationRequest.Stage
                                                                        .BEFORE_BATCH);
                                                        checkGraphApproval(
                                                                source, call, descriptor);
                                                        var batch =
                                                                context.parameters()
                                                                        .require(
                                                                                "batch",
                                                                                String.class);
                                                        return projection(context)
                                                                .thenCompose(
                                                                        view ->
                                                                                session(
                                                                                                context
                                                                                                        .state())
                                                                                        .update(
                                                                                                state -> {
                                                                                                    state
                                                                                                            .reserveToolsInTurn(
                                                                                                                    batch,
                                                                                                                    List
                                                                                                                            .of(
                                                                                                                                    call));
                                                                                                    var
                                                                                                            data =
                                                                                                                    new LinkedHashMap<
                                                                                                                            String,
                                                                                                                            Object>();
                                                                                                    data
                                                                                                            .put(
                                                                                                                    "slot",
                                                                                                                    0);
                                                                                                    data
                                                                                                            .put(
                                                                                                                    "batch",
                                                                                                                    batch);
                                                                                                    data
                                                                                                            .put(
                                                                                                                    "call",
                                                                                                                    AgentActionCodec
                                                                                                                            .toValues(
                                                                                                                                    new AgentAction
                                                                                                                                            .CallTools(
                                                                                                                                            List
                                                                                                                                                    .of(
                                                                                                                                                            call)))
                                                                                                                            .asMap());
                                                                                                    if (descriptor
                                                                                                            .requiresApproval()) {
                                                                                                        data
                                                                                                                .put(
                                                                                                                        "approvalId",
                                                                                                                        source
                                                                                                                                .require(
                                                                                                                                        "approvalId",
                                                                                                                                        String
                                                                                                                                                .class));
                                                                                                        data
                                                                                                                .put(
                                                                                                                        "approvalExpiresAt",
                                                                                                                        source
                                                                                                                                .require(
                                                                                                                                        "approvalExpiresAt",
                                                                                                                                        String
                                                                                                                                                .class));
                                                                                                    }
                                                                                                    return Values
                                                                                                            .copyOf(
                                                                                                                    data);
                                                                                                })
                                                                                        .thenApply(
                                                                                                view
                                                                                                        ::publish))
                                                                .thenApply(
                                                                        saved ->
                                                                                saved.value()
                                                                                        .mergedWith(
                                                                                                Values
                                                                                                        .of(
                                                                                                                "usage",
                                                                                                                AgentDocuments
                                                                                                                        .usage(
                                                                                                                                saved
                                                                                                                                        .usage()))));
                                                    }

                                                    @Override
                                                    public CompletionStage<TaskOutcome>
                                                            executePrepared(
                                                                    AsyncTaskContext context,
                                                                    Values prepared) {
                                                        var pending =
                                                                graphToolPending(
                                                                        prepared, descriptor);
                                                        pending.checkApproval();
                                                        budgetEvent(
                                                                context.events(),
                                                                AgentDocuments.usage(
                                                                        prepared.get("usage")
                                                                                .orElseThrow()));
                                                        return CompletableFuture.completedStage(
                                                                new TaskOutcome(
                                                                        prepared,
                                                                        Values.empty(),
                                                                        java.util.Optional.empty(),
                                                                        java.util.Optional.empty(),
                                                                        java.util.Optional.empty(),
                                                                        java.util.Optional.empty(),
                                                                        java.util.Optional
                                                                                .empty()));
                                                    }
                                                }));
        boolean recovering =
                descriptor.recovery() == TaskDescriptor.Recovery.RECONCILE
                        && binding.client() instanceof ReconcilingToolClient;
        var invokeDescriptor =
                new TaskDescriptor(
                        new TaskReference("merak.agent." + role + ".invoke", "1"),
                        ConfigurationSchema.anyObject(),
                        descriptor.effect(),
                        descriptor.recovery(),
                        merak.graph.TaskDescriptor.StopContract.NONE);
        Supplier<AsyncTask> factory =
                () ->
                        toolTask(
                                binding,
                                context ->
                                        graphToolPending(
                                                context.input("tool.reserve"), descriptor));
        var invokeRegistry =
                new TaskRegistry()
                        .registerVersion(
                                invokeDescriptor,
                                recovering
                                        ? new ResumeFactory(factory)
                                        : configuration -> factory.get());
        builder.policyNode(
                "tool.invoke",
                List.of("tool.reserve"),
                sdkPolicy(descriptor.timeout(), recovering),
                invokeRegistry.bind(invokeDescriptor.reference(), toolContract(descriptor)));
        builder.controlledNode(
                "tool.collect",
                List.of("tool.reserve", "tool.invoke"),
                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("tool.invoke")),
                control(
                        role + ".collect",
                        () ->
                                preparedState(
                                        (context, state) -> {
                                            var pending = pending(context.input("tool.reserve"));
                                            var operation =
                                                    state.operation(pending.key())
                                                            .orElseThrow(
                                                                    () ->
                                                                            new AgentExecutionException(
                                                                                    "STALE_TOOL_BATCH"));
                                            if (!operation
                                                    .call()
                                                    .equals(Optional.of(pending.call())))
                                                throw new AgentExecutionException(
                                                        "TOOL_ARGUMENTS_CHANGED");
                                            if (operation.phase()
                                                    == AgentSessionState.Phase.PLANNED)
                                                state.notInvoked(pending.key());
                                            return Values.of(
                                                    "effectPhase",
                                                    state.operation(pending.key())
                                                            .orElseThrow()
                                                            .phase()
                                                            .name());
                                        },
                                        (context, data) -> {
                                            var pending = pending(context.input("tool.reserve"));
                                            var outcome =
                                                    context.inputOutcomes().get("tool.invoke");
                                            var row =
                                                    toolResult(
                                                            pending,
                                                            outcome,
                                                            data.require(
                                                                    "effectPhase", String.class),
                                                            descriptor,
                                                            context.inputs()
                                                                    .getOrDefault(
                                                                            "tool.invoke",
                                                                            Values.empty()));
                                            var result = Values.of("toolResult", row);
                                            if (outcome.state() == NodeState.SUCCEEDED)
                                                result =
                                                        result.mergedWith(
                                                                Values.of(
                                                                        "value",
                                                                        context.input("tool.invoke")
                                                                                .require(
                                                                                        "value",
                                                                                        Map
                                                                                                .class)));
                                            return TaskOutcome.result(result);
                                        })));
        return builder.output(
                        "toolResult",
                        ValueBinding.required(ValueReference.result("tool.collect", "toolResult")))
                .output(
                        "value",
                        ValueBinding.optional(ValueReference.result("tool.collect", "value")))
                .build();
    }

    private ToolCall graphToolCall(Values values, ToolDescriptor descriptor) {
        var action = (AgentAction.CallTools) action(values);
        if (action.calls().size() != 1
                || !action.calls().get(0).tool().equals(descriptor.reference()))
            throw new AgentExecutionException("TOOL_ARGUMENTS_CHANGED");
        return action.calls().get(0);
    }

    private AgentApproval graphApproval(Values values, ToolCall call, ToolDescriptor descriptor) {
        return new AgentApproval(
                values.require("approvalId", String.class),
                List.of(call),
                descriptor.requiredScopes(),
                Instant.parse(values.require("approvalExpiresAt", String.class)));
    }

    private void checkGraphApproval(Values values, ToolCall call, ToolDescriptor descriptor) {
        if (descriptor.requiresApproval()
                && !graphApproval(values, call, descriptor).expiresAt().isAfter(Instant.now()))
            throw new AgentExecutionException("APPROVAL_REJECTED");
    }

    private Pending graphToolPending(Values values, ToolDescriptor descriptor) {
        var pending = pending(values);
        if (!pending.call().tool().equals(descriptor.reference()))
            throw new AgentExecutionException("TOOL_ARGUMENTS_CHANGED");
        return descriptor.requiresApproval()
                ? new Pending(
                        pending.key(),
                        pending.call(),
                        Optional.of(graphApproval(values, pending.call(), descriptor).expiresAt()))
                : pending;
    }

    private ActorAgentGraph toolGraph() {
        var builder = ActorAgentGraph.builder();
        var ports = new LinkedHashMap<String, String>();
        var ids = new ArrayList<String>();
        for (int i = 0; i < tools.size(); i++) {
            ids.add("tool." + i);
            ports.put("p." + i, "tool." + i);
        }
        if (tools.isEmpty())
            return builder.node(
                            "unavailable",
                            List.of(),
                            task(
                                    "tool.unavailable",
                                    context -> {
                                        throw new AgentExecutionException("NO_TOOLS_ALLOWED");
                                    }))
                    .build();
        builder.controlledNode(
                "choose",
                List.of(),
                NodeControls.branch(ports),
                task(
                        "tool.choose",
                        context -> {
                            var reference = pending(context.parameters()).call().tool();
                            int selected = -1;
                            for (int i = 0; i < tools.size(); i++)
                                if (tools.get(i).descriptor().reference().equals(reference))
                                    selected = i;
                            if (selected < 0) throw new AgentExecutionException("TOOL_NOT_ALLOWED");
                            context.selectBranches(Set.of("p." + selected));
                        }));
        var registry = new TaskRegistry();
        for (int i = 0; i < tools.size(); i++) {
            var binding = tools.get(i);
            var descriptor = binding.descriptor();
            boolean recovering =
                    descriptor.recovery() == TaskDescriptor.Recovery.RECONCILE
                            && binding.client() instanceof ReconcilingToolClient;
            registry.registerVersion(
                    new TaskDescriptor(
                            descriptor.reference(),
                            ConfigurationSchema.anyObject(),
                            descriptor.effect(),
                            descriptor.recovery(),
                            merak.graph.TaskDescriptor.StopContract.NONE),
                    recovering
                            ? new ResumeFactory(() -> toolTask(binding))
                            : configuration -> toolTask(binding));
            var config = toolContract(descriptor);
            builder.policyNode(
                    ids.get(i),
                    List.of("choose"),
                    sdkPolicy(descriptor.timeout(), recovering),
                    registry.bind(descriptor.reference(), config));
        }
        builder.controlledNode(
                "collect",
                ids,
                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.copyOf(ids)),
                control(
                        "tool.collect",
                        () ->
                                preparedState(
                                        (context, state) -> {
                                            var pending = pending(context.parameters());
                                            var operation =
                                                    state.operation(pending.key())
                                                            .orElseThrow(
                                                                    () ->
                                                                            new AgentExecutionException(
                                                                                    "STALE_TOOL_BATCH"));
                                            if (!operation
                                                    .call()
                                                    .equals(Optional.of(pending.call())))
                                                throw new AgentExecutionException(
                                                        "TOOL_ARGUMENTS_CHANGED");
                                            if (operation.phase()
                                                    == AgentSessionState.Phase.PLANNED)
                                                state.notInvoked(pending.key());
                                            return Values.of(
                                                    "effectPhase",
                                                    state.operation(pending.key())
                                                            .orElseThrow()
                                                            .phase()
                                                            .name());
                                        },
                                        (context, data) -> {
                                            var pending = pending(context.parameters());
                                            int selected = -1;
                                            for (int i = 0; i < tools.size(); i++)
                                                if (tools.get(i)
                                                        .descriptor()
                                                        .reference()
                                                        .equals(pending.call().tool()))
                                                    selected = i;
                                            var outcome =
                                                    context.inputOutcomes().get(ids.get(selected));
                                            var row =
                                                    toolResult(
                                                            pending,
                                                            outcome,
                                                            data.require(
                                                                    "effectPhase", String.class),
                                                            tools.get(selected).descriptor(),
                                                            context.inputs()
                                                                    .getOrDefault(
                                                                            ids.get(selected),
                                                                            Values.empty()));
                                            return TaskOutcome.result(Values.of("toolResult", row));
                                        })));
        return builder.build();
    }

    private static Map<String, Object> toolResult(
            Pending pending,
            InputOutcome outcome,
            String effectPhase,
            ToolDescriptor descriptor,
            Values output) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", pending.call().id());
        row.put(
                "tool",
                Map.of(
                        "type",
                        pending.call().tool().type(),
                        "version",
                        pending.call().tool().version()));
        if (outcome.state() == NodeState.SUCCEEDED) {
            row.put("status", "succeeded");
            row.put("value", output.require("value", Map.class));
        } else {
            var failure = outcome.failureType().orElse("unknown");
            if (failure.equals(ToolAuthorizationException.class.getName()))
                throw new AgentExecutionException("TOOL_AUTHORIZATION_REJECTED");
            if (outcome.state() == NodeState.TIMED_OUT)
                throw new AgentExecutionException("TOOL_TIMEOUT");
            if (failure.equals(UncertainAsyncOperationException.class.getName())
                    || failure.equals(CancellationException.class.getName()))
                throw new AgentExecutionException("UNKNOWN_EFFECT");
            if (Set.of("STARTED", "UNKNOWN").contains(effectPhase)
                    || effectPhase.equals("STOPPED")
                            && descriptor.effect() == TaskDescriptor.Effect.WRITE)
                throw new AgentExecutionException("UNKNOWN_EFFECT");
            if (failure.equals(AgentBudgetExceededException.class.getName()))
                throw new AgentBudgetExceededException("Tool usage budget exhausted");
            row.put("status", "failed");
            row.put("failureType", failure);
        }
        return row;
    }

    private AsyncTask modelTask() {
        return new PreparedAsyncTask() {
            private Invocation invocation;

            @Override
            public String operationCategory() {
                return "model";
            }

            @Override
            public CompletionStage<Values> prepareAsync(AsyncTaskContext context) throws Exception {
                context.checkCancelled();
                var key = AgentCallContext.operationKey(context.attemptIdentity().node());
                var hash =
                        AgentData.hash(
                                AgentWindow.fromValues(definition, context.parameters())
                                        .toValues());
                return projection(context)
                        .thenCompose(
                                view -> {
                                    invocation =
                                            invocation(
                                                    context,
                                                    view,
                                                    key,
                                                    AgentEvent.Type.MODEL_COMPLETED,
                                                    target(definition.model(), "model"));
                                    return invocation.prepare(
                                            () ->
                                                    session(context.state())
                                                            .update(
                                                                    state -> {
                                                                        var operation =
                                                                                state.reserveModel(
                                                                                        key, hash);
                                                                        return prepareOperation(
                                                                                state,
                                                                                operation,
                                                                                context
                                                                                        .attemptIdentity(),
                                                                                modelRecovery
                                                                                        .isPresent());
                                                                    }));
                                });
            }

            @Override
            public CompletionStage<TaskOutcome> executePrepared(
                    AsyncTaskContext context, Values data) throws Exception {
                var call = invocation;
                if (data.require("reused", Boolean.class))
                    return CompletableFuture.completedStage(restoredOutcome(data));
                var window = AgentWindow.fromValues(definition, context.parameters());
                var usage = AgentDocuments.usage(data.get("usage").orElseThrow());
                var request =
                        new ModelRequest(
                                definition.model(),
                                definition.modelConfiguration(),
                                window.goal(),
                                window.messages(),
                                tools.stream().map(ToolRegistry.Binding::descriptor).toList(),
                                limits.modelTokenReservation(),
                                limits.modelCostReservationMicros(),
                                definition.outputSchema(),
                                usage,
                                limits.maxToolCalls() - usage.toolCalls(),
                                limits.maxTurns() - usage.modelCalls(),
                                graphCapabilities);
                var control =
                        new AgentCallContext(
                                context, call::acknowledge, modelCancellation, call.key);
                try {
                    context.checkCancelled();
                    call.enter();
                } catch (InterruptedException stopped) {
                    return call.notInvoked()
                            .thenCompose(ignored -> CompletableFuture.failedStage(stopped));
                }
                if (!data.require("reconcile", Boolean.class))
                    emit(context.events(), AgentEvent.Type.MODEL_REQUESTED, call.target);
                budgetEvent(context.events(), usage);
                CompletionStage<ModelResponse> stage;
                try {
                    if (data.require("reconcile", Boolean.class)) {
                        emit(
                                context.events(),
                                AgentEvent.Type.RECONCILIATION_REQUESTED,
                                call.target);
                        stage =
                                reconciled(
                                        Objects.requireNonNull(
                                                ((ReconcilingModelClient) definition.modelClient())
                                                        .reconcile(
                                                                request,
                                                                new AgentCallContext(
                                                                        context,
                                                                        () -> false,
                                                                        CancellationCapability
                                                                                .REQUEST_ONLY,
                                                                        call.key))),
                                        call);
                    } else
                        stage =
                                Objects.requireNonNull(
                                        definition.modelClient().complete(request, control),
                                        "Model client returned null stage");
                } catch (Throwable failure) {
                    return call.failed(new UncertainAsyncOperationException(failure));
                }
                return modelCompletion(stage, call, responses);
            }
        };
    }

    private AsyncTask toolTask(ToolRegistry.Binding binding) {
        return toolTask(binding, context -> pending(context.parameters()));
    }

    private AsyncTask toolTask(
            ToolRegistry.Binding binding, Function<AsyncTaskContext, Pending> pendingSource) {
        return new PreparedAsyncTask() {
            private Invocation invocation;

            @Override
            public String operationCategory() {
                return binding.descriptor().category();
            }

            @Override
            public CompletionStage<Values> prepareAsync(AsyncTaskContext context) throws Exception {
                var pending = pendingSource.apply(context);
                pending.checkApproval();
                validateCalls(
                        List.of(pending.call()),
                        true,
                        context.attemptIdentity(),
                        ToolAuthorizationRequest.Stage.BEFORE_INVOKE);
                pending.checkApproval();
                context.checkCancelled();
                return projection(context)
                        .thenCompose(
                                view -> {
                                    invocation =
                                            invocation(
                                                    context,
                                                    view,
                                                    pending.key(),
                                                    AgentEvent.Type.TOOL_COMPLETED,
                                                    target(binding.descriptor().reference(), "tool")
                                                            .mergedWith(
                                                                    Values.of(
                                                                            "callId",
                                                                            pending.call().id())));
                                    return invocation.prepare(
                                            () ->
                                                    session(context.state())
                                                            .update(
                                                                    state -> {
                                                                        var operation =
                                                                                state.operation(
                                                                                                pending
                                                                                                        .key())
                                                                                        .orElseThrow(
                                                                                                () ->
                                                                                                        new AgentExecutionException(
                                                                                                                "STALE_TOOL_BATCH"));
                                                                        if (!operation
                                                                                .call()
                                                                                .equals(
                                                                                        Optional.of(
                                                                                                pending
                                                                                                        .call())))
                                                                            throw new AgentExecutionException(
                                                                                    "TOOL_ARGUMENTS_CHANGED");
                                                                        return prepareOperation(
                                                                                state,
                                                                                operation,
                                                                                context
                                                                                        .attemptIdentity(),
                                                                                binding.descriptor()
                                                                                                        .recovery()
                                                                                                == TaskDescriptor
                                                                                                        .Recovery
                                                                                                        .RECONCILE
                                                                                        && binding
                                                                                                        .client()
                                                                                                instanceof
                                                                                                ReconcilingToolClient);
                                                                    }));
                                });
            }

            @Override
            public CompletionStage<TaskOutcome> executePrepared(
                    AsyncTaskContext context, Values data) throws Exception {
                var call = invocation;
                if (data.require("reused", Boolean.class))
                    return CompletableFuture.completedStage(restoredOutcome(data));
                var pending = pendingSource.apply(context);
                try {
                    validateCalls(
                            List.of(pending.call()),
                            true,
                            context.attemptIdentity(),
                            ToolAuthorizationRequest.Stage.BEFORE_INVOKE);
                    pending.checkApproval();
                    context.checkCancelled();
                    call.enter();
                } catch (Throwable notStarted) {
                    return call.notInvoked()
                            .thenCompose(ignored -> CompletableFuture.failedStage(notStarted));
                }
                if (!data.require("reconcile", Boolean.class))
                    emit(context.events(), AgentEvent.Type.TOOL_REQUESTED, call.target);
                budgetEvent(
                        context.events(), AgentDocuments.usage(data.get("usage").orElseThrow()));
                var control =
                        new AgentCallContext(
                                context,
                                call::acknowledge,
                                binding.descriptor().cancellationCapability(),
                                call.key);
                CompletionStage<Values> stage;
                try {
                    if (data.require("reconcile", Boolean.class)) {
                        emit(
                                context.events(),
                                AgentEvent.Type.RECONCILIATION_REQUESTED,
                                call.target);
                        stage =
                                reconciled(
                                        Objects.requireNonNull(
                                                ((ReconcilingToolClient) binding.client())
                                                        .reconcile(
                                                                pending.call(),
                                                                new AgentCallContext(
                                                                        context,
                                                                        () -> false,
                                                                        CancellationCapability
                                                                                .REQUEST_ONLY,
                                                                        call.key))),
                                        call);
                    } else
                        stage =
                                Objects.requireNonNull(
                                        binding.client().invoke(pending.call(), control),
                                        "Tool client returned null stage");
                } catch (Throwable failure) {
                    return call.failed(new UncertainAsyncOperationException(failure));
                }
                return toolCompletion(
                        stage,
                        call,
                        binding.descriptor().outputSchema(),
                        limits.maxToolOutputBytes(),
                        binding.descriptor().estimatedCostReservationMicros());
            }
        };
    }

    private static AgentSessionState.Operation prepareOperation(
            AgentSessionState state,
            AgentSessionState.Operation operation,
            AttemptIdentity attempt,
            boolean recoverable) {
        if (operation.phase() == AgentSessionState.Phase.SUCCEEDED) return operation;
        if (operation.phase() != AgentSessionState.Phase.PLANNED
                && operation.phase() != AgentSessionState.Phase.NOT_STARTED) {
            if (recoverable) return state.recover(operation.key(), attempt);
            throw new UncertainAsyncOperationException(null);
        }
        return state.start(operation.key(), attempt);
    }

    private Invocation invocation(
            AsyncTaskContext context,
            Projection projection,
            String key,
            AgentEvent.Type completed,
            Values target) {
        var channel = context.state().settlement();
        var call =
                new Invocation(
                        channel,
                        session(channel),
                        projection,
                        context.attemptIdentity(),
                        key,
                        context.events(),
                        completed,
                        target);
        try {
            context.onCancellation(call::cancel);
            return call;
        } catch (RuntimeException | Error failure) {
            channel.close();
            throw failure;
        }
    }

    private static TaskOutcome restoredOutcome(Values data) {
        if (data.require("budgetExceeded", Boolean.class))
            throw new AgentBudgetExceededException(
                    "Reported Agent usage exceeded reservation; actual usage retained");
        var output = AgentDocuments.object(data.get("savedResult").orElseThrow());
        if (output.get("failureType").isPresent())
            throw new AgentExecutionException("INVALID_PROVIDER_RESPONSE");
        return new TaskOutcome(
                output,
                Values.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                java.util.Optional.empty());
    }

    /** 只持受限结算入口与有界数据；SDK的长期Future不保留Controller、输入或窗口。 */
    private static final class Invocation {
        private final AgentSessionAccess settlement;
        private final TaskStateAccess.Settlement channel;
        private final Projection projection;
        private final AttemptIdentity attempt;
        private final String key;
        private final TaskEventSink sink;
        private final AgentEvent.Type completed;
        private final Values target;
        private final java.util.concurrent.atomic.AtomicInteger phase =
                new java.util.concurrent.atomic.AtomicInteger();
        private volatile boolean prepared;
        private volatile boolean querying;
        private CompletionStage<?> refund;

        Invocation(
                TaskStateAccess.Settlement channel,
                AgentSessionAccess settlement,
                Projection projection,
                AttemptIdentity attempt,
                String key,
                TaskEventSink sink,
                AgentEvent.Type completed,
                Values target) {
            this.channel = channel;
            this.settlement = settlement;
            this.projection = projection;
            this.attempt = attempt;
            this.key = key;
            this.sink = sink;
            this.completed = completed;
            this.target = target;
        }

        CompletionStage<Values> prepare(
                Supplier<CompletionStage<AgentSessionAccess.Committed<AgentSessionState.Operation>>>
                        preparation) {
            CompletionStage<AgentSessionAccess.Committed<AgentSessionState.Operation>> ready;
            try {
                ready = preparation.get();
            } catch (Throwable failure) {
                ready = CompletableFuture.failedStage(failure);
            }
            return ready.thenApply(projection::publish)
                    .thenApply(
                            saved -> {
                                if (phase.get() == 2) throw new CancellationException();
                                var operation = saved.value();
                                boolean reused =
                                        operation.phase() == AgentSessionState.Phase.SUCCEEDED;
                                querying =
                                        operation.phase() == AgentSessionState.Phase.UNKNOWN
                                                || operation.phase()
                                                        == AgentSessionState.Phase.STOPPED;
                                if (reused) {
                                    phase.set(3);
                                    channel.close();
                                }
                                return Values.copyOf(
                                        Map.of(
                                                "reused",
                                                reused,
                                                "reconcile",
                                                querying,
                                                "usage",
                                                AgentDocuments.usage(saved.usage()),
                                                "savedResult",
                                                operation.result().asMap(),
                                                "budgetExceeded",
                                                operation.budgetExceeded()));
                            })
                    .whenComplete(
                            (saved, failure) -> {
                                prepared = true;
                                if (failure != null || phase.get() == 2) notInvoked();
                            });
        }

        void enter() throws InterruptedException {
            if (!phase.compareAndSet(0, 1))
                throw new InterruptedException("Agent invocation cancelled before dispatch");
        }

        void cancel() {
            if (phase.compareAndSet(0, 2)) {
                if (prepared) notInvoked();
            } else if (phase.get() == 1) mark(false);
        }

        synchronized CompletionStage<?> notInvoked() {
            if (refund != null) return refund;
            phase.compareAndSet(0, 2);
            refund =
                    settlement
                            .update(
                                    state -> {
                                        if (state.intent(key).equals(Optional.of(attempt))
                                                && !state.queryIntent(key)) {
                                            var operation = state.operation(key).orElseThrow();
                                            if (operation.phase()
                                                    != AgentSessionState.Phase.SUCCEEDED)
                                                state.notInvoked(key);
                                        }
                                        return Values.empty();
                                    })
                            .thenApply(projection::publish)
                            .whenComplete((ignored, failure) -> channel.close());
            return refund;
        }

        CompletionStage<AgentSessionAccess.Committed<Values>> mark(boolean stopped) {
            return settlement
                    .update(
                            state -> {
                                if (state.intent(key).equals(Optional.of(attempt))) {
                                    var operation = state.operation(key).orElseThrow();
                                    if (operation.phase() != AgentSessionState.Phase.PLANNED
                                            && operation.phase()
                                                    != AgentSessionState.Phase.NOT_STARTED)
                                        state.unknown(key, stopped);
                                }
                                return Values.empty();
                            })
                    .thenApply(projection::publish);
        }

        boolean acknowledge() {
            mark(true);
            return true;
        }

        CompletionStage<TaskOutcome> failed(Throwable supplied) {
            Throwable failure =
                    supplied instanceof RetryableTaskException
                                    && !(supplied instanceof NotStartedProof)
                            ? new AgentExecutionException("SDK_RETRY_NOT_AUTHORIZED")
                            : supplied;
            phase.set(3);
            boolean stopped =
                    !querying
                            && !(failure instanceof CancellationException
                                    || failure instanceof UncertainAsyncOperationException);
            return mark(stopped)
                    .thenCompose(
                            saved -> {
                                if (stopped || querying) channel.close();
                                completionEvent(sink, completed, target, failure);
                                budgetEvent(sink, saved.usage());
                                return CompletableFuture.failedStage(failure);
                            });
        }

        CompletionStage<?> confirmedNotStarted() {
            return settlement
                    .update(
                            state -> {
                                if (!state.intent(key).equals(Optional.of(attempt)))
                                    throw new AgentExecutionException("STALE_OPERATION_INTENT");
                                return state.confirmedNotStarted(key);
                            })
                    .thenApply(projection::publish);
        }

        CompletionStage<TaskOutcome> complete(
                ModelResponse.Usage usage, Values result, Throwable invalidResponse) {
            phase.set(3);
            return settlement
                    .update(
                            state -> {
                                if (!state.intent(key).equals(Optional.of(attempt)))
                                    throw new AgentExecutionException("STALE_OPERATION_INTENT");
                                return state.complete(key, usage, result);
                            })
                    .thenApply(projection::publish)
                    .thenApply(
                            saved -> {
                                channel.close();
                                Throwable failure =
                                        saved.value().budgetExceeded()
                                                ? new AgentBudgetExceededException(
                                                        "Reported Agent usage exceeded reservation; actual usage retained")
                                                : invalidResponse;
                                completionEvent(sink, completed, target, failure);
                                budgetEvent(sink, saved.usage());
                                if (failure != null) throw new CompletionException(failure);
                                return new TaskOutcome(
                                        saved.value().result(),
                                        Values.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty());
                            });
        }
    }

    private static Throwable unwrap(Throwable failure) {
        var seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        while ((failure instanceof CompletionException || failure instanceof ExecutionException)
                && seen.add(failure)
                && failure.getCause() != null) failure = failure.getCause();
        return failure;
    }

    private static final class NotStartedProof extends RetryableTaskException {
        private static final long serialVersionUID = 1L;

        private NotStartedProof() {
            super("Provider fenced the prior operation and confirmed it never started");
        }
    }

    private static <T> CompletionStage<T> reconciled(
            CompletionStage<AgentOperationResolution<T>> stage, Invocation call) {
        var result = new CompletableFuture<T>();
        var observed = new java.util.concurrent.atomic.AtomicBoolean();
        try {
            stage.whenComplete(
                    (resolution, error) -> {
                        if (!observed.compareAndSet(false, true)) return;
                        if (error != null) {
                            result.completeExceptionally(unwrap(error));
                            return;
                        }
                        if (resolution == null) {
                            result.completeExceptionally(
                                    new AgentExecutionException("NULL_RECONCILIATION"));
                            return;
                        }
                        emit(
                                call.sink,
                                AgentEvent.Type.RECONCILIATION_COMPLETED,
                                call.target.mergedWith(
                                        Values.of("status", resolution.status().name())));
                        if (resolution.status() == AgentOperationResolution.Status.COMPLETED)
                            result.complete(resolution.result().orElseThrow());
                        else if (resolution.status() == AgentOperationResolution.Status.NOT_STARTED)
                            call.confirmedNotStarted()
                                    .whenComplete(
                                            (saved, failure) -> {
                                                result.completeExceptionally(
                                                        failure == null
                                                                ? new NotStartedProof()
                                                                : unwrap(failure));
                                            });
                        else
                            result.completeExceptionally(
                                    new AgentExecutionException("UNKNOWN_EFFECT"));
                    });
        } catch (Throwable registration) {
            if (observed.compareAndSet(false, true))
                result.completeExceptionally(new UncertainAsyncOperationException(registration));
        }
        return result;
    }

    private static CompletionStage<TaskOutcome> modelCompletion(
            CompletionStage<ModelResponse> stage, Invocation call, AgentResponseContract contract) {
        var mapped = new CompletableFuture<TaskOutcome>();
        var observed = new java.util.concurrent.atomic.AtomicBoolean();
        try {
            stage.whenComplete(
                    (response, error) -> {
                        if (!observed.compareAndSet(false, true)) return;
                        try {
                            if (error != null) throw unwrap(error);
                            if (response == null)
                                throw new AgentExecutionException("NULL_MODEL_RESPONSE");
                            Values output;
                            Throwable invalidResponse = null;
                            try {
                                contract.validate(response.action());
                                output =
                                        Values.of(
                                                "action",
                                                AgentActionCodec.toValues(response.action())
                                                        .asMap());
                            } catch (Throwable failure) {
                                invalidResponse = failure;
                                output = Values.of("failureType", failure.getClass().getName());
                            }
                            call.complete(response.usage(), output, invalidResponse)
                                    .whenComplete(
                                            (outcome, failure) ->
                                                    complete(mapped, outcome, failure));
                        } catch (Throwable failure) {
                            call.failed(failure)
                                    .whenComplete(
                                            (outcome, settlementFailure) ->
                                                    complete(mapped, outcome, settlementFailure));
                        }
                    });
        } catch (Throwable failure) {
            if (observed.compareAndSet(false, true))
                call.failed(new UncertainAsyncOperationException(failure))
                        .whenComplete((outcome, error) -> complete(mapped, outcome, error));
        }
        return mapped;
    }

    private static CompletionStage<TaskOutcome> toolCompletion(
            CompletionStage<Values> stage,
            Invocation call,
            ConfigurationSchema schema,
            int maxBytes,
            long cost) {
        var mapped = new CompletableFuture<TaskOutcome>();
        var observed = new java.util.concurrent.atomic.AtomicBoolean();
        try {
            stage.whenComplete(
                    (response, error) -> {
                        if (!observed.compareAndSet(false, true)) return;
                        try {
                            if (error != null) throw unwrap(error);
                            Values output;
                            Throwable invalidResponse = null;
                            try {
                                var value = schema.validateAndFreeze(response);
                                AgentData.bytes(value.asMap(), maxBytes);
                                output = Values.of("value", value.asMap());
                            } catch (Throwable failure) {
                                invalidResponse = failure;
                                output = Values.of("failureType", failure.getClass().getName());
                            }
                            call.complete(
                                            new ModelResponse.Usage(0, 0, cost),
                                            output,
                                            invalidResponse)
                                    .whenComplete(
                                            (outcome, failure) ->
                                                    complete(mapped, outcome, failure));
                        } catch (Throwable failure) {
                            call.failed(failure)
                                    .whenComplete(
                                            (outcome, settlementFailure) ->
                                                    complete(mapped, outcome, settlementFailure));
                        }
                    });
        } catch (Throwable failure) {
            if (observed.compareAndSet(false, true))
                call.failed(new UncertainAsyncOperationException(failure))
                        .whenComplete((outcome, error) -> complete(mapped, outcome, error));
        }
        return mapped;
    }

    private static void complete(
            CompletableFuture<TaskOutcome> future, TaskOutcome outcome, Throwable failure) {
        if (failure == null) future.complete(outcome);
        else future.completeExceptionally(unwrap(failure));
    }
}
