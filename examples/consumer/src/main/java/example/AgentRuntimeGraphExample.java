package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/** 模型响应决定新图的节点数和依赖；宿主只提前注册允许的任务能力。 */
public final class AgentRuntimeGraphExample {
    private AgentRuntimeGraphExample() {}

    public static AgentResult run(GraphEvolutionMode mode, int count) throws Exception {
        if (count < 1 || count > 20)
            throw new IllegalArgumentException("Expected 1 to 20 generated nodes");
        var constant = new TaskReference("example.constant", "1");
        var sum = new TaskReference("example.sum", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        constant,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context ->
                                                context.setOutput(
                                                        "value",
                                                        config.require("value", Integer.class)))
                        .registerVersion(
                                new TaskDescriptor(
                                        sum,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            int total = 0;
                                            for (var value : context.inputs().values())
                                                total += value.require("value", Integer.class);
                                            context.setResult("answer", total);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(constant)
                        .allowTask(sum)
                        .modes(Set.of(mode))
                        .build();
        var calls = new AtomicInteger();
        int expected = count * (count + 1) / 2;
        ModelClient model =
                (request, context) -> {
                    if (request.graphCapabilities().size() == 0)
                        throw new IllegalStateException("Graph capability prompt is missing");
                    AgentAction action;
                    if (calls.incrementAndGet() == 1) {
                        var nodes = new ArrayList<Map<String, Object>>();
                        var names = new ArrayList<String>();
                        for (int i = 1; i <= count; i++) {
                            String id = "value." + i;
                            names.add(id);
                            nodes.add(
                                    Map.of(
                                            "id",
                                            id,
                                            "tasks",
                                            List.of(
                                                    Map.of(
                                                            "type",
                                                            constant.type(),
                                                            "version",
                                                            constant.version(),
                                                            "config",
                                                            Map.of("value", i)))));
                        }
                        nodes.add(
                                Map.of(
                                        "id",
                                        "sum",
                                        "dependsOn",
                                        names,
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type",
                                                        sum.type(),
                                                        "version",
                                                        sum.version()))));
                        GraphEvolutionRequest plan;
                        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                            var patch = GraphPatch.builder();
                            nodes.forEach(node -> patch.addNode(Values.copyOf(node)));
                            plan = GraphEvolutionRequest.patch("model.plan", 0, patch.build());
                        } else
                            plan =
                                    new GraphEvolutionRequest(
                                            "model.plan",
                                            mode,
                                            0,
                                            GraphDocument.of(
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "schemaVersion",
                                                                    1,
                                                                    "nodes",
                                                                    nodes))),
                                            Values.empty(),
                                            null,
                                            null,
                                            merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                            null);
                        action = new AgentAction.EvolveGraph(plan);
                    } else {
                        var feedback =
                                request.context().stream()
                                        .filter(
                                                message ->
                                                        message.source()
                                                                        == AgentMessage.Source
                                                                                .RUNTIME
                                                                && message.content()
                                                                        .get("kind")
                                                                        .equals(
                                                                                Optional.of(
                                                                                        "graphPlan")))
                                        .findFirst()
                                        .orElseThrow()
                                        .content();
                        if (!feedback.get("status").equals(Optional.of("COMPLETED"))
                                || !containsAnswer(feedback.asMap(), expected))
                            throw new IllegalStateException(
                                    "Generated graph did not produce its actual result");
                        action = new AgentAction.Finish(Values.of("answer", expected));
                    }
                    return CompletableFuture.completedFuture(
                            new ModelResponse(
                                    AgentActionCodec.fromJson(AgentActionCodec.toJson(action)),
                                    new ModelResponse.Usage(2, 3, 0)));
                };
        var definition =
                new AgentDefinition(
                                new TaskReference("example.model", "1"),
                                model,
                                Values.empty(),
                                "Plan a sum",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "agent.runtime.graph",
                                            definition,
                                            AgentInput.goal("sum")))
                            .await();
            if (!result.isSucceed())
                throw new IllegalStateException("Agent graph failed", result.cause());
            if (calls.get() != 2) throw new IllegalStateException("Unexpected model replay");
            return AgentResult.from(result.result());
        }
    }

    private static boolean containsAnswer(Object raw, int expected) {
        if (raw instanceof Map<?, ?> map) {
            if (map.get("answer") instanceof Number number && number.intValue() == expected)
                return true;
            for (var value : map.values()) if (containsAnswer(value, expected)) return true;
        } else if (raw instanceof List<?> list)
            for (var value : list) if (containsAnswer(value, expected)) return true;
        return false;
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(GraphEvolutionMode.EXECUTE_SUBGRAPH, 9).output());
    }
}
