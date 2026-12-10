package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/** 确定性本地工具示例：模型生成依赖链，实际输出绑定到后续实参；可逐调用模拟批准。 */
public final class AgentGraphToolExample {
    private AgentGraphToolExample() {}

    public static AgentResult run(GraphEvolutionMode mode, boolean approval) throws Exception {
        var reference = new TaskReference("example.increment", "1");
        var models = new AtomicInteger();
        var tools = new AtomicInteger();
        var descriptor =
                new ToolDescriptor(
                        reference,
                        ConfigurationSchema.of(
                                "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"integer\"}},\"additionalProperties\":false}"),
                        ConfigurationSchema.anyObject(),
                        approval ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                        approval
                                ? TaskDescriptor.Recovery.NONE
                                : TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "example",
                        2,
                        3,
                        Set.of("example.use"),
                        approval,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor,
                                (call, context) -> {
                                    int expected = 40 + tools.getAndIncrement();
                                    if (!call.arguments().asMap().keySet().equals(Set.of("value"))
                                            || call.arguments().require("value", Integer.class)
                                                    != expected)
                                        throw new IllegalArgumentException(
                                                "Unexpected bound tool arguments");
                                    return CompletableFuture.completedStage(
                                            Values.of("value", expected + 1));
                                });
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "example.1")
                        .modes(Set.of(mode))
                        .effects(
                                Set.of(
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Effect.WRITE))
                        .build();
        ModelClient model =
                (request, context) -> {
                    AgentAction action;
                    if (models.incrementAndGet() == 1) {
                        var first = new LinkedHashMap<String, Object>();
                        first.put("id", "runtime.first");
                        first.put(
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("arguments", Map.of("value", 40)))));
                        if (mode == GraphEvolutionMode.PATCH_SCOPE)
                            first.put("dependsOn", List.of("execute"));
                        var second =
                                Map.of(
                                        "id",
                                        "runtime.second",
                                        "inputBindings",
                                        Map.of(
                                                "arguments",
                                                Map.of(
                                                        "from",
                                                        "output",
                                                        "node",
                                                        "runtime.first",
                                                        "key",
                                                        "value")),
                                        "tasks",
                                        List.of(Map.of("type", reference.type(), "version", "1")));
                        GraphEvolutionRequest plan;
                        if (mode == GraphEvolutionMode.PATCH_SCOPE)
                            plan =
                                    GraphEvolutionRequest.patch(
                                            "tools.plan",
                                            0,
                                            GraphPatch.builder()
                                                    .addNode(Values.copyOf(first))
                                                    .addNode(Values.copyOf(second))
                                                    .build());
                        else
                            plan =
                                    new GraphEvolutionRequest(
                                            "tools.plan",
                                            mode,
                                            0,
                                            GraphDocument.of(
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "schemaVersion",
                                                                    1,
                                                                    "nodes",
                                                                    List.of(first, second)))),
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
                                        .orElseThrow();
                        if (!containsResult(feedback.content().asMap())
                                || request.usage().toolCalls() != 2)
                            throw new IllegalStateException(
                                    "Real tool result or original accounting is missing");
                        action = new AgentAction.Finish(Values.of("answer", 42));
                    }
                    return CompletableFuture.completedStage(
                            new ModelResponse(
                                    AgentActionCodec.fromJson(AgentActionCodec.toJson(action)),
                                    new ModelResponse.Usage(2, 3, 1)));
                };
        var definition =
                new AgentDefinition(
                                new TaskReference("example.model", "1"),
                                model,
                                Values.empty(),
                                "Build a tool plan",
                                registry,
                                Set.of(reference),
                                Set.of("example.use"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(reference, reference)));
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "example.graph.tools",
                                    definition,
                                    AgentInput.goal("increment twice")));
            var approved = new HashSet<UUID>();
            var completion = handle.completion().toCompletableFuture();
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
            while (!completion.isDone()) {
                if (System.nanoTime() >= deadline) {
                    handle.cancel();
                    throw new IllegalStateException("Example deadline exceeded");
                }
                for (var wait : handle.waitSnapshots().values())
                    if (wait.phase() == WaitSnapshot.Phase.WAITING && approved.add(wait.waitId())) {
                        if (!approval
                                || !wait.request()
                                        .metadata()
                                        .get("kind")
                                        .equals(Optional.of("approval")))
                            throw new IllegalStateException("Unexpected wait");
                        var receipt =
                                handle.signal(
                                                wait.event(
                                                        UUID.randomUUID(),
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "approved",
                                                                        true,
                                                                        "contentHash",
                                                                        wait.request()
                                                                                .metadata()
                                                                                .require(
                                                                                        "contentHash",
                                                                                        String
                                                                                                .class)))))
                                        .toCompletableFuture()
                                        .get();
                        if (receipt.status() != EventReceipt.Status.ACCEPTED)
                            throw new IllegalStateException("Approval was not accepted");
                    }
                Thread.sleep(1);
            }
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Tool graph failed", result.cause());
            if (models.get() != 2 || tools.get() != 2 || approved.size() != (approval ? 2 : 0))
                throw new IllegalStateException("Unexpected tool/model replay");
            return AgentResult.from(result.result());
        }
    }

    private static boolean containsResult(Object raw) {
        if (raw instanceof Map<?, ?> map) {
            if (Integer.valueOf(42).equals(map.get("value"))) return true;
            return map.values().stream().anyMatch(AgentGraphToolExample::containsResult);
        }
        return raw instanceof List<?> list
                && list.stream().anyMatch(AgentGraphToolExample::containsResult);
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(GraphEvolutionMode.EXECUTE_SUBGRAPH, true).output());
    }
}
