package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 三类确定性模拟模型流程；没有付费模型、外部写入或第二套Agent引擎。 */
public final class AgentExamples {
    private static final ConfigurationSchema ANY = ConfigurationSchema.anyObject();

    private AgentExamples() {}

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedFuture(
                new ModelResponse(action, new ModelResponse.Usage(4, 4, 0)));
    }

    private static ToolDescriptor descriptor(String name, boolean approval) {
        return new ToolDescriptor(
                new TaskReference(name, "1"),
                ANY,
                ANY,
                approval ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                approval ? TaskDescriptor.Recovery.NONE : TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(3),
                approval ? "mock-write" : "retrieval",
                2,
                0,
                Set.of(approval ? "write" : "read"),
                approval,
                CancellationCapability.UNSUPPORTED);
    }

    private static ToolCall call(String id, String tool, Values arguments) {
        return new ToolCall(id, new TaskReference(tool, "1"), arguments);
    }

    private static AgentDefinition definition(ModelClient model, ToolRegistry registry) {
        var allowed = new LinkedHashSet<TaskReference>();
        registry.descriptors().forEach(tool -> allowed.add(tool.reference()));
        return new AgentDefinition(
                new TaskReference("deterministic", "1"),
                model,
                Values.empty(),
                "Use only declared tools and explicit observations.",
                registry,
                allowed,
                Set.of("read", "write"),
                ANY,
                AgentLimits.defaults(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static AgentResult result(JobHandle handle) throws Exception {
        var result = handle.await();
        if (!result.isSucceed())
            throw new IllegalStateException("Agent example failed", result.cause());
        return AgentResult.from(result.result());
    }

    public static AgentResult retrieveAndSummarize() throws Exception {
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor("catalog.search", false),
                                (call, context) ->
                                        CompletableFuture.completedFuture(
                                                Values.of("document", "Catalog material")))
                        .register(
                                descriptor("notes.search", false),
                                (call, context) ->
                                        CompletableFuture.completedFuture(
                                                Values.of("document", "Notes material")));
        var definition =
                definition(
                        (request, context) -> {
                            if (context.attempt().node().iteration() == 1)
                                return response(
                                        new AgentAction.CallTools(
                                                List.of(
                                                        call(
                                                                "catalog",
                                                                "catalog.search",
                                                                Values.of("query", request.goal())),
                                                        call(
                                                                "notes",
                                                                "notes.search",
                                                                Values.of(
                                                                        "query",
                                                                        request.goal())))));
                            var results =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                    == AgentMessage.Source.TOOL)
                                            .toList();
                            var documents = new ArrayList<String>();
                            for (var message : results)
                                documents.add(
                                        (String)
                                                message.content()
                                                        .require("value", Map.class)
                                                        .get("document"));
                            return response(
                                    new AgentAction.Finish(
                                            Values.copyOf(
                                                    Map.of(
                                                            "summary",
                                                            String.join("; ", documents),
                                                            "sources",
                                                            documents.size()))));
                        },
                        registry);
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            return result(
                    engine.submit(
                            AgentJobs.job(
                                    "retrieve",
                                    definition,
                                    AgentInput.goal("reference material"))));
        }
    }

    public static AgentResult parallelToolsThenContinue() throws Exception {
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor("number.echo", false),
                                (call, context) ->
                                        CompletableFuture.completedFuture(call.arguments()));
        var definition =
                definition(
                        (request, context) ->
                                response(
                                        switch ((int) context.attempt().node().iteration()) {
                                            case 1 ->
                                                    new AgentAction.CallTools(
                                                            List.of(
                                                                    call(
                                                                            "first",
                                                                            "number.echo",
                                                                            Values.of(
                                                                                    "number", 20)),
                                                                    call(
                                                                            "second",
                                                                            "number.echo",
                                                                            Values.of(
                                                                                    "number",
                                                                                    22))));
                                            case 2 -> {
                                                int sum =
                                                        request.context().stream()
                                                                .filter(
                                                                        message ->
                                                                                message.source()
                                                                                        == AgentMessage
                                                                                                .Source
                                                                                                .TOOL)
                                                                .mapToInt(
                                                                        message ->
                                                                                (Integer)
                                                                                        message.content()
                                                                                                .require(
                                                                                                        "value",
                                                                                                        Map
                                                                                                                .class)
                                                                                                .get(
                                                                                                        "number"))
                                                                .sum();
                                                yield new AgentAction.Continue(
                                                        Values.of("sum", sum));
                                            }
                                            default ->
                                                    new AgentAction.Finish(
                                                            Values.of(
                                                                    "answer",
                                                                    request.context().stream()
                                                                            .filter(
                                                                                    message ->
                                                                                            message
                                                                                                                    .source()
                                                                                                            == AgentMessage
                                                                                                                    .Source
                                                                                                                    .ASSISTANT
                                                                                                    && message.content()
                                                                                                            .get(
                                                                                                                    "sum")
                                                                                                            .isPresent())
                                                                            .findFirst()
                                                                            .orElseThrow()
                                                                            .content()
                                                                            .require(
                                                                                    "sum",
                                                                                    Integer
                                                                                            .class)));
                                        }),
                        registry);
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            return result(
                    engine.submit(
                            AgentJobs.job(
                                    "parallel_continue", definition, AgentInput.goal("sum"))));
        }
    }

    public static AgentResult approveAndExecuteMockTool() throws Exception {
        var writes = new AtomicInteger();
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor("mock.save", true),
                                (call, context) -> {
                                    writes.incrementAndGet();
                                    return CompletableFuture.completedFuture(call.arguments());
                                });
        var definition =
                definition(
                        (request, context) ->
                                context.attempt().node().iteration() == 1
                                        ? response(
                                                new AgentAction.CallTools(
                                                        List.of(
                                                                call(
                                                                        "save",
                                                                        "mock.save",
                                                                        Values.of("answer", 42)))))
                                        : response(new AgentAction.Finish(Values.of("answer", 42))),
                        registry);
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "approval", definition, AgentInput.goal("save mock answer")));
            long start = System.nanoTime();
            WaitSnapshot wait;
            while (true) {
                var current =
                        handle.waitSnapshots().values().stream()
                                .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                .findFirst();
                if (current.isPresent()) {
                    wait = current.orElseThrow();
                    break;
                }
                if (System.nanoTime() - start > Duration.ofSeconds(5).toNanos())
                    throw new IllegalStateException("Approval did not open");
                Thread.sleep(1);
            }
            if (writes.get() != 0) throw new IllegalStateException("Tool executed before approval");
            var event =
                    wait.event(
                            UUID.randomUUID(),
                            Values.copyOf(
                                    Map.of(
                                            "approved",
                                            true,
                                            "contentHash",
                                            wait.request()
                                                    .metadata()
                                                    .require("contentHash", String.class))));
            if (handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS).status()
                    != EventReceipt.Status.ACCEPTED)
                throw new IllegalStateException("Approval not accepted");
            var result = result(handle);
            if (writes.get() != 1
                    || handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS).status()
                            != EventReceipt.Status.DUPLICATE)
                throw new IllegalStateException("Approval was not consumed once");
            return result;
        }
    }
}
