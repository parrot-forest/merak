package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 宿主在原事件通道确认本轮计划；实际审批界面可以使用相同的WaitSnapshot和signal。 */
public final class AgentGraphApprovalExample {
    private AgentGraphApprovalExample() {}

    public static AgentResult run() throws Exception {
        return run(0);
    }

    public static AgentResult run(int depth) throws Exception {
        if (depth < 0 || depth > 3)
            throw new IllegalArgumentException("Expected zero to three nested plans");
        var reference = new TaskReference("example.calculate", "1");
        var taskCalls = new AtomicInteger();
        var modelCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            int remaining =
                                                    configuration.require("depth", Integer.class);
                                            if (remaining > 0)
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "nested." + remaining,
                                                                document(reference, remaining - 1),
                                                                Values.empty()));
                                            else context.setResult("answer", 42);
                                        });
        var evolution =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .build();
        var plan =
                GraphEvolutionRequest.subgraph(
                        "approved.plan", document(reference, depth), Values.empty());
        var authorization =
                new AgentGraphAuthorizationPolicy(
                        new TaskReference("example.graph.authorization", "1"),
                        Set.of("calculate"),
                        true,
                        request -> request.grantedScopes().contains("calculate"));
        var definition =
                new AgentDefinition(
                                new TaskReference("example.model", "1"),
                                (request, context) -> {
                                    AgentAction action =
                                            modelCalls.incrementAndGet() == 1
                                                    ? new AgentAction.EvolveGraph(plan)
                                                    : new AgentAction.Finish(
                                                            Values.of("answer", 42));
                                    return CompletableFuture.completedFuture(
                                            new ModelResponse(
                                                    action, new ModelResponse.Usage(2, 3, 0)));
                                },
                                Values.empty(),
                                "Return a calculation plan",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of("calculate"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .maxApprovalWait(Duration.ofSeconds(10))
                                        .build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                AgentGraphPolicy.of(evolution).withAuthorization(authorization));
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.graph.approval",
                                    definition,
                                    AgentInput.goal("calculate")));
            var approvals = new HashSet<String>();
            for (int i = 0; i <= depth; i++) {
                WaitSnapshot waiting = null;
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (waiting == null) {
                    waiting =
                            handle.waitSnapshots().values().stream()
                                    .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                    .findFirst()
                                    .orElse(null);
                    if (System.nanoTime() > until)
                        throw new IllegalStateException("Graph approval was not requested");
                    if (waiting == null) Thread.sleep(1);
                }
                if (taskCalls.get() != i)
                    throw new IllegalStateException("Graph executed before its own approval");
                String hash = waiting.request().metadata().require("contentHash", String.class);
                if (!approvals.add(hash))
                    throw new IllegalStateException("Approval was reused across plans");
                var receipt =
                        handle.signal(
                                        waiting.event(
                                                UUID.randomUUID(),
                                                Values.copyOf(
                                                        Map.of(
                                                                "approved",
                                                                true,
                                                                "contentHash",
                                                                hash))))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                if (receipt.status() != EventReceipt.Status.ACCEPTED)
                    throw new IllegalStateException("Graph approval signal was rejected");
            }
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Approved graph failed", result.cause());
            if (taskCalls.get() != depth + 1 || modelCalls.get() != 2)
                throw new IllegalStateException("Unexpected plan replay");
            return AgentResult.from(result.result());
        }
    }

    private static GraphDocument document(TaskReference reference, int depth) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "calculate",
                                                "inheritEvolution",
                                                true,
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                reference.type(),
                                                                "version",
                                                                reference.version(),
                                                                "config",
                                                                Map.of("depth", depth))))))));
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run().output());
    }
}
