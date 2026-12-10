package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class NamedAgentGraphTest {
    private static AgentDefinition definition(String name, ModelClient client) {
        return new AgentDefinition(
                new TaskReference(name, "1"),
                client,
                Values.empty(),
                "rules",
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static FanOutDefinition child(AgentDefinition definition, String session, String name) {
        return new FanOutDefinition(
                name,
                AgentJobs.graph(definition, session)
                        .withOutputMapping(
                                Map.of(
                                        "agent",
                                        ValueBinding.required(
                                                ValueReference.result("agent.result", "agent")))),
                new FanOutLimits(1, 2, 12, 1, 65536, 65536),
                FanOutDefinition.FailurePolicy.FAIL_FAST,
                FanOutDefinition.ResultMode.SINGLE_CHILD);
    }

    private static void launch(MerakTaskContext context, FanOutDefinition child, String goal) {
        context.requestFanOut(
                new FanOutRequest(
                        child.name(),
                        List.of(
                                new FanOutItem(
                                        "agent",
                                        Values.of(
                                                "agentInput",
                                                AgentInput.goal(goal).toValues().asMap())))));
    }

    @Test
    void parallelDifferentAgentsAndSameDefinitionInvocationsHaveIndependentStateAndUsage()
            throws Exception {
        var entered = new CountDownLatch(2);
        var replies = new ConcurrentHashMap<String, CompletableFuture<ModelResponse>>();
        var model =
                definition(
                        "shared-model",
                        (request, context) -> {
                            var future = new CompletableFuture<ModelResponse>();
                            replies.put(request.goal(), future);
                            entered.countDown();
                            return future;
                        });
        var one = child(model, "one", "first");
        var two = child(model, "two", "second");
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "one",
                                List.of(),
                                one,
                                () -> context -> launch(context, one, "alpha"))
                        .fanOutNode(
                                "two",
                                List.of(),
                                two,
                                () -> context -> launch(context, two, "beta"))
                        .node(
                                "done",
                                List.of("one", "two"),
                                () ->
                                        context -> {
                                            context.setResult(
                                                    "first",
                                                    AgentResult.from(context.input("one"))
                                                            .output()
                                                            .require("goal", String.class));
                                            context.setResult(
                                                    "second",
                                                    AgentResult.from(context.input("two"))
                                                            .output()
                                                            .require("goal", String.class));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("named.parallel", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            replies.get("alpha")
                    .complete(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.of("goal", "alpha")),
                                    new ModelResponse.Usage(3, 2, 0)));
            replies.get("beta")
                    .complete(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.of("goal", "beta")),
                                    new ModelResponse.Usage(7, 4, 0)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals("alpha", result.result().require("first", String.class));
            assertEquals("beta", result.result().require("second", String.class));
            assertEquals(
                    5,
                    AgentEvent.latestUsage(handle, "one")
                            .orElseThrow()
                            .spentTokens()
                            .intValueExact());
            assertEquals(
                    11,
                    AgentEvent.latestUsage(handle, "two")
                            .orElseThrow()
                            .spentTokens()
                            .intValueExact());
            assertTrue(AgentEvent.latestUsage(handle).isEmpty());
            assertTrue(
                    handle.taskStateSnapshots()
                            .keySet()
                            .containsAll(
                                    Set.of(
                                            "merak.agent.session.v1.one",
                                            "merak.agent.session.v1.two")));
        }
    }

    @Test
    void reusingSessionNameInTheSameRunFailsBeforeASecondModelInvocation() throws Exception {
        var calls = new AtomicInteger();
        var definition =
                definition(
                        "model",
                        (request, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.empty()),
                                            new ModelResponse.Usage(1, 1, 0)));
                        });
        var first = child(definition, "same", "first");
        var second = child(definition, "same", "second");
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "first",
                                List.of(),
                                first,
                                () -> context -> launch(context, first, "one"))
                        .fanOutNode(
                                "second",
                                List.of("first"),
                                second,
                                () -> context -> launch(context, second, "two"))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("duplicate", graph)).await();
            assertFalse(result.isSucceed());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void cancellationSettlesLateUsageInEachOriginalNamedLedger() throws Exception {
        var entered = new CountDownLatch(1);
        var response = new CompletableFuture<ModelResponse>();
        var child =
                child(
                        definition(
                                "model",
                                (request, context) -> {
                                    entered.countDown();
                                    return response;
                                }),
                        "late",
                        "work");
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "work",
                                List.of(),
                                child,
                                () -> context -> launch(context, child, "goal"))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("late", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            response.complete(
                    new ModelResponse(
                            new AgentAction.Finish(Values.of("value", 42)),
                            new ModelResponse.Usage(7, 4, 3)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (AgentEvent.latestUsage(handle, "late")
                            .orElseThrow()
                            .spentTokens()
                            .intValueExact()
                    != 11) {
                if (System.nanoTime() > until) fail("Late usage missing");
                Thread.sleep(2);
            }
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(AgentEvent.latestUsage(handle, "late").orElseThrow().sealed());
        }
    }

    @Test
    void namedGraphDoesNotClaimPersistentRecoveryAndRejectsInvalidNames() {
        var definition =
                definition(
                        "model",
                        (request, context) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.empty()),
                                                new ModelResponse.Usage(1, 1, 0))));
        for (String name : List.of("", "../escape", "x".repeat(65)))
            assertThrows(IllegalArgumentException.class, () -> AgentJobs.graph(definition, name));
        var graph = AgentJobs.graph(definition, "named");
        var initializer = (TaskBinding) graph.nodes().get("agent.loop").pipeline().get(0);
        assertEquals(TaskDescriptor.Recovery.NONE, initializer.descriptor().recovery());
    }
}
