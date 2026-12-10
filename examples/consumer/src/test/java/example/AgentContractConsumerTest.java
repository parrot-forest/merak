package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class AgentContractConsumerTest {
    private static ToolDescriptor tool(boolean approval) {
        return new ToolDescriptor(
                new TaskReference("lookup", "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(3),
                "lookup",
                1,
                0,
                Set.of("read"),
                approval,
                CancellationCapability.REQUEST_ONLY);
    }

    private static AgentDefinition definition(
            ToolRegistry registry, ToolAuthorizationPolicy policy) {
        return new AgentDefinition(
                new TaskReference("local-model", "1"),
                (request, context) ->
                        CompletableFuture.completedFuture(
                                new ModelResponse(
                                        context.attempt().node().iteration() == 1
                                                ? new AgentAction.CallTools(
                                                        List.of(
                                                                new ToolCall(
                                                                        "lookup.1",
                                                                        new TaskReference(
                                                                                "lookup", "1"),
                                                                        Values.of(
                                                                                "query",
                                                                                "private_query"))))
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(1, 1, 0))),
                Values.empty(),
                "private_rules",
                registry,
                Set.of(new TaskReference("lookup", "1")),
                Set.of("read"),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                policy,
                java.util.Optional.empty());
    }

    private static void eventually(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @Test
    void realJarExportsAgentEventsDiagnosticsAndDeclaredCancellationCapability() throws Exception {
        assertTrue(AgentEvent.class.getResource("AgentEvent.class").toString().startsWith("jar:"));
        var registry =
                new ToolRegistry()
                        .register(
                                tool(false),
                                (call, context) -> {
                                    assertEquals(
                                            CancellationCapability.REQUEST_ONLY,
                                            context.cancellationCapability());
                                    return CompletableFuture.completedFuture(
                                            Values.of("result", "private_document"));
                                });
        var checked = new CopyOnWriteArrayList<ToolAuthorizationRequest.Stage>();
        var policy =
                new ToolAuthorizationPolicy(
                        new TaskReference("host.authorization", "2"),
                        request -> {
                            checked.add(request.stage());
                            return true;
                        });
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder().eventHistoryCapacity(1024).build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "jar_agent_contract",
                                    definition(registry, policy),
                                    AgentInput.goal("private_goal")));
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            var events =
                    handle.events().events().stream()
                            .map(AgentEvent::from)
                            .flatMap(Optional::stream)
                            .toList();
            for (var type :
                    List.of(
                            AgentEvent.Type.MODEL_REQUESTED,
                            AgentEvent.Type.MODEL_COMPLETED,
                            AgentEvent.Type.TOOL_REQUESTED,
                            AgentEvent.Type.TOOL_COMPLETED,
                            AgentEvent.Type.BUDGET_CHANGED,
                            AgentEvent.Type.TERMINATED))
                assertTrue(
                        events.stream().anyMatch(event -> event.type() == type), type.toString());
            assertEquals(
                    AgentResult.from(result.result()).usage(),
                    AgentEvent.latestUsage(handle).orElseThrow());
            for (String secret :
                    List.of("private_query", "private_rules", "private_document", "private_goal"))
                assertFalse(events.toString().contains(secret));
            assertEquals(
                    List.of(
                            ToolAuthorizationRequest.Stage.DECISION,
                            ToolAuthorizationRequest.Stage.BEFORE_BATCH,
                            ToolAuthorizationRequest.Stage.BEFORE_INVOKE,
                            ToolAuthorizationRequest.Stage.BEFORE_INVOKE),
                    checked);
        }
    }

    @Test
    void realJarAgentCommitsSdkIntentAndAutomaticallyAccountsLateResponse() throws Exception {
        assertTrue(
                PreparedAsyncTask.class
                        .getResource("PreparedAsyncTask.class")
                        .toString()
                        .startsWith("jar:"));
        var response = new CompletableFuture<ModelResponse>();
        var started = new CountDownLatch(1);
        var key = new AtomicReference<String>();
        var attempt = new AtomicReference<AttemptIdentity>();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            assertTrue(
                                    Thread.currentThread().getName().startsWith("merak-worker-"));
                            key.set(context.operationKey());
                            attempt.set(context.attempt());
                            started.countDown();
                            return response;
                        },
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(1).build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("jar_session", definition, AgentInput.goal("query")));
            assertTrue(started.await(4, TimeUnit.SECONDS));
            var session = handle.taskStateSnapshots().get("merak.agent.session.v1").data();
            var intents = session.require("intents", Map.class);
            var intent = (Map<?, ?>) intents.get(key.get());
            assertEquals(attempt.get().id().toString(), intent.get("id"));
            assertEquals(attempt.get().node().runId().toString(), intent.get("run"));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            response.complete(
                    new ModelResponse(
                            new AgentAction.Finish(Values.of("answer", 42)),
                            new ModelResponse.Usage(7, 4, 3)));
            eventually(
                    () ->
                            AgentEvent.latestUsage(handle)
                                    .orElseThrow()
                                    .spentTokens()
                                    .equals(java.math.BigInteger.valueOf(11)));
            var saved = handle.taskStateSnapshots().get("merak.agent.session.v1").data();
            var operations = saved.require("operations", List.class);
            assertEquals(1, operations.size());
            assertEquals("SUCCEEDED", ((Map<?, ?>) operations.get(0)).get("phase"));
            assertTrue(AgentEvent.latestUsage(handle).orElseThrow().sealed());
            assertSame(result, handle.await());
        }
    }

    @Test
    void realJarRechecksRevokedAuthorizationAfterApprovalBeforeStartingTool() throws Exception {
        var allowed = new AtomicBoolean(true);
        var calls = new AtomicInteger();
        var registry =
                new ToolRegistry()
                        .register(
                                tool(true),
                                (call, context) -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(Values.empty());
                                });
        var policy =
                new ToolAuthorizationPolicy(
                        new TaskReference("host.authorization", "2"), request -> allowed.get());
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder().eventHistoryCapacity(1024).build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "jar_revocation",
                                    definition(registry, policy),
                                    AgentInput.goal("query")));
            eventually(() -> !handle.waitSnapshots().isEmpty());
            var wait = handle.waitSnapshots().values().iterator().next();
            allowed.set(false);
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
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(event).toCompletableFuture().get(4, TimeUnit.SECONDS).status());
            assertFalse(handle.await().isSucceed());
            assertEquals(0, calls.get());
            eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
            assertEquals(0, AgentEvent.latestUsage(handle).orElseThrow().toolCalls());
            assertTrue(
                    handle.events().events().stream()
                            .map(AgentEvent::from)
                            .flatMap(Optional::stream)
                            .anyMatch(value -> value.type() == AgentEvent.Type.TERMINATED));
        }
    }

    @Test
    void realJarReusesOnePublishedAgentVersionForDifferentInputsAndRunDiagnostics()
            throws Exception {
        assertTrue(AgentJobs.class.getResource("AgentJobs.class").toString().startsWith("jar:"));
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(
                                                        Values.of("goal", request.goal())),
                                                new ModelResponse.Usage(1, 1, 0))),
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var published =
                PublishedGraph.prepare("agent", "1", "handlers.1", AgentJobs.graph(definition));
        try (var engine = MerakEngine.createAndStart()) {
            var one =
                    engine.submit(
                            AgentJobs.job("one", published, AgentInput.goal("private_goal_one")));
            var two =
                    engine.submit(
                            AgentJobs.job("two", published, AgentInput.goal("private_goal_two")));
            assertEquals(
                    "private_goal_one",
                    AgentResult.from(one.await().result()).output().require("goal", String.class));
            assertEquals(
                    "private_goal_two",
                    AgentResult.from(two.await().result()).output().require("goal", String.class));
            assertEquals(one.graphReference(), two.graphReference());
            assertFalse(one.plan().orElseThrow().toJson().contains("private_goal"));
            assertEquals(1, AgentEvent.latestUsage(one).orElseThrow().modelCalls());
            assertEquals(1, AgentEvent.latestUsage(two).orElseThrow().modelCalls());
            assertEquals(
                    AgentInput.goal("round_trip"),
                    AgentInput.fromValues(AgentInput.goal("round_trip").toValues()));
        }
    }

    @Test
    void exactPublishedAgentDoesNotAcquireDurableEligibilityWithoutRealModelRecovery()
            throws Exception {
        var calls = new AtomicInteger();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            calls.incrementAndGet();
                            throw new AssertionError("Not admitted");
                        },
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var graphs = new GraphRegistry();
        var graph = graphs.publish("agent", "1", "handlers.1", AgentJobs.graph(definition), null);
        var data = new org.h2.jdbcx.JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new merak.store.JdbcRunStore(data);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().build().toBuilder()
                                        .extensions(new merak.ExtensionRegistry())
                                        .durability(
                                                merak.store.DurabilityOptions.using(store, graphs))
                                        .build())) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.submitDurable(
                                                    AgentJobs.job(
                                                            "agent",
                                                            graph,
                                                            AgentInput.goal("query")))
                                            .toCompletableFuture()
                                            .get(4, TimeUnit.SECONDS));
            assertInstanceOf(DurabilityException.class, failure.getCause());
            assertEquals(
                    DurabilityException.Reason.PREFLIGHT,
                    ((DurabilityException) failure.getCause()).reason());
            assertEquals(0, calls.get());
        }
    }
}
