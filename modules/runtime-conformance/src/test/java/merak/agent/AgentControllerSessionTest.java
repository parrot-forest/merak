package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

/** 从实际AgentJobs运行读取原owner会话，校验SDK与账本的对应关系。 */
@Timeout(25)
class AgentControllerSessionTest {
    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(12)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .maxParallelTools(2)
                .maxInFlightRequests(2)
                .maxTokens(1000)
                .maxEstimatedCostMicros(1000)
                .modelTokenReservation(20)
                .modelCostReservationMicros(5)
                .modelTimeout(Duration.ofSeconds(10))
                .build();
    }

    private static ToolDescriptor tool() {
        return new ToolDescriptor(
                new TaskReference("search", "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(10),
                "search",
                2,
                2,
                Set.of(),
                false,
                merak.agent.CancellationCapability.REQUEST_ONLY);
    }

    private static ToolCall call(String id) {
        return new ToolCall(id, tool().reference(), Values.of("query", id));
    }

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedStage(
                new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
    }

    private static AgentDefinition definition(ModelClient model, ToolRegistry tools) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                model,
                Values.empty(),
                "fixed rules",
                tools,
                tools.descriptors().stream()
                        .map(ToolDescriptor::reference)
                        .collect(java.util.stream.Collectors.toSet()),
                Set.of(),
                ConfigurationSchema.anyObject(),
                limits(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static AgentSessionState state(JobHandle handle, AgentDefinition definition) {
        var data = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
        return AgentSessionState.restore(
                data.require("contract", String.class),
                definition.limits(),
                definition.tools().descriptors(),
                data);
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void worker() {
        assertTrue(
                Thread.currentThread()
                        .getName()
                        .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
    }

    @Test
    void actualParallelToolSdkKeysAndAttemptsMatchPersistedBatchSlotsAndUsage() throws Exception {
        var attempts = new ConcurrentHashMap<String, AttemptIdentity>();
        var models = new AtomicInteger();
        var tools =
                new ToolRegistry()
                        .register(
                                tool(),
                                (call, context) -> {
                                    worker();
                                    assertNull(
                                            attempts.put(
                                                    context.operationKey(), context.attempt()));
                                    return CompletableFuture.completedStage(
                                            Values.of("answer", 42));
                                });
        var definition =
                definition(
                        (request, context) -> {
                            worker();
                            assertNull(attempts.put(context.operationKey(), context.attempt()));
                            return models.incrementAndGet() == 1
                                    ? response(
                                            new AgentAction.CallTools(
                                                    List.of(call("one"), call("two"))))
                                    : response(new AgentAction.Finish(Values.of("answer", 42)));
                        },
                        tools);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(AgentJobs.job("session", definition, AgentInput.goal("query")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var saved = state(handle, definition);
            assertEquals(4, attempts.size());
            for (var entry : attempts.entrySet()) {
                var operation = saved.operation(entry.getKey()).orElseThrow();
                assertEquals(AgentSessionState.Phase.SUCCEEDED, operation.phase());
                assertEquals(entry.getValue(), saved.intent(entry.getKey()).orElseThrow());
                if (operation.call().isPresent()) assertTrue(entry.getKey().startsWith("tool."));
                else
                    assertEquals(
                            AgentCallContext.operationKey(entry.getValue().node()), entry.getKey());
            }
            assertEquals(2, saved.usage().modelCalls());
            assertEquals(2, saved.usage().toolCalls());
            assertEquals(BigInteger.TEN, saved.usage().spentTokens());
            assertEquals(BigInteger.valueOf(6), saved.usage().spentEstimatedCostMicros());
            assertTrue(saved.usage().sealed());
            assertEquals(AgentResult.from(result.result()).usage(), saved.usage());
            assertEquals(saved.usage(), AgentEvent.latestUsage(handle).orElseThrow());
        }
    }

    @Test
    void canceledActualAgentAutomaticallyCommitsLateActualUsageWithoutChangingResult()
            throws Exception {
        var pending = new CompletableFuture<ModelResponse>();
        var entered = new CountDownLatch(1);
        var key = new AtomicReference<String>();
        var definition =
                definition(
                        (request, context) -> {
                            key.set(context.operationKey());
                            entered.countDown();
                            return pending;
                        },
                        new ToolRegistry());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(AgentJobs.job("late", definition, AgentInput.goal("query")));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
            var nodes = handle.nodeSnapshots();
            var history = handle.events();
            pending.complete(
                    new ModelResponse(
                            new AgentAction.Finish(Values.of("answer", 42)),
                            new ModelResponse.Usage(7, 4, 3)));
            eventually(
                    () ->
                            state(handle, definition)
                                            .usage()
                                            .spentTokens()
                                            .equals(BigInteger.valueOf(11))
                                    && AgentEvent.latestUsage(handle)
                                                    .orElseThrow()
                                                    .inFlightRequests()
                                            == 0);
            assertEquals(
                    AgentSessionState.Phase.SUCCEEDED,
                    state(handle, definition).operation(key.get()).orElseThrow().phase());
            assertTrue(state(handle, definition).usage().sealed());
            assertEquals(0, state(handle, definition).usage().uncertainRequests());
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(history, handle.events());
            assertSame(result, handle.await());
        }
    }

    @Test
    void modelCategoryRejectionDoesNotCreateAReservationOrInvokeSdk() throws Exception {
        var busy = new CompletableFuture<TaskOutcome>();
        var started = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .asyncCategoryLimits(Map.of("model", 1))
                                .build())) {
            var blocker =
                    engine.submit(
                            MerakJob.of(
                                    "busy",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "busy",
                                                    List.of(),
                                                    () ->
                                                            new AsyncTask() {
                                                                @Override
                                                                public String operationCategory() {
                                                                    return "model";
                                                                }

                                                                @Override
                                                                public CompletionStage<TaskOutcome>
                                                                        executeAsync(
                                                                                AsyncTaskContext
                                                                                        context) {
                                                                    started.countDown();
                                                                    return busy;
                                                                }
                                                            })
                                            .build()));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var definition =
                    definition(
                            (request, context) -> {
                                calls.incrementAndGet();
                                return response(new AgentAction.Finish(Values.empty()));
                            },
                            new ToolRegistry());
            var handle =
                    engine.submit(AgentJobs.job("rejected", definition, AgentInput.goal("query")));
            assertInstanceOf(RejectedExecutionException.class, handle.await().cause());
            eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
            var saved = state(handle, definition);
            assertEquals(0, calls.get());
            assertEquals(0, saved.usage().modelCalls());
            assertEquals(BigInteger.ZERO, saved.usage().reservedTokens());
            assertEquals(0, saved.usage().uncertainRequests());
            busy.complete(TaskOutcome.empty());
            assertTrue(blocker.await().isSucceed());
        } finally {
            busy.complete(TaskOutcome.empty());
        }
    }

    @Test
    void revocationAfterIntentCommitRefundsKnownUnsentToolInsteadOfChargingUnknownUsage()
            throws Exception {
        var checks = new AtomicInteger();
        var calls = new AtomicInteger();
        var tools =
                new ToolRegistry()
                        .register(
                                tool(),
                                (call, context) -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedStage(Values.empty());
                                });
        var original =
                definition(
                        (request, context) ->
                                response(new AgentAction.CallTools(List.of(call("one")))),
                        tools);
        var definition =
                new AgentDefinition(
                        original.model(),
                        original.modelClient(),
                        original.modelConfiguration(),
                        original.systemInstructions(),
                        original.tools(),
                        original.allowedTools(),
                        original.grantedScopes(),
                        original.outputSchema(),
                        original.limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("auth", "1"),
                                request ->
                                        request.stage()
                                                        != ToolAuthorizationRequest.Stage
                                                                .BEFORE_INVOKE
                                                || checks.incrementAndGet() == 1),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "revoked_after_intent", definition, AgentInput.goal("query")));
            assertFalse(handle.await().isSucceed());
            eventually(() -> AgentEvent.latestUsage(handle).orElseThrow().sealed());
            var saved = state(handle, definition);
            assertEquals(0, calls.get());
            assertEquals(2, checks.get());
            assertEquals(1, saved.usage().toolCalls());
            assertEquals(0, saved.usage().uncertainRequests());
            assertEquals(BigInteger.ONE, saved.usage().spentEstimatedCostMicros());
            assertEquals(BigInteger.ZERO, saved.usage().reservedEstimatedCostMicros());
            var data = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
            for (var raw : data.require("operations", List.class)) {
                var row = AgentDocuments.object(raw);
                if (row.require("key", String.class).startsWith("tool.")) {
                    assertEquals("CANCELLED", row.require("phase", String.class));
                    assertTrue(saved.intent(row.require("key", String.class)).isPresent());
                }
            }
        }
    }

    @Test
    void canceledWorkerAfterIntentBeforeSdkRefundsEvenAfterRunHasEnded() throws Exception {
        var checked = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var original =
                definition(
                        (request, context) ->
                                response(new AgentAction.CallTools(List.of(call("one")))),
                        new ToolRegistry()
                                .register(
                                        tool(),
                                        (call, context) -> {
                                            calls.incrementAndGet();
                                            return null;
                                        }));
        var definition =
                new AgentDefinition(
                        original.model(),
                        original.modelClient(),
                        original.modelConfiguration(),
                        original.systemInstructions(),
                        original.tools(),
                        original.allowedTools(),
                        original.grantedScopes(),
                        original.outputSchema(),
                        original.limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("auth", "1"),
                                request -> {
                                    if (request.stage()
                                                    == ToolAuthorizationRequest.Stage.BEFORE_INVOKE
                                            && checked.incrementAndGet() == 2) {
                                        entered.countDown();
                                        boolean done = false;
                                        while (!done)
                                            try {
                                                done = release.await(8, TimeUnit.SECONDS);
                                            } catch (InterruptedException ignored) {
                                            }
                                    }
                                    return true;
                                }),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            try {
                var handle =
                        engine.submit(
                                AgentJobs.job(
                                        "cancel_before_sdk", definition, AgentInput.goal("query")));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                eventually(
                        () ->
                                AgentEvent.latestUsage(handle).orElseThrow().sealed()
                                        && state(handle, definition)
                                                        .usage()
                                                        .reservedEstimatedCostMicros()
                                                        .signum()
                                                == 0);
                assertEquals(0, calls.get());
                assertEquals(0, state(handle, definition).usage().uncertainRequests());
                assertEquals(
                        BigInteger.ONE,
                        state(handle, definition).usage().spentEstimatedCostMicros());
            } finally {
                release.countDown();
            }
            eventually(
                    () ->
                            engine.runningTaskCount() == 0
                                    && engine.asyncOperationStatistics().inFlight() == 0);
            assertEquals(0, calls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void settledSdkChannelsAreReclaimedAcrossMoreTurnsThanChannelCapacity() throws Exception {
        var calls = new AtomicInteger();
        var definition =
                definition(
                        (request, context) ->
                                response(
                                        calls.incrementAndGet() == 10
                                                ? new AgentAction.Finish(Values.of("answer", 42))
                                                : new AgentAction.Continue(Values.empty())),
                        new ToolRegistry());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().eventHistoryCapacity(8).build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("channel_reuse", definition, AgentInput.goal("query")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(10, calls.get());
            assertEquals(10, state(handle, definition).usage().modelCalls());
            assertEquals(BigInteger.valueOf(50), state(handle, definition).usage().spentTokens());
        }
    }

    @Test
    void onePublishedAgentGraphKeepsConcurrentRunDiagnosticsAndLateUsageSeparate()
            throws Exception {
        var requests = new ConcurrentHashMap<UUID, CompletableFuture<ModelResponse>>();
        var goals = ConcurrentHashMap.<String>newKeySet();
        var definition =
                definition(
                        (request, context) -> {
                            goals.add(request.goal());
                            var pending = new CompletableFuture<ModelResponse>();
                            requests.put(context.attempt().node().runId(), pending);
                            return pending;
                        },
                        new ToolRegistry());
        var graph = PublishedGraph.prepare("agent", "1", "handlers.1", AgentJobs.graph(definition));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(2).build())) {
            var one = engine.submit(AgentJobs.job("shared_agent", graph, AgentInput.goal("one")));
            var two = engine.submit(AgentJobs.job("shared_agent", graph, AgentInput.goal("two")));
            eventually(() -> requests.size() == 2);
            assertTrue(one.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, one.await().status());
            eventually(() -> AgentEvent.latestUsage(one).orElseThrow().sealed());
            assertFalse(AgentEvent.latestUsage(two).orElseThrow().sealed());
            requests.get(two.id())
                    .complete(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.of("answer", 42)),
                                    new ModelResponse.Usage(2, 3, 1)));
            assertTrue(two.await().isSucceed());
            requests.get(one.id())
                    .complete(
                            new ModelResponse(
                                    new AgentAction.Finish(Values.empty()),
                                    new ModelResponse.Usage(7, 4, 3)));
            eventually(
                    () ->
                            AgentEvent.latestUsage(one)
                                    .orElseThrow()
                                    .spentTokens()
                                    .equals(BigInteger.valueOf(11)));
            assertEquals(
                    BigInteger.valueOf(5), AgentEvent.latestUsage(two).orElseThrow().spentTokens());
            assertEquals(
                    BigInteger.valueOf(3),
                    AgentEvent.latestUsage(one).orElseThrow().spentEstimatedCostMicros());
            assertEquals(state(one, definition).usage(), AgentEvent.latestUsage(one).orElseThrow());
            assertEquals(state(two, definition).usage(), AgentEvent.latestUsage(two).orElseThrow());
            assertEquals(Set.of("one", "two"), goals);
            assertEquals(one.graphReference(), two.graphReference());
        }
    }

    @Test
    void everyAgentControlNodeHasAnExactBindingAndNoneModelIsNotSilentlyUpgraded() {
        var definition =
                definition(
                        (request, context) -> {
                            throw new AssertionError("Graph preparation must not call SDK");
                        },
                        new ToolRegistry());
        var graph = AgentJobs.graph(definition);
        var pending = new ArrayDeque<ActorAgentGraph>();
        pending.add(graph);
        while (!pending.isEmpty()) {
            var current = pending.remove();
            for (var node : current.plan().nodes().values())
                for (var task : node.taskBindings())
                    assertEquals(GraphPlan.BindingKind.VERSIONED, task.binding());
            current.nodes()
                    .values()
                    .forEach(
                            node -> {
                                node.loops().values().forEach(loop -> pending.add(loop.graph()));
                                node.fanOuts()
                                        .values()
                                        .forEach(fanout -> pending.add(fanout.graph()));
                            });
        }
        var body = graph.nodes().get("agent.loop").loops().get("agent.rounds").graph();
        var model = body.plan().nodes().get("model").taskBindings().get(0);
        assertEquals(TaskDescriptor.Effect.WRITE, model.effect());
        assertEquals(TaskDescriptor.Recovery.NONE, model.recovery());
        assertNull(
                AgentJobs.job("agent", definition, AgentInput.goal("query")).getGraphGenerator());
    }

    @Test
    void goalAndInitialContextLiveInParametersWithoutChangingGraphIdentityOrExposingThemInPlan()
            throws Exception {
        var definition =
                definition(
                        (request, context) ->
                                response(new AgentAction.Finish(Values.of("goal", request.goal()))),
                        new ToolRegistry());
        var first =
                AgentJobs.job(
                        "one",
                        definition,
                        new AgentInput(
                                "private_goal_one",
                                List.of(
                                        new AgentMessage(
                                                AgentMessage.Source.RETRIEVAL,
                                                Values.of("data", "private_document")))));
        var second = AgentJobs.job("two", definition, AgentInput.goal("private_goal_two"));
        assertEquals(first.graph().plan().toJson(), second.graph().plan().toJson());
        assertFalse(first.graph().plan().toJson().contains("private_goal"));
        assertFalse(first.graph().plan().toJson().contains("private_document"));
        assertEquals(
                "private_goal_one",
                AgentInput.fromValues(
                                AgentDocuments.object(
                                        first.parameters().get("agentInput").orElseThrow()))
                        .goal());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    "private_goal_one",
                    AgentResult.from(engine.submit(first).await().result())
                            .output()
                            .require("goal", String.class));
            assertEquals(
                    "private_goal_two",
                    AgentResult.from(engine.submit(second).await().result())
                            .output()
                            .require("goal", String.class));
        }
    }
}
