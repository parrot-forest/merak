package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentGraphToolRuntimeTest {
    private static final TaskReference EXPOSED = new TaskReference("plan.tool", "1"),
            TOOL = new TaskReference("host.tool", "7");

    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(3)
                .maxToolCalls(10)
                .maxCallsPerTurn(6)
                .maxParallelTools(2)
                .maxInFlightRequests(3)
                .maxTokens(1000)
                .modelTokenReservation(20)
                .maxEstimatedCostMicros(100)
                .modelCostReservationMicros(2)
                .build();
    }

    private static ToolDescriptor tool(boolean approval) {
        return new ToolDescriptor(
                TOOL,
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"integer\"}},\"additionalProperties\":false}"),
                ConfigurationSchema.anyObject(),
                approval ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                approval ? TaskDescriptor.Recovery.NONE : TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(5),
                "lookup",
                2,
                3,
                Set.of("tool.use"),
                approval,
                CancellationCapability.CONFIRMABLE);
    }

    private static GraphEvolutionRequest chain(GraphEvolutionMode mode, int count) {
        var nodes = new ArrayList<Values>();
        for (int i = 0; i < count; i++) {
            var node = new LinkedHashMap<String, Object>();
            node.put("id", "generated." + i);
            node.put(
                    "tasks",
                    List.of(
                            Map.of(
                                    "type",
                                    EXPOSED.type(),
                                    "version",
                                    EXPOSED.version(),
                                    "config",
                                    Map.of(
                                            "arguments",
                                            i == 0 ? Map.of("value", 42 - count) : Map.of()))));
            if (i > 0)
                node.put(
                        "inputBindings",
                        Map.of(
                                "arguments",
                                Map.of(
                                        "from",
                                        "output",
                                        "node",
                                        "generated." + (i - 1),
                                        "key",
                                        "value")));
            else if (mode == GraphEvolutionMode.PATCH_SCOPE)
                node.put("dependsOn", List.of("execute"));
            nodes.add(Values.copyOf(node));
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            return GraphEvolutionRequest.patch("tool.plan", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "tool.plan",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        nodes.stream().map(Values::asMap).toList()))),
                Values.of("privateParent", "never-forward-this"),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static CompletionStage<ModelResponse> response(AgentAction action) {
        return CompletableFuture.completedStage(
                new ModelResponse(action, new ModelResponse.Usage(2, 3, 1)));
    }

    private static boolean hasAnswer(Object value) {
        if (value instanceof Map<?, ?> map) {
            if (Integer.valueOf(42).equals(map.get("value"))) return true;
            return map.values().stream().anyMatch(AgentGraphToolRuntimeTest::hasAnswer);
        }
        return value instanceof List<?> list
                && list.stream().anyMatch(AgentGraphToolRuntimeTest::hasAnswer);
    }

    private static AgentDefinition definition(
            GraphEvolutionRequest plan,
            ToolDescriptor descriptor,
            ToolClient client,
            AtomicInteger modelCalls,
            AgentLimits limits,
            ToolAuthorizationPolicy authorization) {
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                        .modes(Set.of(plan.mode()))
                        .effects(
                                Set.of(
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Effect.WRITE))
                        .build();
        return new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            if (modelCalls.incrementAndGet() == 1) {
                                var capabilities = request.graphCapabilities();
                                assertEquals(1, capabilities.require("tasks", List.class).size());
                                assertEquals(
                                        EXPOSED.type(),
                                        ((Map<?, ?>)
                                                        capabilities
                                                                .require("tasks", List.class)
                                                                .get(0))
                                                .get("type"));
                                assertFalse(capabilities.toString().contains("sessionContract"));
                                return response(new AgentAction.EvolveGraph(plan));
                            }
                            assertTrue(request.usage().toolCalls() > 0);
                            assertTrue(
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                    == AgentMessage.Source.RUNTIME)
                                            .anyMatch(
                                                    message ->
                                                            hasAnswer(message.content().asMap())));
                            return response(new AgentAction.Finish(Values.of("answer", 42)));
                        },
                        Values.empty(),
                        "fixed private instructions",
                        new ToolRegistry().register(descriptor, client),
                        Set.of(TOOL),
                        Set.of("tool.use"),
                        ConfigurationSchema.anyObject(),
                        limits,
                        authorization,
                        java.util.Optional.empty())
                .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(6),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static void approve(JobHandle handle, WaitSnapshot wait, boolean approved, String hash)
            throws Exception {
        assertEquals(
                EventReceipt.Status.ACCEPTED,
                handle.signal(
                                wait.event(
                                        UUID.randomUUID(),
                                        Values.copyOf(
                                                Map.of("approved", approved, "contentHash", hash))))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
    }

    private static AgentSessionState state(JobHandle handle, AgentDefinition definition) {
        var data = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
        return AgentSessionState.restore(
                data.require("contract", String.class),
                definition.limits(),
                definition.tools().descriptors(),
                data);
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0
                                && engine.asyncOperationStatistics().inFlight() == 0);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void allFourModesExecuteNewToolCombinationsWithActualBoundArgumentsAndTheOriginalLedger(
            GraphEvolutionMode mode) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var attempts = new ConcurrentHashMap<String, AttemptIdentity>();
        var stages = new CopyOnWriteArrayList<ToolAuthorizationRequest.Stage>();
        var definition =
                definition(
                        chain(mode, 5),
                        tool(false),
                        (call, context) -> {
                            assertTrue(
                                    Thread.currentThread()
                                            .getName()
                                            .startsWith(
                                                    merak.RuntimeTestConfiguration.workerPrefix()));
                            assertEquals(Set.of("value"), call.arguments().asMap().keySet());
                            assertEquals(
                                    37 + calls.getAndIncrement(),
                                    call.arguments().require("value", Integer.class));
                            assertNull(attempts.put(context.operationKey(), context.attempt()));
                            return CompletableFuture.completedStage(
                                    Values.of(
                                            "value",
                                            call.arguments().require("value", Integer.class) + 1));
                        },
                        models,
                        limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("authorization", "1"),
                                request -> {
                                    stages.add(request.stage());
                                    return true;
                                }));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("graph.tools", definition, AgentInput.goal("plan")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(5, calls.get());
            assertEquals(2, models.get());
            var agent = AgentResult.from(result.result());
            assertEquals(42, agent.output().require("answer", Integer.class));
            assertEquals(5, agent.usage().toolCalls());
            assertEquals(BigInteger.TEN, agent.usage().spentTokens());
            assertEquals(BigInteger.valueOf(17), agent.usage().spentEstimatedCostMicros());
            assertTrue(agent.usage().sealed());
            var state = state(handle, definition);
            assertEquals(5, state.batchKeys().size());
            assertEquals(1, new HashSet<>(state.batchTurns().values()).size());
            for (var entry : attempts.entrySet()) {
                assertEquals(handle.id(), entry.getValue().node().runId());
                assertEquals(entry.getValue(), state.intent(entry.getKey()).orElseThrow());
                assertEquals(
                        AgentSessionState.Phase.SUCCEEDED,
                        state.operation(entry.getKey()).orElseThrow().phase());
            }
            assertEquals(
                    5,
                    stages.stream()
                            .filter(stage -> stage == ToolAuthorizationRequest.Stage.DECISION)
                            .count());
            assertEquals(
                    10,
                    stages.stream()
                            .filter(stage -> stage == ToolAuthorizationRequest.Stage.BEFORE_INVOKE)
                            .count());
            released(engine);
        }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void eachWriteToolRequiresApprovalForItsFutureBoundArgumentsEvenAfterGraphApproval(
            GraphEvolutionMode mode) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var original =
                definition(
                        chain(mode, 2),
                        tool(true),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    Values.of(
                                            "value",
                                            call.arguments().require("value", Integer.class) + 1));
                        },
                        models,
                        limits(),
                        ToolAuthorizationPolicy.declaredScopes());
        var definition =
                original.withGraphPolicy(
                        original.graphPolicy()
                                .orElseThrow()
                                .withAuthorization(
                                        new AgentGraphAuthorizationPolicy(
                                                new TaskReference("plan.authorization", "1"),
                                                Set.of(),
                                                true,
                                                request -> true)));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("graph.write", definition, AgentInput.goal("plan")));
            var plan = waiting(handle);
            assertEquals(
                    "graphEvolutionApproval",
                    plan.request().metadata().require("kind", String.class));
            approve(
                    handle,
                    plan,
                    true,
                    plan.request().metadata().require("contentHash", String.class));
            var hashes = new HashSet<String>();
            for (int i = 0; i < 2; i++) {
                var wait = waiting(handle);
                var metadata = wait.request().metadata();
                assertEquals("approval", metadata.require("kind", String.class));
                assertEquals(
                        40 + i,
                        ((AgentAction.CallTools)
                                        AgentActionCodec.fromValues(
                                                AgentDocuments.object(
                                                        metadata.get("action").orElseThrow())))
                                .calls()
                                .get(0)
                                .arguments()
                                .require("value", Integer.class));
                assertEquals(i, calls.get());
                hashes.add(metadata.require("contentHash", String.class));
                eventually(
                        () ->
                                engine.runningTaskCount() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
                approve(handle, wait, true, metadata.require("contentHash", String.class));
            }
            assertTrue(handle.await().isSucceed());
            assertEquals(2, calls.get());
            assertEquals(2, models.get());
            assertEquals(2, hashes.size());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"denied", "wrongHash", "cancel", "timeout"})
    void failedToolApprovalNeverReservesOrInvokesTheSdk(String mode) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var selected =
                limits().toBuilder()
                        .maxApprovalWait(Duration.ofMillis(mode.equals("timeout") ? 500 : 5000))
                        .build();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(true),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        selected,
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("bad.approval", definition, AgentInput.goal("plan")));
            var wait = waiting(handle);
            if (mode.equals("cancel")) handle.cancel();
            else if (!mode.equals("timeout"))
                approve(
                        handle,
                        wait,
                        !mode.equals("denied"),
                        mode.equals("wrongHash")
                                ? "0".repeat(64)
                                : wait.request().metadata().require("contentHash", String.class));
            assertFalse(handle.await().isSucceed());
            assertEquals(0, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(0, state(handle, definition).usage().toolCalls());
            assertEquals(
                    BigInteger.ONE, state(handle, definition).usage().spentEstimatedCostMicros());
            released(engine);
        }
    }

    @ParameterizedTest
    @EnumSource(ToolAuthorizationRequest.Stage.class)
    void revocationAtEveryActualToolBoundaryBlocksSdkAndPreservesKnownUnsentAccounting(
            ToolAuthorizationRequest.Stage denied) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(true),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("authorization", "1"),
                                request -> request.stage() != denied));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("revoked.tool", definition, AgentInput.goal("plan")));
            if (Set.of(
                            ToolAuthorizationRequest.Stage.AFTER_APPROVAL,
                            ToolAuthorizationRequest.Stage.BEFORE_BATCH,
                            ToolAuthorizationRequest.Stage.BEFORE_INVOKE)
                    .contains(denied)) {
                var wait = waiting(handle);
                approve(
                        handle,
                        wait,
                        true,
                        wait.request().metadata().require("contentHash", String.class));
            }
            assertTrue(handle.await().isFailed());
            assertEquals(0, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(0, state(handle, definition).usage().uncertainRequests());
            assertEquals(
                    BigInteger.ZERO,
                    state(handle, definition).usage().reservedEstimatedCostMicros());
            released(engine);
        }
    }

    @Test
    void revocationAfterActualIntentCommitRefundsWithoutUnknownEffectOrAnotherModelCall()
            throws Exception {
        var checks = new AtomicInteger();
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("authorization", "1"),
                                request ->
                                        request.stage()
                                                        != ToolAuthorizationRequest.Stage
                                                                .BEFORE_INVOKE
                                                || checks.incrementAndGet() < 2));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("late.revoke", definition, AgentInput.goal("plan")));
            assertTrue(handle.await().isFailed());
            assertEquals(0, calls.get());
            assertEquals(2, checks.get());
            eventually(() -> state(handle, definition).usage().sealed());
            var saved = state(handle, definition);
            var operation =
                    saved.operations().stream()
                            .filter(op -> op.call().isPresent())
                            .findFirst()
                            .orElseThrow();
            assertEquals(AgentSessionState.Phase.CANCELLED, operation.phase());
            assertTrue(saved.intent(operation.key()).isPresent());
            assertEquals(0, saved.usage().uncertainRequests());
            assertEquals(BigInteger.ZERO, saved.usage().reservedEstimatedCostMicros());
            released(engine);
        }
    }

    @Test
    void cancellationRetainsUnknownToolFeeUntilTheLateActualResponseSettlesOnTheOriginalChannel()
            throws Exception {
        var models = new AtomicInteger();
        var pending = new CompletableFuture<Values>();
        var entered = new CountDownLatch(1);
        var key = new AtomicReference<String>();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(false),
                        (call, context) -> {
                            key.set(context.operationKey());
                            entered.countDown();
                            return pending;
                        },
                        models,
                        limits(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(AgentJobs.job("late.tool", definition, AgentInput.goal("plan")));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(
                    BigInteger.valueOf(3),
                    state(handle, definition).usage().reservedEstimatedCostMicros());
            assertEquals(1, state(handle, definition).usage().uncertainRequests());
            var nodes = handle.nodeSnapshots();
            pending.complete(Values.of("value", 42));
            eventually(
                    () ->
                            state(handle, definition)
                                            .usage()
                                            .spentEstimatedCostMicros()
                                            .equals(BigInteger.valueOf(4))
                                    && state(handle, definition).usage().uncertainRequests() == 0);
            assertEquals(
                    AgentSessionState.Phase.SUCCEEDED,
                    state(handle, definition).operation(key.get()).orElseThrow().phase());
            assertEquals(nodes, handle.nodeSnapshots());
            assertSame(result, handle.await());
            assertEquals(1, models.get());
            released(engine);
        } finally {
            pending.complete(Values.empty());
        }
    }

    @Test
    void splittingAPlanIntoManyToolNodesCannotExceedTheOriginalPerTurnLimit() throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 4),
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    Values.of(
                                            "value",
                                            call.arguments().require("value", Integer.class) + 1));
                        },
                        models,
                        limits().toBuilder().maxCallsPerTurn(3).build(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(AgentJobs.job("turn.limit", definition, AgentInput.goal("plan")));
            assertTrue(handle.await().isFailed());
            assertEquals(3, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(3, state(handle, definition).usage().toolCalls());
            assertEquals(
                    BigInteger.TEN, state(handle, definition).usage().spentEstimatedCostMicros());
            released(engine);
        }
    }

    @Test
    void costExhaustionBetweenGeneratedToolNodesStopsBeforeTheNextSdkReservation()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 2),
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(
                                    Values.of(
                                            "value",
                                            call.arguments().require("value", Integer.class) + 1));
                        },
                        models,
                        limits().toBuilder().maxEstimatedCostMicros(6).build(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("cost.exhausted", definition, AgentInput.goal("plan")));
            assertTrue(handle.await().isFailed());
            assertEquals(1, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(1, state(handle, definition).usage().toolCalls());
            assertEquals(
                    BigInteger.valueOf(4),
                    state(handle, definition).usage().spentEstimatedCostMicros());
            released(engine);
        }
    }

    @Test
    void uncertainSdkFailureKeepsTheOriginalReservationAndNeverReturnsToTheModel()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            throw new IllegalStateException("private-sdk-secret");
                        },
                        models,
                        limits(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("unknown.effect", definition, AgentInput.goal("plan")));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertFalse(result.cause().toString().contains("private-sdk-secret"));
            assertEquals(1, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(1, state(handle, definition).usage().uncertainRequests());
            assertEquals(
                    BigInteger.valueOf(3),
                    state(handle, definition).usage().reservedEstimatedCostMicros());
            eventually(
                    () ->
                            engine.activeJobCount() == 0
                                    && engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
            assertEquals(
                    1,
                    engine.asyncOperationStatistics().inFlight(),
                    "Unknown remote effect must retain the original external permit");
        }
    }

    @Test
    void expiryDuringFinalToolAuthorizationPreventsSdkAndRefundsThePreparedIntent()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var invokes = new AtomicInteger();
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(true),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        limits().toBuilder().maxApprovalWait(Duration.ofMillis(1200)).build(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("authorization", "1"),
                                request -> {
                                    if (request.stage()
                                                    == ToolAuthorizationRequest.Stage.BEFORE_INVOKE
                                            && invokes.incrementAndGet() == 2) {
                                        entered.countDown();
                                        assertTrue(release.await(5, TimeUnit.SECONDS));
                                    }
                                    return true;
                                }));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("tool.expiry", definition, AgentInput.goal("plan")));
            var wait = waiting(handle);
            try {
                approve(
                        handle,
                        wait,
                        true,
                        wait.request().metadata().require("contentHash", String.class));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var expiry =
                        java.time.Instant.parse(
                                wait.request().metadata().require("expiresAt", String.class));
                eventually(() -> !expiry.isAfter(java.time.Instant.now()));
            } finally {
                release.countDown();
            }
            assertTrue(handle.await().isFailed());
            assertEquals(0, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            var saved = state(handle, definition);
            assertEquals(0, saved.usage().uncertainRequests());
            assertEquals(BigInteger.ZERO, saved.usage().reservedEstimatedCostMicros());
            assertTrue(
                    saved.operations().stream()
                            .filter(operation -> operation.call().isPresent())
                            .allMatch(
                                    operation ->
                                            operation.phase()
                                                    == AgentSessionState.Phase.CANCELLED));
            released(engine);
        } finally {
            release.countDown();
        }
    }

    @Test
    void aSlowActualToolAuthorizerCannotBlockOwnerCancellationOrDispatchAfterCancel()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var definition =
                definition(
                        chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1),
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        limits(),
                        new ToolAuthorizationPolicy(
                                new TaskReference("authorization", "1"),
                                request -> {
                                    if (request.stage()
                                            == ToolAuthorizationRequest.Stage.BEFORE_INVOKE) {
                                        entered.countDown();
                                        boolean done = false;
                                        while (!done)
                                            try {
                                                release.await();
                                                done = true;
                                            } catch (InterruptedException ignored) {
                                            }
                                    }
                                    return true;
                                }));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "slow.tool.authorization",
                                    definition,
                                    AgentInput.goal("plan")));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .status());
                assertEquals(0, calls.get());
            } finally {
                release.countDown();
            }
            released(engine);
            assertEquals(0, calls.get());
            assertEquals(1, models.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void enablingAdaptersAlsoKeepsOrdinaryToolBatchesOnTheVersionedTurnLedgerAcrossDurableResume()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Committed model must not repeat");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        return response(
                                switch (models.incrementAndGet()) {
                                    case 1 ->
                                            new AgentAction.CallTools(
                                                    List.of(
                                                            new ToolCall(
                                                                    "ordinary",
                                                                    TOOL,
                                                                    Values.of("value", 41))));
                                    case 2 ->
                                            new AgentAction.AwaitEvent(
                                                    "resume", List.of(), Duration.ofSeconds(20));
                                    default -> new AgentAction.Finish(Values.of("answer", 42));
                                });
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                model,
                                Values.empty(),
                                "rules",
                                new ToolRegistry()
                                        .register(
                                                tool(false),
                                                (call, context) -> {
                                                    calls.incrementAndGet();
                                                    return CompletableFuture.completedStage(
                                                            Values.of("value", 42));
                                                }),
                                Set.of(TOOL),
                                Set.of("tool.use"),
                                ConfigurationSchema.anyObject(),
                                limits().toBuilder().maxTurns(4).build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
        var graphs = new GraphRegistry();
        var graph = graphs.publish("agent", "1", "host.1", AgentJobs.graph(definition), null);
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(source)) {
            UUID id;
            UUID waitId;
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(1)
                                    .maxMaterializedNodes(1)
                                    .build()
                                    .toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        AgentJobs.job(
                                                "durable.turns", graph, AgentInput.goal("plan")))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                id = handle.id();
                waitId = wait.waitId();
                assertEquals(
                        7,
                        handle.taskStateSnapshots()
                                .get(AgentSessionAccess.KEY)
                                .data()
                                .require("formatVersion", Integer.class));
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(1)
                                    .maxMaterializedNodes(1)
                                    .build()
                                    .toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(waitId, wait.waitId());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(3, models.get());
                assertEquals(1, calls.get());
                var saved = state(handle, definition);
                assertEquals(3, saved.usage().modelCalls());
                assertEquals(1, saved.usage().toolCalls());
                assertEquals(BigInteger.valueOf(6), saved.usage().spentEstimatedCostMicros());
                released(engine);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actualToolSchemaAndFixedGrantCannotBeBypassedByAValidGraphCapability(boolean missingScope)
            throws Exception {
        var calls = new AtomicInteger();
        var models = new AtomicInteger();
        var bad =
                GraphEvolutionRequest.subgraph(
                        "invalid.arguments",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(
                                                        Map.of(
                                                                "id",
                                                                "tool",
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                EXPOSED.type(),
                                                                                "version",
                                                                                "1",
                                                                                "config",
                                                                                Map.of(
                                                                                        "arguments",
                                                                                        Map.of(
                                                                                                "value",
                                                                                                "private-invalid-value"))))))))),
                        Values.empty());
        var base =
                definition(
                        missingScope ? chain(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1) : bad,
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedStage(Values.empty());
                        },
                        models,
                        limits(),
                        ToolAuthorizationPolicy.declaredScopes());
        var definition =
                missingScope
                        ? new AgentDefinition(
                                base.model(),
                                base.modelClient(),
                                base.modelConfiguration(),
                                base.systemInstructions(),
                                base.tools(),
                                base.allowedTools(),
                                Set.of(),
                                base.outputSchema(),
                                base.limits(),
                                base.authorizationPolicy(),
                                base.graphPolicy())
                        : base;
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "invalid.tool.permission",
                                    definition,
                                    AgentInput.goal("plan")));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(0, calls.get());
            assertEquals(1, models.get());
            assertFalse(result.cause().toString().contains("private-invalid-value"));
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(0, state(handle, definition).usage().toolCalls());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void independentGeneratedNodesCannotExceedAgentOrExactToolParallelLimits(boolean exactToolLimit)
            throws Exception {
        var pending = new CompletableFuture<Values>();
        var calls = new AtomicInteger();
        var models = new AtomicInteger();
        var selected =
                tool(false).toBuilder()
                        .cancellationCapability(CancellationCapability.CONFIRMABLE)
                        .build();
        var descriptor =
                exactToolLimit
                        ? new ToolDescriptor(
                                selected.reference(),
                                selected.inputSchema(),
                                selected.outputSchema(),
                                selected.effect(),
                                selected.recovery(),
                                selected.timeout(),
                                selected.category(),
                                1,
                                selected.estimatedCostReservationMicros(),
                                selected.requiredScopes(),
                                false,
                                selected.cancellationCapability())
                        : selected;
        var nodes =
                List.of(
                        Map.of(
                                "id",
                                "one",
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                EXPOSED.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("arguments", Map.of("value", 41))))),
                        Map.of(
                                "id",
                                "two",
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                EXPOSED.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("arguments", Map.of("value", 41))))));
        var plan =
                GraphEvolutionRequest.subgraph(
                        "parallel",
                        GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                        Values.empty());
        var definition =
                definition(
                        plan,
                        descriptor,
                        (call, context) -> {
                            calls.incrementAndGet();
                            context.onCancellation(context::acknowledgeCancellation);
                            return pending;
                        },
                        models,
                        limits().toBuilder().maxParallelTools(exactToolLimit ? 2 : 1).build(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("parallel.gate", definition, AgentInput.goal("plan")));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(1, calls.get());
            assertEquals(1, models.get());
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(2, state(handle, definition).usage().toolCalls());
            assertEquals(
                    BigInteger.valueOf(3),
                    state(handle, definition).usage().reservedEstimatedCostMicros());
            pending.complete(Values.of("value", 42));
            eventually(
                    () ->
                            state(handle, definition).usage().reservedEstimatedCostMicros().signum()
                                    == 0);
            assertEquals(
                    BigInteger.valueOf(4),
                    state(handle, definition).usage().spentEstimatedCostMicros());
            released(engine);
        } finally {
            pending.complete(Values.empty());
        }
    }

    @Test
    void aRuntimeGeneratedPlannerCanGenerateNewToolNodesUnderTheSameOriginalModelTurn()
            throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var planner = new TaskReference("planner", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        planner,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        chain(
                                                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                                2)));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(planner)
                        .allowNestedEvolution(true)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "new.planner",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        planner.type(),
                                                                        "version",
                                                                        "1")))))));
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                (request, context) -> {
                                    if (models.incrementAndGet() == 1)
                                        return response(
                                                new AgentAction.EvolveGraph(
                                                        GraphEvolutionRequest.subgraph(
                                                                "root", document, Values.empty())));
                                    assertTrue(
                                            request.context().stream()
                                                    .filter(
                                                            message ->
                                                                    message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME)
                                                    .anyMatch(
                                                            message ->
                                                                    hasAnswer(
                                                                            message.content()
                                                                                    .asMap())));
                                    return response(
                                            new AgentAction.Finish(Values.of("answer", 42)));
                                },
                                Values.empty(),
                                "rules",
                                new ToolRegistry()
                                        .register(
                                                tool(false),
                                                (call, context) -> {
                                                    calls.incrementAndGet();
                                                    return CompletableFuture.completedStage(
                                                            Values.of(
                                                                    "value",
                                                                    call.arguments()
                                                                                    .require(
                                                                                            "value",
                                                                                            Integer
                                                                                                    .class)
                                                                            + 1));
                                                }),
                                Set.of(TOOL),
                                Set.of("tool.use"),
                                ConfigurationSchema.anyObject(),
                                limits(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("nested.tools", definition, AgentInput.goal("plan")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(2, calls.get());
            assertEquals(2, models.get());
            var state = state(handle, definition);
            assertEquals(1, new HashSet<>(state.batchTurns().values()).size());
            assertEquals(2, state.usage().toolCalls());
            assertEquals(BigInteger.valueOf(8), state.usage().spentEstimatedCostMicros());
            released(engine);
        }
    }

    @Test
    void
            retryingThePublicCompositionCannotResendAnUnknownToolOperationThroughNewPrivateAttemptPaths()
                    throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var node =
                Map.of(
                        "id",
                        "retry.tool",
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        EXPOSED.type(),
                                        "version",
                                        "1",
                                        "config",
                                        Map.of("arguments", Map.of("value", 41)))),
                        "executionPolicy",
                        Map.of("retry", Map.of("maxAttempts", 2, "retryOn", List.of("FAILURE"))));
        var plan =
                GraphEvolutionRequest.subgraph(
                        "retry.plan",
                        GraphDocument.of(
                                Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node)))),
                        Values.empty());
        var definition =
                definition(
                        plan,
                        tool(false),
                        (call, context) -> {
                            calls.incrementAndGet();
                            throw new IllegalStateException("unknown remote effect");
                        },
                        models,
                        limits(),
                        ToolAuthorizationPolicy.declaredScopes());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "stable.tool.retry", definition, AgentInput.goal("plan")));
            assertTrue(handle.await().isFailed());
            assertEquals(
                    2,
                    handle.nodeSnapshots().values().stream()
                            .filter(snapshot -> snapshot.identity().nodeId().equals("retry.tool"))
                            .findFirst()
                            .orElseThrow()
                            .attemptsStarted());
            assertEquals(
                    1,
                    calls.get(),
                    "A new private path must not authorize resending an unknown remote operation");
            eventually(() -> state(handle, definition).usage().sealed());
            assertEquals(1, state(handle, definition).usage().toolCalls());
            assertEquals(
                    BigInteger.ONE, state(handle, definition).usage().spentEstimatedCostMicros());
            assertEquals(
                    BigInteger.valueOf(3),
                    state(handle, definition).usage().reservedEstimatedCostMicros());
            assertEquals(1, state(handle, definition).usage().uncertainRequests());
            eventually(
                    () ->
                            engine.activeJobCount() == 0
                                    && engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
        }
    }
}
