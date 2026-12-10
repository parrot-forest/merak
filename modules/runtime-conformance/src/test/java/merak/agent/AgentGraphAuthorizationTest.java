package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class AgentGraphAuthorizationTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1"),
            AUTH = new TaskReference("host.graph.authorization", "1");
    private static final Set<String> SCOPES = Set.of("graph.execute");

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode) {
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "work",
                                "tasks",
                                List.of(Map.of("type", UNIT.type(), "version", UNIT.version()))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            return GraphEvolutionRequest.patch(
                    "model.plan", 0, GraphPatch.builder().addNode(node).build());
        return new GraphEvolutionRequest(
                "model.plan",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node.asMap())))),
                Values.of("argument", "private-payload-marker"),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static AgentDefinition definition(
            GraphEvolutionMode mode,
            AtomicInteger modelCalls,
            AtomicInteger factories,
            boolean approval,
            AgentGraphAuthorizationPolicy.Authorizer authorizer,
            AgentLimits limits,
            Set<String> granted) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        return new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            AgentAction action =
                                    modelCalls.incrementAndGet() == 1
                                            ? new AgentAction.EvolveGraph(plan(mode))
                                            : new AgentAction.Finish(Values.of("answer", 42));
                            return CompletableFuture.completedFuture(
                                    new ModelResponse(action, new ModelResponse.Usage(2, 3, 0)));
                        },
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        granted,
                        ConfigurationSchema.anyObject(),
                        limits,
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty())
                .withGraphPolicy(
                        AgentGraphPolicy.of(policy)
                                .withAuthorization(
                                        new AgentGraphAuthorizationPolicy(
                                                AUTH, SCOPES, approval, authorizer)));
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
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
        var receipt =
                handle.signal(
                                wait.event(
                                        UUID.randomUUID(),
                                        Values.copyOf(
                                                Map.of("approved", approved, "contentHash", hash))))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(EventReceipt.Status.ACCEPTED, receipt.status());
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.runningTaskCount() == 0
                                && engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void approvalBindsTheRealProposalAndRunsAllFourModesWithoutHoldingAWorker(
            GraphEvolutionMode mode) throws Exception {
        var modelCalls = new AtomicInteger();
        var factories = new AtomicInteger();
        var stages = new CopyOnWriteArrayList<AgentGraphAuthorizationRequest.Stage>();
        var definition =
                definition(
                        mode,
                        modelCalls,
                        factories,
                        true,
                        request -> {
                            assertEquals(plan(mode).proposalHash(), request.plan().proposalHash());
                            assertEquals(SCOPES, request.grantedScopes());
                            stages.add(request.stage());
                            return true;
                        },
                        AgentLimits.defaults(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.graph.approval", definition, AgentInput.goal("plan")));
            var wait = waiting(handle);
            eventually(
                    () ->
                            engine.runningTaskCount() == 0
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
            assertEquals(0, factories.get());
            assertEquals(1, modelCalls.get());
            var metadata = wait.request().metadata();
            assertEquals("graphEvolutionApproval", metadata.require("kind", String.class));
            assertEquals(
                    plan(mode)
                            .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME)
                            .proposalHash(),
                    metadata.require("proposalHash", String.class));
            assertFalse(metadata.toString().contains("private-payload-marker"));
            assertFalse(metadata.asMap().containsKey("document"));
            assertEquals(
                    AgentGraphAuthorizationRequest.Stage.BEFORE_WAIT,
                    stages.get(stages.size() - 1));
            approve(handle, wait, true, metadata.require("contentHash", String.class));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, factories.get());
            assertEquals(2, modelCalls.get());
            assertEquals(
                    java.math.BigInteger.TEN,
                    AgentResult.from(result.result()).usage().spentTokens());
            assertEquals(
                    1,
                    stages.stream()
                            .filter(
                                    stage ->
                                            stage
                                                    == AgentGraphAuthorizationRequest.Stage
                                                            .AFTER_APPROVAL)
                            .count());
            assertEquals(
                    1,
                    stages.stream()
                            .filter(
                                    stage ->
                                            stage
                                                    == AgentGraphAuthorizationRequest.Stage
                                                            .BEFORE_EXECUTION)
                            .count());
            released(engine);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = AgentGraphAuthorizationRequest.Stage.class,
            names = {"DECISION", "BEFORE_WAIT", "AFTER_APPROVAL", "BEFORE_EXECUTION"})
    void revocationAtEachBoundaryStopsBeforeTheGeneratedTaskFactory(
            AgentGraphAuthorizationRequest.Stage boundary) throws Exception {
        var modelCalls = new AtomicInteger();
        var factories = new AtomicInteger();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        modelCalls,
                        factories,
                        true,
                        request -> request.stage() != boundary,
                        AgentLimits.defaults(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("graph.revoked", definition, AgentInput.goal("plan")));
            if (boundary == AgentGraphAuthorizationRequest.Stage.AFTER_APPROVAL
                    || boundary == AgentGraphAuthorizationRequest.Stage.BEFORE_EXECUTION) {
                var wait = waiting(handle);
                approve(
                        handle,
                        wait,
                        true,
                        wait.request().metadata().require("contentHash", String.class));
            }
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            if (boundary == AgentGraphAuthorizationRequest.Stage.DECISION)
                assertEquals("GRAPH_PLAN_AUTHORIZATION_DENIED", result.cause().getMessage());
            else
                assertEquals(
                        GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, factories.get());
            assertEquals(1, modelCalls.get());
            released(engine);
        }
    }

    @Test
    void revocationAfterTheOuterDispatchIsCheckedAgainInsideTheIsolatedEntry() throws Exception {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var checks = new AtomicInteger();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        false,
                        request -> {
                            checks.incrementAndGet();
                            return request.stage()
                                    != AgentGraphAuthorizationRequest.Stage.BEFORE_EXECUTION;
                        },
                        AgentLimits.defaults(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "graph.entry.revoked",
                                            definition,
                                            AgentInput.goal("plan")))
                            .await();
            assertTrue(result.isFailed());
            assertTrue(checks.get() >= 3);
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, factories.get());
            assertEquals(1, calls.get());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"denied", "wrongHash"})
    void invalidApprovalCannotExecuteOrCauseAnotherModelRound(String kind) throws Exception {
        var modelCalls = new AtomicInteger();
        var factories = new AtomicInteger();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        modelCalls,
                        factories,
                        true,
                        request -> true,
                        AgentLimits.defaults(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "graph.bad.approval", definition, AgentInput.goal("plan")));
            var wait = waiting(handle);
            approve(
                    handle,
                    wait,
                    !kind.equals("denied"),
                    kind.equals("wrongHash")
                            ? "0".repeat(64)
                            : wait.request().metadata().require("contentHash", String.class));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, factories.get());
            assertEquals(1, modelCalls.get());
            released(engine);
        }
    }

    @Test
    void staticScopesCannotBeGrantedByAnAllowingCallbackAndPolicyExceptionsStaySanitized()
            throws Exception {
        for (boolean missingScope : List.of(false, true)) {
            var calls = new AtomicInteger();
            var factories = new AtomicInteger();
            var checks = new AtomicInteger();
            var definition =
                    definition(
                            GraphEvolutionMode.EXECUTE_SUBGRAPH,
                            calls,
                            factories,
                            false,
                            request -> {
                                checks.incrementAndGet();
                                throw new java.io.IOException("host-private-secret");
                            },
                            AgentLimits.defaults(),
                            missingScope ? Set.of() : SCOPES);
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var result =
                        engine.submit(
                                        AgentJobs.job(
                                                "graph.permission",
                                                definition,
                                                AgentInput.goal("plan")))
                                .await();
                assertTrue(result.isFailed());
                assertEquals(
                        missingScope
                                ? "GRAPH_PLAN_PERMISSION_DENIED"
                                : "GRAPH_PLAN_AUTHORIZATION_POLICY_FAILED",
                        result.cause().getMessage());
                assertNull(result.cause().getCause());
                assertFalse(result.cause().toString().contains("host-private-secret"));
                assertEquals(missingScope ? 0 : 1, checks.get());
                assertEquals(0, factories.get());
                assertEquals(1, calls.get());
                released(engine);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void approvalTimeoutAndCancellationKeepTheOriginalBudgetAndNeverDispatchAPlan(boolean cancel)
            throws Exception {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxApprovalWait(Duration.ofMillis(cancel ? 5000 : 500))
                        .build();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        true,
                        request -> true,
                        limits,
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "graph.approval.expiry", definition, AgentInput.goal("plan")));
            var wait = waiting(handle);
            if (cancel) assertTrue(handle.cancel());
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertFalse(result.isSucceed());
            assertEquals(0, factories.get());
            assertEquals(1, calls.get());
            assertEquals(
                    cancel ? WaitSnapshot.Phase.CANCELLED : WaitSnapshot.Phase.TIMED_OUT,
                    handle.waitSnapshots().get(wait.waitId()).phase());
            var data = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
            assertEquals(
                    1,
                    AgentDocuments.object(data.get("budget").orElseThrow())
                            .require("usage", Map.class)
                            .get("modelCalls"));
            released(engine);
        }
    }

    @Test
    void aBlockedHostAuthorizerDoesNotBlockOwnerCancellation() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        false,
                        request -> {
                            if (request.stage()
                                    == AgentGraphAuthorizationRequest.Stage.BEFORE_EXECUTION) {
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
                        },
                        AgentLimits.defaults(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                AgentJobs.job(
                                        "graph.authorization.slow",
                                        definition,
                                        AgentInput.goal("plan")));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .status());
                assertEquals(0, factories.get());
                assertEquals(1, engine.runningTaskCount());
            } finally {
                release.countDown();
            }
            released(engine);
            assertEquals(0, factories.get());
        }
    }

    @Test
    void anotherAgentRoundCannotReuseAnEarlierApprovalForTheSamePlan() throws Exception {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var original =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        true,
                        request -> true,
                        AgentLimits.defaults(),
                        SCOPES);
        var definition =
                new AgentDefinition(
                        original.model(),
                        (request, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedFuture(
                                    new ModelResponse(
                                            new AgentAction.EvolveGraph(
                                                    plan(GraphEvolutionMode.EXECUTE_SUBGRAPH)),
                                            new ModelResponse.Usage(2, 3, 0)));
                        },
                        original.modelConfiguration(),
                        original.systemInstructions(),
                        original.tools(),
                        original.allowedTools(),
                        original.grantedScopes(),
                        original.outputSchema(),
                        original.limits(),
                        original.authorizationPolicy(),
                        original.graphPolicy());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "graph.approval.reuse", definition, AgentInput.goal("plan")));
            var first = waiting(handle);
            String previous = first.request().metadata().require("contentHash", String.class);
            approve(handle, first, true, previous);
            var second = waiting(handle);
            assertNotEquals(first.waitId(), second.waitId());
            assertNotEquals(
                    previous, second.request().metadata().require("contentHash", String.class));
            assertEquals(1, factories.get());
            approve(handle, second, true, previous);
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(1, factories.get());
            assertEquals(2, calls.get());
            released(engine);
        }
    }

    @Test
    void authorizationVersionAndApprovalRequirementChangeTheGraphIdentityWithoutCallingThePolicy() {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var checks = new AtomicInteger();
        var first =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        true,
                        request -> {
                            checks.incrementAndGet();
                            return true;
                        },
                        AgentLimits.defaults(),
                        SCOPES);
        var policy = first.graphPolicy().orElseThrow();
        var graph = AgentJobs.graph(first).plan().definitionHash("host.1");
        var changes =
                List.of(
                        new AgentGraphAuthorizationPolicy(
                                new TaskReference(AUTH.type(), "2"), SCOPES, true, request -> true),
                        new AgentGraphAuthorizationPolicy(
                                AUTH, Set.of("different"), true, request -> true),
                        new AgentGraphAuthorizationPolicy(AUTH, SCOPES, false, request -> true));
        for (var change : changes)
            assertNotEquals(
                    graph,
                    AgentJobs.graph(first.withGraphPolicy(policy.withAuthorization(change)))
                            .plan()
                            .definitionHash("host.1"));
        assertEquals(0, checks.get());
        assertEquals(0, factories.get());
        assertEquals(0, calls.get());
        assertFalse(policy.capabilities().toString().contains("authorizer"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anApprovalThatExpiresInsideAHostAuthorizationCallbackCannotDispatchThePlan(boolean entry)
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var checks = new AtomicInteger();
        var definition =
                definition(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        calls,
                        factories,
                        true,
                        request -> {
                            if (request.stage()
                                    == (entry
                                            ? AgentGraphAuthorizationRequest.Stage.BEFORE_EXECUTION
                                            : AgentGraphAuthorizationRequest.Stage
                                                    .AFTER_APPROVAL)) {
                                checks.incrementAndGet();
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        },
                        AgentLimits.defaults().toBuilder()
                                .maxApprovalWait(Duration.ofMillis(1500))
                                .build(),
                        SCOPES);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            try {
                var handle =
                        engine.submit(
                                AgentJobs.job(
                                        "graph.approval.late.authorization",
                                        definition,
                                        AgentInput.goal("plan")));
                var wait = waiting(handle);
                var expires =
                        java.time.Instant.parse(
                                wait.request().metadata().require("expiresAt", String.class));
                approve(
                        handle,
                        wait,
                        true,
                        wait.request().metadata().require("contentHash", String.class));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                Thread.sleep(
                        Math.max(
                                1,
                                Duration.between(java.time.Instant.now(), expires).toMillis()
                                        + 30));
                release.countDown();
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                assertEquals(0, factories.get());
                assertEquals(1, calls.get());
            } finally {
                release.countDown();
            }
            released(engine);
        }
    }
}
