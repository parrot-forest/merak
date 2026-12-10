package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentRuntimeGraphTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1"),
            SUM = new TaskReference("sum", "1");

    private static AgentDefinition definition(ModelClient client) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                client,
                Values.empty(),
                "system",
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static ModelResponse response(AgentAction action) {
        return new ModelResponse(action, new ModelResponse.Usage(2, 3, 0));
    }

    private static Stream<org.junit.jupiter.params.provider.Arguments> modesAndCounts() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(1, 3, 9)
                                        .map(
                                                count ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(mode, count)));
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode, int count) {
        var nodes = new ArrayList<Map<String, Object>>();
        var names = new ArrayList<String>();
        for (int value = 1; value <= count; value++) {
            String id = "unit." + value;
            names.add(id);
            nodes.add(
                    Map.of(
                            "id",
                            id,
                            "dependsOn",
                            mode == GraphEvolutionMode.PATCH_SCOPE ? List.of("execute") : List.of(),
                            "tasks",
                            List.of(
                                    Map.of(
                                            "type",
                                            UNIT.type(),
                                            "version",
                                            UNIT.version(),
                                            "config",
                                            Map.of("value", value)))));
        }
        nodes.add(
                Map.of(
                        "id",
                        "sum",
                        "dependsOn",
                        names,
                        "tasks",
                        List.of(Map.of("type", SUM.type(), "version", SUM.version()))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(node -> patch.addNode(Values.copyOf(node)));
            return GraphEvolutionRequest.patch("research.plan", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "research.plan",
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                Values.of("question", "topic"),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static OptionalInt number(Object raw, String key) {
        if (raw instanceof Map<?, ?> map) {
            if (map.get(key) instanceof Number value) return OptionalInt.of(value.intValue());
            for (Object value : map.values()) {
                var found = number(value, key);
                if (found.isPresent()) return found;
            }
        } else if (raw instanceof List<?> list)
            for (Object value : list) {
                var found = number(value, key);
                if (found.isPresent()) return found;
            }
        return OptionalInt.empty();
    }

    private static AgentMessage feedback(ModelRequest request) {
        return request.context().stream()
                .filter(
                        message ->
                                message.source() == AgentMessage.Source.RUNTIME
                                        && message.content()
                                                .get("kind")
                                                .equals(Optional.of("graphPlan")))
                .findFirst()
                .orElseThrow();
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(1);
        }
    }

    @ParameterizedTest
    @MethodSource("modesAndCounts")
    void theModelBuildsANewTopologyAndItsRealExecutionFeedsTheNextTurnInTheSameRun(
            GraphEvolutionMode mode, int count) throws Exception {
        var modelCalls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var runs = ConcurrentHashMap.<UUID>newKeySet();
        var plan = request(mode, count);
        int expected = count * (count + 1) / 2;
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            runs.add(
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .node()
                                                            .runId());
                                            context.setOutput(
                                                    "value",
                                                    config.require("value", Integer.class));
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        SUM,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            runs.add(
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .node()
                                                            .runId());
                                            int sum = 0;
                                            for (var value : context.inputs().values())
                                                sum += value.require("value", Integer.class);
                                            context.setOutput("sum", sum);
                                            context.setResult("sum", sum);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .allowTask(SUM)
                        .modes(Set.of(mode))
                        .build();
        var definition =
                definition(
                                (request, context) -> {
                                    runs.add(context.attempt().node().runId());
                                    assertEquals(
                                            policy.contractHash(),
                                            request.graphCapabilities()
                                                    .require("policyHash", String.class));
                                    assertEquals(
                                            2,
                                            request.graphCapabilities()
                                                    .require("tasks", List.class)
                                                    .size());
                                    if (modelCalls.incrementAndGet() == 1) {
                                        request.actionSchema()
                                                .validateAndFreeze(
                                                        AgentActionCodec.toValues(
                                                                new AgentAction.EvolveGraph(plan)));
                                        return CompletableFuture.completedFuture(
                                                response(new AgentAction.EvolveGraph(plan)));
                                    }
                                    var feedback = feedback(request).content();
                                    assertEquals(
                                            "COMPLETED", feedback.require("status", String.class));
                                    assertEquals(
                                            plan.contentHash(),
                                            feedback.require("contentHash", String.class));
                                    assertEquals(
                                            expected,
                                            number(feedback.asMap(), "sum").orElseThrow());
                                    assertEquals(2, request.usage().modelCalls());
                                    assertEquals(0, request.usage().toolCalls());
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.Finish(
                                                            Values.of("answer", expected))));
                                })
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.runtime.graph",
                                    definition,
                                    AgentInput.goal("research")));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var agent = AgentResult.from(result.result());
            assertEquals(expected, agent.output().require("answer", Integer.class));
            assertEquals(2, modelCalls.get());
            assertEquals(count, taskCalls.get());
            assertEquals(Set.of(handle.id()), runs);
            assertEquals(java.math.BigInteger.TEN, agent.usage().spentTokens());
            assertTrue(agent.usage().sealed());
            var generated =
                    handle.topologySnapshots().values().stream()
                            .filter(scope -> scope.active().containsKey("unit.1"))
                            .findFirst()
                            .orElseThrow();
            assertEquals(
                    mode == GraphEvolutionMode.PATCH_SCOPE ? count + 2 : count + 1,
                    generated.active().size());
            assertEquals(2, handle.topologySnapshots().get("/").active().size());
            released(engine);
        }
    }

    @Test
    void disabledAgentUsesTheCanonicalIdentityWithoutAcceptingThePreviousFingerprint() {
        var disabled =
                definition(
                        (request, context) ->
                                CompletableFuture.completedFuture(
                                        response(new AgentAction.Finish(Values.empty()))));
        var canonical = AgentJobs.graph(disabled).plan();
        assertNotEquals(
                "9bdafe22426ef09efa99e0e44ce1b4fd86d1b08a1959fea13b8e1c84511237d1",
                canonical.definitionHash("host.1"));
        assertEquals(
                canonical.definitionHash("host.1"),
                AgentJobs.graph(disabled).plan().definitionHash("host.1"));
        assertTrue(canonical.toJson().contains("\"formatVersion\":17"));
        assertTrue(disabled.graphPolicy().isEmpty());
    }

    @Test
    void planFailuresCannotEscapeIntoTheOuterAgentControlScopeOrInvokeAnUnlistedTask()
            throws Exception {
        for (boolean escape : List.of(false, true)) {
            var modelCalls = new AtomicInteger();
            var taskCalls = new AtomicInteger();
            var tasks =
                    new TaskRegistry()
                            .registerVersion(
                                    new TaskDescriptor(
                                            UNIT,
                                            ConfigurationSchema.anyObject(),
                                            TaskDescriptor.Effect.PURE,
                                            TaskDescriptor.Recovery.REPLAY_SAFE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    ignored -> context -> taskCalls.incrementAndGet());
            var policy =
                    GraphEvolutionPolicy.builder(tasks, "host.1")
                            .allowTask(UNIT)
                            .modes(
                                    Set.of(
                                            GraphEvolutionMode.PATCH_SCOPE,
                                            GraphEvolutionMode.EXECUTE_SUBGRAPH))
                            .build();
            var plan =
                    escape
                            ? GraphEvolutionRequest.patch(
                                    "escape",
                                    0,
                                    GraphPatch.builder().removeNode("agent.loop").build())
                            : GraphEvolutionRequest.subgraph(
                                    "unknown",
                                    GraphDocument.of(
                                            Values.copyOf(
                                                    Map.of(
                                                            "schemaVersion",
                                                            1,
                                                            "nodes",
                                                            List.of(
                                                                    Map.of(
                                                                            "id",
                                                                            "unknown",
                                                                            "tasks",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "type",
                                                                                            "not.allowed",
                                                                                            "version",
                                                                                            "1"))))))),
                                    Values.empty());
            var definition =
                    definition(
                                    (request, context) -> {
                                        modelCalls.incrementAndGet();
                                        return CompletableFuture.completedFuture(
                                                response(new AgentAction.EvolveGraph(plan)));
                                    })
                            .withGraphPolicy(
                                    new AgentGraphPolicy(
                                            policy,
                                            65536,
                                            0,
                                            java.util.Optional.empty(),
                                            java.util.Map.of()));
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(1)
                                    .maxMaterializedNodes(1)
                                    .build())) {
                var handle =
                        engine.submit(
                                AgentJobs.job(
                                        "agent.plan.denied", definition, AgentInput.goal("plan")));
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                if (escape) assertInstanceOf(AgentBudgetExceededException.class, result.cause());
                else
                    assertEquals(
                            GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                assertEquals(1, modelCalls.get());
                assertEquals(0, taskCalls.get());
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                assertEquals(2, handle.topologySnapshots().get("/").active().size());
                released(engine);
            }
        }
    }

    @Test
    void oversizedFeedbackIsExplicitlyOmittedAfterExecutionAndDoesNotRepeatThePlan()
            throws Exception {
        var calls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            context.setResult("large", "x".repeat(5000));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var plan =
                GraphEvolutionRequest.subgraph(
                        "large",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(
                                                        Map.of(
                                                                "id",
                                                                "n",
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                UNIT.type(),
                                                                                "version",
                                                                                UNIT
                                                                                        .version()))))))),
                        Values.empty());
        var definition =
                definition(
                                (request, context) -> {
                                    if (calls.incrementAndGet() == 1)
                                        return CompletableFuture.completedFuture(
                                                response(new AgentAction.EvolveGraph(plan)));
                                    var data = feedback(request).content();
                                    assertEquals(true, data.get("outputOmitted").orElseThrow());
                                    assertFalse(data.asMap().containsKey("outputs"));
                                    assertEquals("COMPLETED", data.require("status", String.class));
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.Finish(
                                                            Values.of("omitted", true))));
                                })
                        .withGraphPolicy(
                                new AgentGraphPolicy(
                                        policy,
                                        1024,
                                        2,
                                        java.util.Optional.empty(),
                                        java.util.Map.of()));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "agent.plan.feedback",
                                            definition,
                                            AgentInput.goal("plan")))
                            .completion()
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, taskCalls.get());
            assertEquals(2, calls.get());
            released(engine);
        }
    }

    private static GraphEvolutionRequest single(String operation, Map<String, Object> node) {
        return GraphEvolutionRequest.subgraph(
                operation,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node)))),
                Values.empty());
    }

    private static Map<String, Object> unitNode() {
        return Map.of(
                "id",
                "n",
                "tasks",
                List.of(Map.of("type", UNIT.type(), "version", UNIT.version())));
    }

    private static GraphDocument recursiveDocument(int depth) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "recursive",
                                                "inheritEvolution",
                                                true,
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                UNIT.type(),
                                                                "version",
                                                                UNIT.version(),
                                                                "config",
                                                                Map.of("depth", depth))))))));
    }

    @Test
    void aGeneratedAgentNodeCanReturnAnotherNewGraphWithoutCallingTheModelAgain() throws Exception {
        var calls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var runs = ConcurrentHashMap.<UUID>newKeySet();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            runs.add(
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .node()
                                                            .runId());
                                            int depth = config.require("depth", Integer.class);
                                            if (depth > 0)
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "nested." + depth,
                                                                recursiveDocument(depth - 1),
                                                                Values.empty()));
                                            else context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .build();
        var definition =
                definition(
                                (request, context) -> {
                                    if (calls.incrementAndGet() == 1)
                                        return CompletableFuture.completedFuture(
                                                response(
                                                        new AgentAction.EvolveGraph(
                                                                GraphEvolutionRequest.subgraph(
                                                                        "recursive",
                                                                        recursiveDocument(3),
                                                                        Values.empty()))));
                                    assertEquals(
                                            42,
                                            number(
                                                            latestFeedback(request)
                                                                    .content()
                                                                    .asMap(),
                                                            "answer")
                                                    .orElseThrow());
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.Finish(
                                                            Values.of("answer", 42))));
                                })
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.nested.plan", definition, AgentInput.goal("plan")));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(2, calls.get());
            assertEquals(4, taskCalls.get());
            assertEquals(Set.of(handle.id()), runs);
            released(engine);
        }
    }

    @Test
    void everyNestedAgentProposalUsesTheSameOwnerApprovalProtocolAndFrozenSessionScopes()
            throws Exception {
        var modelCalls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var checked = new CopyOnWriteArrayList<AgentGraphAuthorizationRequest>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            int depth = config.require("depth", Integer.class);
                                            if (depth > 0)
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "nested." + depth,
                                                                recursiveDocument(depth - 1),
                                                                Values.empty()));
                                            else context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .build();
        var auth =
                new AgentGraphAuthorizationPolicy(
                        new TaskReference("host.nested.authorizer", "1"),
                        Set.of(),
                        true,
                        request -> {
                            checked.add(request);
                            assertTrue(request.grantedScopes().isEmpty());
                            return true;
                        });
        var definition =
                definition(
                                (request, context) -> {
                                    if (modelCalls.incrementAndGet() == 1)
                                        return CompletableFuture.completedFuture(
                                                response(
                                                        new AgentAction.EvolveGraph(
                                                                GraphEvolutionRequest.subgraph(
                                                                        "recursive",
                                                                        recursiveDocument(2),
                                                                        Values.empty()))));
                                    assertEquals(
                                            42,
                                            number(
                                                            latestFeedback(request)
                                                                    .content()
                                                                    .asMap(),
                                                            "answer")
                                                    .orElseThrow());
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.Finish(
                                                            Values.of("answer", 42))));
                                })
                        .withGraphPolicy(AgentGraphPolicy.of(policy).withAuthorization(auth));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.nested.approvals", definition, AgentInput.goal("plan")));
            var hashes = new HashSet<String>();
            for (int i = 0; i < 3; i++) {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                Optional<WaitSnapshot> pending;
                do {
                    pending =
                            handle.waitSnapshots().values().stream()
                                    .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                                    .findFirst();
                    assertTrue(System.nanoTime() < until);
                    if (pending.isEmpty()) Thread.sleep(1);
                } while (pending.isEmpty());
                var wait = pending.orElseThrow();
                assertEquals(i, taskCalls.get());
                assertEquals(1, modelCalls.get());
                assertEquals(handle.id(), wait.attempt().node().runId());
                assertEquals(
                        "graphEvolutionApproval",
                        wait.request().metadata().require("kind", String.class));
                var hash = wait.request().metadata().require("contentHash", String.class);
                assertTrue(hashes.add(hash));
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(
                                        wait.event(
                                                UUID.randomUUID(),
                                                Values.copyOf(
                                                        Map.of(
                                                                "approved",
                                                                true,
                                                                "contentHash",
                                                                hash))))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
            }
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(3, taskCalls.get());
            assertEquals(2, modelCalls.get());
            assertEquals(
                    java.math.BigInteger.TEN,
                    AgentResult.from(result.result()).usage().spentTokens());
            assertEquals(
                    3,
                    checked.stream()
                            .filter(
                                    request ->
                                            request.stage()
                                                    == AgentGraphAuthorizationRequest.Stage
                                                            .AFTER_APPROVAL)
                            .count());
            assertEquals(
                    3,
                    checked.stream()
                            .filter(
                                    request ->
                                            request.stage()
                                                    == AgentGraphAuthorizationRequest.Stage
                                                            .BEFORE_EXECUTION)
                            .count());
            assertEquals(
                    3,
                    checked.stream()
                            .filter(
                                    request ->
                                            request.stage()
                                                    == AgentGraphAuthorizationRequest.Stage
                                                            .BEFORE_WAIT)
                            .map(request -> request.attempt().node().path())
                            .distinct()
                            .count());
            released(engine);
        }
    }

    private static AgentMessage latestFeedback(ModelRequest request) {
        return request.context().stream()
                .filter(
                        message ->
                                message.source() == AgentMessage.Source.RUNTIME
                                        && message.content()
                                                .get("kind")
                                                .equals(Optional.of("graphPlan")))
                .reduce((first, last) -> last)
                .orElseThrow();
    }

    @Test
    void malformedPlanIsRejectedWithoutCallingItsTasksAndACorrectedPlanUsesTheOriginalBudget()
            throws Exception {
        var calls = new AtomicInteger();
        var tasksCalled = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            tasksCalled.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var malformed = new LinkedHashMap<>(unitNode());
        malformed.put("unknown_field", "private_payload");
        var bad = single("bad", malformed);
        var good = single("good", unitNode());
        var definition =
                definition(
                                (request, context) -> {
                                    int turn = calls.incrementAndGet();
                                    if (turn == 1)
                                        return CompletableFuture.completedFuture(
                                                response(new AgentAction.EvolveGraph(bad)));
                                    var data = latestFeedback(request).content();
                                    if (turn == 2) {
                                        assertEquals(
                                                "REJECTED", data.require("status", String.class));
                                        assertEquals(
                                                "INVALID_DOCUMENT",
                                                data.require("reason", String.class));
                                        assertFalse(data.toString().contains("private_payload"));
                                        assertEquals(0, tasksCalled.get());
                                        assertEquals(
                                                java.math.BigInteger.valueOf(5),
                                                request.usage().spentTokens());
                                        return CompletableFuture.completedFuture(
                                                response(new AgentAction.EvolveGraph(good)));
                                    }
                                    assertEquals(3, turn);
                                    assertEquals("COMPLETED", data.require("status", String.class));
                                    assertEquals(42, number(data.asMap(), "answer").orElseThrow());
                                    assertEquals(
                                            java.math.BigInteger.TEN,
                                            request.usage().spentTokens());
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.Finish(
                                                            Values.of("answer", 42))));
                                })
                        .withGraphPolicy(
                                new AgentGraphPolicy(
                                        policy,
                                        65536,
                                        1,
                                        java.util.Optional.empty(),
                                        java.util.Map.of()));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("agent.repair", definition, AgentInput.goal("plan")));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, tasksCalled.get());
            assertEquals(3, calls.get());
            assertEquals(
                    java.math.BigInteger.valueOf(15),
                    AgentResult.from(result.result()).usage().spentTokens());
            var saved = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
            assertEquals(7, saved.require("formatVersion", Integer.class));
            assertEquals(2, saved.require("planFeedback", Map.class).size());
            released(engine);
        }
    }

    @Test
    void repeatedMalformedPlansExhaustTheRepairAllowanceWithoutResettingTheModelBudget()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> fail("Rejected plans must not invoke a task"));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var bad = single("bad", Map.of("id", "missingTasks"));
        var definition =
                definition(
                                (request, context) -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            response(new AgentAction.EvolveGraph(bad)));
                                })
                        .withGraphPolicy(
                                new AgentGraphPolicy(
                                        policy,
                                        65536,
                                        1,
                                        java.util.Optional.empty(),
                                        java.util.Map.of()));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "agent.repair.exhausted", definition, AgentInput.goal("plan")));
            var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertInstanceOf(AgentBudgetExceededException.class, result.cause());
            assertEquals(2, calls.get());
            assertEquals(
                    1,
                    handle.taskStateSnapshots()
                            .get(AgentSessionAccess.KEY)
                            .data()
                            .require("planFeedback", Map.class)
                            .size());
            released(engine);
        }
    }

    @Test
    void anAcceptedPlanExecutionFailureIsNeverOfferedAsARepairableRejection() throws Exception {
        var calls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            throw new IllegalStateException("private_payload");
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var definition =
                definition(
                                (request, context) -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            response(
                                                    new AgentAction.EvolveGraph(
                                                            single("failure", unitNode()))));
                                })
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "agent.execution.failed",
                                            definition,
                                            AgentInput.goal("plan")))
                            .completion()
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(
                    "GRAPH_PLAN_EXECUTION_FAILED",
                    assertInstanceOf(AgentExecutionException.class, result.cause()).getMessage());
            assertEquals(1, calls.get());
            assertEquals(1, taskCalls.get());
            released(engine);
        }
    }

    @Test
    void structuralQuotaFailureTerminatesWithoutAnotherModelCall() throws Exception {
        var calls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> taskCalls.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxNodesPerProposal(1)
                                        .build())
                        .build();
        var second = new LinkedHashMap<>(unitNode());
        second.put("id", "second");
        var plan =
                GraphEvolutionRequest.subgraph(
                        "quota",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(unitNode(), second)))),
                        Values.empty());
        var definition =
                definition(
                                (request, context) -> {
                                    calls.incrementAndGet();
                                    return CompletableFuture.completedFuture(
                                            response(new AgentAction.EvolveGraph(plan)));
                                })
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "agent.plan.quota",
                                            definition,
                                            AgentInput.goal("plan")))
                            .completion()
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.LIMIT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(1, calls.get());
            assertEquals(0, taskCalls.get());
            released(engine);
        }
    }
}
