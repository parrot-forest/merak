package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentGraphActionContractTest {
    private static GraphDocument document(Object number) {
        return GraphDocument.of(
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
                                                                "unit",
                                                                "version",
                                                                "1",
                                                                "config",
                                                                Map.of("value", number))))))));
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode, Object number) {
        return mode == GraphEvolutionMode.PATCH_SCOPE
                ? GraphEvolutionRequest.patch(
                        "plan.1",
                        0,
                        GraphPatch.builder()
                                .addNode(
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "n",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        "unit",
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of("value", number))))))
                                .build())
                : new GraphEvolutionRequest(
                        "plan.1",
                        mode,
                        0,
                        document(number),
                        Values.of("question", "topic"),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void everyModeUsesTheCanonicalActionFormatAndPublishedSchema(GraphEvolutionMode mode) {
        var action = new AgentAction.EvolveGraph(request(mode, 3));
        var data = AgentActionCodec.toValues(action);
        assertEquals(3, data.require("formatVersion", Integer.class));
        assertEquals("evolveGraph", data.require("type", String.class));
        for (int previous : List.of(1, 2)) {
            var historical = new LinkedHashMap<>(data.asMap());
            historical.put("formatVersion", previous);
            var rejected = Values.copyOf(historical);
            assertThrows(
                    IllegalArgumentException.class, () -> AgentActionCodec.fromValues(rejected));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> AgentActionCodec.schema(true).validateAndFreeze(rejected));
        }
        var decoded =
                assertInstanceOf(
                        AgentAction.EvolveGraph.class,
                        AgentActionCodec.fromJson(AgentActionCodec.toJson(action)));
        assertEquals(action.plan().proposalHash(), decoded.plan().proposalHash());
        assertEquals(data, AgentActionCodec.schema(true).validateAndFreeze(data));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.schema(false).validateAndFreeze(data));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void inMemoryDocumentsRetainTypedConfigurationWithoutInvokingFactories(
            GraphEvolutionMode mode) {
        var action = new AgentAction.EvolveGraph(request(mode, (byte) 7));
        var decoded =
                assertInstanceOf(
                        AgentAction.EvolveGraph.class,
                        AgentActionCodec.fromValues(AgentActionCodec.toValues(action)));
        assertEquals(action.plan().contentHash(), decoded.plan().contentHash());
        assertEquals(action.plan().proposalHash(), decoded.plan().proposalHash());
    }

    @Test
    void ordinaryActionsUseTheSameCanonicalFormatWithEitherCapabilitySchema() {
        var call =
                new ToolCall(
                        "one",
                        new TaskReference("tool/type", "release: 1"),
                        Values.of("question", "topic"));
        for (var action :
                List.of(
                        new AgentAction.Finish(Values.of("done", true)),
                        new AgentAction.Continue(Values.empty()),
                        new AgentAction.CallTools(List.of(call)),
                        new AgentAction.AwaitEvent(
                                "approved", List.of(), java.time.Duration.ofSeconds(1)),
                        new AgentAction.Fail("failed"))) {
            var data = AgentActionCodec.toValues(action);
            assertEquals(3, data.require("formatVersion", Integer.class));
            assertEquals(
                    data,
                    AgentActionCodec.toValues(
                            AgentActionCodec.fromJson(AgentActionCodec.toJson(action))));
            assertEquals(data, AgentActionCodec.schema(false).validateAndFreeze(data));
            assertEquals(data, AgentActionCodec.schema(true).validateAndFreeze(data));
        }
    }

    @Test
    void modelPlansCannotAddOwnerTokensScopeEscapesFactoriesOrAmbiguousDocuments() {
        var action = new AgentAction.EvolveGraph(request(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1));
        var canonical = AgentActionCodec.toValues(action);
        for (var extra :
                List.of(
                        "holdId",
                        "scope",
                        "factory",
                        "executor",
                        "patch",
                        "failurePolicy",
                        "admissionDeadline")) {
            var data = new LinkedHashMap<>(canonical.asMap());
            data.put(extra, "untrusted");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> AgentActionCodec.fromValues(Values.copyOf(data)));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> AgentActionCodec.schema(true).validateAndFreeze(Values.copyOf(data)));
        }
        var downgraded = new LinkedHashMap<>(canonical.asMap());
        downgraded.put("formatVersion", 1);
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromValues(Values.copyOf(downgraded)));
        var badRevision = new LinkedHashMap<>(canonical.asMap());
        badRevision.put("expectedTopologyRevision", -1);
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromValues(Values.copyOf(badRevision)));
        badRevision.put("expectedTopologyRevision", 0.0);
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromValues(Values.copyOf(badRevision)));
        var held =
                new GraphEvolutionRequest(
                        "plan.held",
                        GraphEvolutionMode.PATCH_SCOPE,
                        0,
                        null,
                        Values.empty(),
                        request(GraphEvolutionMode.PATCH_SCOPE, 1).patch(),
                        UUID.randomUUID(),
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null);
        assertThrows(IllegalArgumentException.class, () -> new AgentAction.EvolveGraph(held));
        var json = AgentActionCodec.toJson(action);
        assertThrows(IllegalArgumentException.class, () -> AgentActionCodec.fromJson(json + json));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentActionCodec.fromJson(
                                json.replace(
                                        "\"formatVersion\":3",
                                        "\"formatVersion\":3,\"formatVersion\":3")));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void typedModelActionsCannotOverrideHostFailureHandlingDeadlinesOrParameterSlots(
            GraphEvolutionMode mode) {
        var plan = request(mode, 1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentAction.EvolveGraph(
                                plan.withFailurePolicy(
                                        GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentAction.EvolveGraph(
                                plan.withAdmissionDeadline(
                                        java.time.Instant.parse("2030-01-01T00:00:00Z"))));
        var parameters = new merak.core.base.ValueMap();
        parameters.setObject("untrusted-default");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentAction.EvolveGraph(
                                new GraphEvolutionRequest(
                                        plan.operationId(),
                                        mode,
                                        0,
                                        plan.document(),
                                        Values.from(parameters),
                                        plan.patch(),
                                        null,
                                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                        null)));
    }

    @Test
    void explicitlyEmptyGraphCapabilitiesRestrictTheCurrentActionSchema() {
        var model = new TaskReference("model", "1");
        var withoutTools =
                new ModelRequest(
                        model,
                        Values.empty(),
                        "goal",
                        List.of(),
                        List.of(),
                        1,
                        0,
                        merak.graph.ConfigurationSchema.anyObject(),
                        new merak.agent.AgentUsage(
                                0,
                                0,
                                0,
                                0,
                                java.math.BigInteger.ZERO,
                                java.math.BigInteger.ZERO,
                                java.math.BigInteger.ZERO,
                                java.math.BigInteger.ZERO,
                                false),
                        0,
                        0,
                        merak.api.Values.empty());
        var withToolBudget =
                new ModelRequest(
                        model,
                        Values.empty(),
                        "goal",
                        List.of(),
                        List.of(),
                        1,
                        0,
                        withoutTools.outputSchema(),
                        withoutTools.usage(),
                        2,
                        3,
                        merak.api.Values.empty());
        var finishAction =
                AgentActionCodec.toValues(new AgentAction.Finish(Values.of("answer", 42)));
        var graphAction =
                AgentActionCodec.toValues(
                        new AgentAction.EvolveGraph(
                                request(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1)));
        for (var request : List.of(withoutTools, withToolBudget)) {
            assertEquals(Values.empty(), request.graphCapabilities());
            assertEquals(finishAction, request.actionSchema().validateAndFreeze(finishAction));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> request.actionSchema().validateAndFreeze(graphAction));
        }
        assertEquals(2, withToolBudget.remainingToolCalls());
        assertEquals(3, withToolBudget.remainingTurns());
    }

    @Test
    void schemaEnforcesTheModeSpecificPayloadAndPatchParameterBoundary() {
        var data =
                new LinkedHashMap<>(
                        AgentActionCodec.toValues(
                                        new AgentAction.EvolveGraph(
                                                request(GraphEvolutionMode.PATCH_SCOPE, 1)))
                                .asMap());
        data.put("parameters", Map.of("override", true));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromValues(Values.copyOf(data)));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.schema(true).validateAndFreeze(Values.copyOf(data)));
        data.put("parameters", Map.of());
        data.put("mode", "EXECUTE_SUBGRAPH");
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromValues(Values.copyOf(data)));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.schema(true).validateAndFreeze(Values.copyOf(data)));
    }

    @Test
    void actionAndModelResponseDiagnosticsNeverExposeTheGraphBodyOrParameters() {
        var action =
                new AgentAction.EvolveGraph(
                        GraphEvolutionRequest.subgraph(
                                "private.plan",
                                document("hidden-plan-configuration"),
                                Values.of("private", "hidden-plan-parameters")));
        var response = new ModelResponse(action, new ModelResponse.Usage(0, 0, 0));
        assertFalse(action.toString().contains("hidden-plan"));
        assertFalse(response.toString().contains("hidden-plan"));
        assertTrue(action.toString().contains(action.plan().contentHash()));
    }

    @Test
    void aLegacyAgentExplicitlyRejectsTheNewActionBeforeAnyGeneratedTaskCanExecute()
            throws Exception {
        var calls = new AtomicInteger();
        var base = AgentContractTest.definition(AgentLimits.defaults());
        var definition =
                new AgentDefinition(
                        base.model(),
                        (request, context) -> {
                            calls.incrementAndGet();
                            return CompletableFuture.completedFuture(
                                    new ModelResponse(
                                            new AgentAction.EvolveGraph(
                                                    request(
                                                            GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                            1)),
                                            new ModelResponse.Usage(1, 1, 0)));
                        },
                        base.modelConfiguration(),
                        base.systemInstructions(),
                        base.tools(),
                        base.allowedTools(),
                        base.grantedScopes(),
                        base.outputSchema(),
                        base.limits(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "agent.plan.disabled",
                                            definition,
                                            new AgentInput("goal", List.of())))
                            .completion()
                            .toCompletableFuture()
                            .get(6, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(
                    "GRAPH_PLANS_DISABLED",
                    assertInstanceOf(AgentExecutionException.class, result.cause()).getMessage());
            assertEquals(1, calls.get());
        }
    }
}
