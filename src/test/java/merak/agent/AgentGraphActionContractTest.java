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
                        "plan.1", mode, 0, document(number), Values.of("question", "topic"));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void everyModeUsesVersionTwoAndRoundTripsThroughJsonAndThePublishedSchema(
            GraphEvolutionMode mode) {
        var action = new AgentAction.EvolveGraph(request(mode, 3));
        var data = AgentActionCodec.toValues(action);
        assertEquals(2, data.require("formatVersion", Integer.class));
        assertEquals("evolveGraph", data.require("type", String.class));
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
    void legacyActionsKeepTheirVersionOneDocumentsAndRemainValidWithEitherSchema() {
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
            assertEquals(1, data.require("formatVersion", Integer.class));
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
                        UUID.randomUUID());
        assertThrows(IllegalArgumentException.class, () -> new AgentAction.EvolveGraph(held));
        var json = AgentActionCodec.toJson(action);
        assertThrows(IllegalArgumentException.class, () -> AgentActionCodec.fromJson(json + json));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentActionCodec.fromJson(
                                json.replace(
                                        "\"formatVersion\":2",
                                        "\"formatVersion\":2,\"formatVersion\":2")));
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
                                        plan.patch())));
    }

    @Test
    void legacyModelRequestConstructorsKeepCapabilitiesEmptyAndUseTheLegacyActionSchema() {
        var model = new TaskReference("model", "1");
        var compact = new ModelRequest(model, Values.empty(), "goal", List.of(), List.of(), 1, 0);
        var full =
                new ModelRequest(
                        model,
                        Values.empty(),
                        "goal",
                        List.of(),
                        List.of(),
                        1,
                        0,
                        compact.outputSchema(),
                        compact.usage(),
                        2,
                        3);
        var oldAction = AgentActionCodec.toValues(new AgentAction.Finish(Values.of("answer", 42)));
        var graphAction =
                AgentActionCodec.toValues(
                        new AgentAction.EvolveGraph(
                                request(GraphEvolutionMode.EXECUTE_SUBGRAPH, 1)));
        for (var legacy : List.of(compact, full)) {
            assertEquals(Values.empty(), legacy.graphCapabilities());
            assertEquals(oldAction, legacy.actionSchema().validateAndFreeze(oldAction));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> legacy.actionSchema().validateAndFreeze(graphAction));
        }
        assertEquals(2, full.remainingToolCalls());
        assertEquals(3, full.remainingTurns());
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
                        base.limits());
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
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
