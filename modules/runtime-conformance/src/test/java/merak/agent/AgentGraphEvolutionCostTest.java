package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class AgentGraphEvolutionCostTest {
    private static final TaskReference TOOL = new TaskReference("tool", "1");

    static Stream<org.junit.jupiter.params.provider.Arguments> modesAndDimensions() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(false, true)
                                        .map(
                                                edges ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(mode, edges)));
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, int number) {
        var node = new LinkedHashMap<String, Object>();
        node.put("id", "actual.tool");
        node.put(
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                TOOL.type(),
                                "version",
                                "1",
                                "config",
                                Map.of("arguments", Map.of("value", 41)))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            node.put("dependsOn", List.of("execute"));
            return GraphEvolutionRequest.patch(
                    "plan." + number, 0, GraphPatch.builder().addNode(Values.copyOf(node)).build());
        }
        return new GraphEvolutionRequest(
                "plan." + number,
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node)))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    @ParameterizedTest
    @MethodSource("modesAndDimensions")
    void cumulativeLimitsCountThePrivateToolGraphAcrossSuccessiveModelPlans(
            GraphEvolutionMode mode, boolean edges) throws Exception {
        var models = new AtomicInteger();
        var calls = new AtomicInteger();
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxNodesPerProposal(5)
                        .maxTotalNodes(edges ? 10 : 5)
                        .maxEdgesPerProposal(5)
                        .maxTotalEdges(edges ? 5 : 100)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                        .modes(Set.of(mode))
                        .limits(limits)
                        .build();
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "tool",
                        1,
                        3,
                        Set.of(),
                        false,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                (request, context) -> {
                                    int number = models.incrementAndGet();
                                    if (number == 2)
                                        assertTrue(
                                                request.context().stream()
                                                        .filter(
                                                                message ->
                                                                        message.source()
                                                                                == AgentMessage
                                                                                        .Source
                                                                                        .RUNTIME)
                                                        .anyMatch(
                                                                message ->
                                                                        message.content()
                                                                                .get("status")
                                                                                .equals(
                                                                                        Optional.of(
                                                                                                "COMPLETED"))),
                                                "The first real plan must finish before the second proposal");
                                    AgentAction action =
                                            number <= 2
                                                    ? new AgentAction.EvolveGraph(
                                                            plan(mode, number))
                                                    : new AgentAction.Finish(
                                                            Values.of("answer", 42));
                                    return CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    action, new ModelResponse.Usage(1, 1, 1)));
                                },
                                Values.empty(),
                                "rules",
                                new ToolRegistry()
                                        .register(
                                                descriptor,
                                                (call, context) -> {
                                                    calls.incrementAndGet();
                                                    return CompletableFuture.completedStage(
                                                            Values.of("value", 42));
                                                }),
                                Set.of(TOOL),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(TOOL, TOOL)));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job("costs", definition, AgentInput.goal("plan twice")));
            var result = handle.await();
            assertTrue(
                    result.isFailed(),
                    "The second plan exceeds the original cumulative structural budget");
            assertEquals(
                    1,
                    calls.get(),
                    "Private template nodes and edges cannot disappear from cumulative admission");
            assertEquals(2, models.get());
            var data = handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data();
            var state =
                    AgentSessionState.restore(
                            data.require("contract", String.class),
                            definition.limits(),
                            definition.tools().descriptors(),
                            data);
            assertEquals(1, state.usage().toolCalls());
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(handle.id(), usage.runId());
            assertEquals(2, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            assertEquals(5, usage.generatedNodes());
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 5 : 4, usage.generatedEdges());
            assertEquals(2, usage.deepestTemplate());
            assertEquals(
                    plan(mode, 1).documentBytes() + plan(mode, 2).documentBytes(),
                    usage.documentBytes());
            assertEquals(
                    1,
                    usage.continuationSegments()
                            + usage.selfRewrites()
                            + (mode == GraphEvolutionMode.EXECUTE_SUBGRAPH
                                            || mode == GraphEvolutionMode.PATCH_SCOPE
                                    ? 1
                                    : 0));
        }
    }
}
