package merak.agent;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class AgentGraphResponseContractTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode) {
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "n",
                                "tasks",
                                List.of(Map.of("type", UNIT.type(), "version", UNIT.version()))));
        return mode == GraphEvolutionMode.PATCH_SCOPE
                ? GraphEvolutionRequest.patch("plan", 0, GraphPatch.builder().addNode(node).build())
                : new GraphEvolutionRequest(
                        "plan",
                        mode,
                        0,
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(node.asMap())))),
                        Values.empty(),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null);
    }

    private static AgentDefinition definition(
            GraphEvolutionMode mode, int bytes, AtomicInteger calls) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration -> {
                                    calls.incrementAndGet();
                                    throw new AssertionError(
                                            "Response validation cannot construct tasks");
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(bytes)
                                        .build())
                        .build();
        return new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            calls.incrementAndGet();
                            throw new AssertionError("Response validation cannot call the model");
                        },
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty())
                .withGraphPolicy(AgentGraphPolicy.of(policy));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void
            responsesRequireAnExplicitModeAndRespectTheExactHostDocumentByteLimitWithoutExecutingAnything(
                    GraphEvolutionMode mode) {
        var calls = new AtomicInteger();
        var plan = plan(mode);
        var action = new AgentAction.EvolveGraph(plan);
        var exact = AgentResponseContract.of(definition(mode, plan.documentBytes(), calls));
        assertDoesNotThrow(() -> exact.validate(action));
        var tooSmall = AgentResponseContract.of(definition(mode, plan.documentBytes() - 1, calls));
        assertThrows(AgentBudgetExceededException.class, () -> tooSmall.validate(action));
        for (var forbidden : GraphEvolutionMode.values())
            if (forbidden != mode) {
                var error =
                        assertThrows(
                                AgentExecutionException.class,
                                () -> exact.validate(new AgentAction.EvolveGraph(plan(forbidden))));
                assertEquals("GRAPH_MODE_NOT_ALLOWED", error.getMessage());
            }
        var disabled =
                AgentResponseContract.of(AgentContractTest.definition(AgentLimits.defaults()));
        assertEquals(
                "GRAPH_PLANS_DISABLED",
                assertThrows(AgentExecutionException.class, () -> disabled.validate(action))
                        .getMessage());
        assertEquals(0, calls.get());
    }
}
