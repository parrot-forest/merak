package merak.agent;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentGraphToolSessionTest {
    private static final String CONTRACT = "a".repeat(64), HASH = "b".repeat(64);

    private static ToolDescriptor tool() {
        return AgentSessionStateTest.tool();
    }

    private static ToolCall call(String id) {
        return AgentSessionStateTest.call(id);
    }

    private static AgentLimits limits() {
        return AgentSessionStateTest.limits().toBuilder()
                .maxTurns(2)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .build();
    }

    private static AgentSessionState state() {
        return new AgentSessionState(CONTRACT, limits(), List.of(tool()));
    }

    private static AgentSessionState restore(Values data) {
        return AgentSessionState.restore(
                CONTRACT, limits(), List.of(tool()), AgentSessionStateTest.jdbc(data));
    }

    private static void model(AgentSessionState state, String key) {
        state.reserveModel(key, HASH);
        state.start(key);
        state.complete(
                key,
                new ModelResponse.Usage(1, 1, 1),
                Values.of(
                        "action",
                        AgentActionCodec.toValues(new AgentAction.Continue(Values.empty()))
                                .asMap()));
    }

    @Test
    void emptyDirectAndModelTurnSessionsAlwaysRequireTheSameExplicitFields() {
        var empty = state();
        var direct = state();
        direct.reserveTools("direct", List.of(call("one")));
        var inTurn = state();
        model(inTurn, "model");
        inTurn.reserveToolsInTurn("graph", List.of(call("one")));
        var feedback = state();
        feedback.recordPlanFeedback("feedback", HASH, true, 1);
        for (var state : List.of(empty, direct, inTurn, feedback)) {
            var original = state.checkpoint();
            assertEquals(7, original.require("formatVersion", Integer.class));
            assertEquals(original, restore(original).checkpoint());
            for (String field :
                    List.of(
                            "batchMode",
                            "batchTurns",
                            "planFeedback",
                            "planFeedbackCount",
                            "planRepairs",
                            "intents")) {
                var incomplete = new LinkedHashMap<>(original.asMap());
                incomplete.remove(field);
                assertThrows(
                        IllegalArgumentException.class,
                        () -> restore(Values.copyOf(incomplete)),
                        field);
            }
            for (String mode : List.of("UNDECIDED", "DIRECT", "MODEL_TURN", "UNKNOWN")) {
                if (mode.equals(original.require("batchMode", String.class))) continue;
                var changed = new LinkedHashMap<>(original.asMap());
                changed.put("batchMode", mode);
                assertThrows(
                        IllegalArgumentException.class,
                        () -> restore(Values.copyOf(changed)),
                        mode);
            }
        }
    }

    @Test
    void directBatchesKeepTheirOriginalCapacityAfterJdbcWithoutUsingTheGraphBatchLimit() {
        var state = state();
        state.reserveTools("one", List.of(call("a")));
        state.reserveTools("two", List.of(call("b")));
        var restored = restore(state.checkpoint());
        var before = restored.checkpoint();
        assertEquals("DIRECT", before.require("batchMode", String.class));
        assertTrue(restored.batchTurns().isEmpty());
        assertThrows(
                AgentBudgetExceededException.class,
                () -> restored.reserveTools("three", List.of(call("c"))));
        assertEquals(before, restored.checkpoint());
    }

    @Test
    void manyGraphBatchesShareOneOriginalModelTurnAndSurviveJdbcWithoutChargingTwice() {
        var state = state();
        model(state, "model.0");
        for (int i = 0; i < 4; i++) state.reserveToolsInTurn("graph." + i, List.of(call("c" + i)));
        assertEquals(4, state.batchKeys().size());
        assertEquals(7, state.checkpoint().require("formatVersion", Integer.class));
        var restored = restore(state.checkpoint());
        var before = restored.checkpoint();
        for (int i = 0; i < 4; i++)
            restored.reserveToolsInTurn("graph." + i, List.of(call("c" + i)));
        assertEquals(before, restored.checkpoint());
        assertEquals(4, restored.usage().toolCalls());
        assertThrows(
                AgentBudgetExceededException.class,
                () -> restored.reserveToolsInTurn("overflow", List.of(call("new"))));
        assertEquals(before, restored.checkpoint());
        model(restored, "model.1");
        restored.reserveToolsInTurn("next.turn", List.of(call("next")));
        assertEquals("model.0", restored.batchTurns().get("graph.0"));
        assertEquals("model.1", restored.batchTurns().get("next.turn"));
        assertEquals(restored.checkpoint(), restore(restored.checkpoint()).checkpoint());
    }

    @Test
    void aGraphBatchNeedsTheActualCompletedModelAndCannotMixUnboundDirectBatches() {
        var state = state();
        assertThrows(
                IllegalArgumentException.class,
                () -> state.reserveToolsInTurn("graph", List.of(call("a"))));
        state.reserveModel("model", HASH);
        assertThrows(
                IllegalArgumentException.class,
                () -> state.reserveToolsInTurn("graph", List.of(call("a"))));
        state.start("model");
        assertThrows(
                IllegalArgumentException.class,
                () -> state.reserveToolsInTurn("graph", List.of(call("a"))));
        state.complete("model", new ModelResponse.Usage(1, 1, 1), Values.empty());
        state.reserveTools("legacy", List.of(call("old")));
        var before = state.checkpoint();
        assertThrows(
                IllegalArgumentException.class,
                () -> state.reserveToolsInTurn("graph", List.of(call("a"))));
        assertEquals(before, state.checkpoint());
        var graph = state();
        model(graph, "model");
        graph.reserveToolsInTurn("graph", List.of(call("a")));
        var saved = graph.checkpoint();
        assertThrows(
                IllegalArgumentException.class,
                () -> graph.reserveTools("graph", List.of(call("a"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> graph.reserveTools("other", List.of(call("a"))));
        assertEquals(saved, graph.checkpoint());
    }

    @Test
    void restoringRejectsMissingUnknownOrReassignedOriginalTurns() {
        var state = state();
        model(state, "model.0");
        state.reserveToolsInTurn("graph.0", List.of(call("a")));
        model(state, "model.1");
        state.reserveToolsInTurn("graph.1", List.of(call("b")));
        var original = state.checkpoint();
        for (Map<String, String> turns :
                List.of(
                        Map.<String, String>of(),
                        Map.of("graph.0", "model.0"),
                        Map.of("graph.0", "unknown", "graph.1", "model.1"),
                        Map.of("graph.0", "model.1", "graph.1", "model.1"),
                        Map.of("graph.0", "model.0", "graph.1", "model.0"),
                        Map.of(
                                "graph.0",
                                AgentSessionState.toolKey("graph.0", 0),
                                "graph.1",
                                "model.1"))) {
            var broken = new LinkedHashMap<>(original.asMap());
            broken.put("batchTurns", turns);
            assertThrows(IllegalArgumentException.class, () -> restore(Values.copyOf(broken)));
        }
        assertEquals(original, restore(original).checkpoint());
    }

    @Test
    void wholeBatchReservationChecksTheCumulativeTurnBeforeAnyNewLease() {
        var state = state();
        model(state, "model");
        state.reserveToolsInTurn("one", List.of(call("a"), call("b"), call("c")));
        var before = state.checkpoint();
        assertThrows(
                AgentBudgetExceededException.class,
                () -> state.reserveToolsInTurn("two", List.of(call("d"), call("e"))));
        assertEquals(before, state.checkpoint());
        state.reserveToolsInTurn("two", List.of(call("d")));
        assertEquals(4, state.usage().toolCalls());
        var restored = restore(state.checkpoint());
        restored.close();
        assertEquals(restored.checkpoint(), restore(restored.checkpoint()).checkpoint());
        assertEquals(0, restored.usage().reservedEstimatedCostMicros().signum());
        assertTrue(restored.usage().sealed());
    }

    @Test
    void parallelLimitIsSharedAcrossIndependentGraphToolBatchesAndRestoredLeases() {
        var limits = limits().toBuilder().maxParallelTools(1).build();
        var state = new AgentSessionState(CONTRACT, limits, List.of(tool()));
        model(state, "model");
        var one = state.reserveToolsInTurn("one", List.of(call("a"))).get(0);
        var two = state.reserveToolsInTurn("two", List.of(call("b"))).get(0);
        state.start(one.key());
        var before = state.checkpoint();
        assertThrows(AgentBudgetExceededException.class, () -> state.start(two.key()));
        assertEquals(before, state.checkpoint());
        var restored =
                AgentSessionState.restore(
                        CONTRACT, limits, List.of(tool()), AgentSessionStateTest.jdbc(before));
        assertThrows(AgentBudgetExceededException.class, () -> restored.start(two.key()));
        restored.complete(
                one.key(),
                new ModelResponse.Usage(0, 0, tool().estimatedCostReservationMicros()),
                Values.of("value", Map.of("answer", 42)));
        restored.start(two.key());
        assertEquals(1, restored.usage().inFlightRequests());
    }
}
