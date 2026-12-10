package merak.agent;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.BigInteger;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentBudgetCheckpointTest {
    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(5)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .maxInFlightRequests(3)
                .maxTokens(100)
                .modelTokenReservation(20)
                .maxEstimatedCostMicros(100)
                .modelCostReservationMicros(10)
                .build();
    }

    private static Values jdbc(Values checkpoint) {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var id = UUID.randomUUID();
        var run =
                new StoredRun(
                        id,
                        0,
                        1,
                        new GraphReference("agent", "1", 1, "a".repeat(64), "handlers.1"),
                        new TaskReference("agent.session", "1"),
                        Instant.now(),
                        Optional.empty(),
                        RunState.WAITING,
                        false,
                        checkpoint);
        try (var store = new JdbcRunStore(source)) {
            store.initialize();
            assertTrue(store.create(run));
            return store.load(id).orElseThrow().checkpoint();
        }
    }

    @Test
    void jdbcRoundTripRetainsStableReservationsPlannedActiveUnknownAndSpentUsage() {
        var tool = AgentContractTest.tool("lookup", 3, 1);
        var original = new AgentBudget(limits());
        var settled = original.reserveModel();
        settled.settle(new ModelResponse.Usage(7, 4, 5));
        var model = original.reserveModel();
        assertTrue(model.confirmStopped());
        var leases = original.reserveTools(List.of(tool, tool));
        leases.get(0).startTool();
        var checkpoint = jdbc(original.checkpoint());
        var restored = AgentBudget.restore(limits(), List.of(tool), checkpoint);
        assertEquals(original.snapshot(), restored.snapshot());
        assertEquals(checkpoint, restored.checkpoint());
        assertTrue(restored.reservation(settled.id()).isEmpty());
        assertTrue(
                restored.reservation(model.id())
                        .orElseThrow()
                        .settle(new ModelResponse.Usage(6, 1, 2)));
        assertTrue(restored.reservation(leases.get(0).id()).orElseThrow().settleTool());
        restored.reservation(leases.get(1).id()).orElseThrow().startTool();
        assertTrue(restored.reservation(leases.get(1).id()).orElseThrow().settleTool());
        assertEquals(BigInteger.valueOf(18), restored.snapshot().spentTokens());
        assertEquals(BigInteger.valueOf(13), restored.snapshot().spentEstimatedCostMicros());
        assertEquals(0, restored.snapshot().inFlightRequests());
        assertEquals(0, restored.snapshot().uncertainRequests());
        assertEquals(BigInteger.valueOf(20), original.snapshot().reservedTokens());
        assertEquals(1, original.snapshot().inFlightRequests());
        var next = restored.reserveModel();
        assertTrue(next.id() > leases.get(1).id());
        assertEquals(3, restored.snapshot().modelCalls());
        var again = AgentBudget.restore(limits(), List.of(tool), jdbc(restored.checkpoint()));
        assertEquals(restored.snapshot(), again.snapshot());
    }

    @Test
    void sealedUnknownReservationsKeepFeesUntilActualSettlementAfterRestore() {
        var tool = AgentContractTest.tool("lookup", 9, 1);
        var budget = new AgentBudget(limits());
        var model = budget.reserveModel();
        var tools = budget.reserveTools(List.of(tool, tool));
        tools.get(0).startTool();
        budget.close();
        var restored = AgentBudget.restore(limits(), List.of(tool), jdbc(budget.checkpoint()));
        assertEquals(budget.snapshot(), restored.snapshot());
        assertTrue(restored.reservation(tools.get(1).id()).isEmpty());
        assertThrows(AgentBudgetExceededException.class, restored::reserveModel);
        assertTrue(restored.reservation(model.id()).orElseThrow().confirmStopped());
        assertEquals(BigInteger.valueOf(19), restored.snapshot().reservedEstimatedCostMicros());
        assertTrue(
                restored.reservation(model.id())
                        .orElseThrow()
                        .settle(new ModelResponse.Usage(8, 2, 3)));
        assertTrue(restored.reservation(tools.get(0).id()).orElseThrow().settleTool());
        assertEquals(BigInteger.valueOf(12), restored.snapshot().spentEstimatedCostMicros());
        assertTrue(restored.snapshot().sealed());
    }

    @Test
    void actualOverreportedUsageSurvivesWithBigIntegerPrecisionAndSealedBudget() {
        var budget = new AgentBudget(limits());
        var model = budget.reserveModel();
        assertThrows(
                AgentBudgetExceededException.class,
                () ->
                        model.settle(
                                new ModelResponse.Usage(
                                        Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE)));
        var restored = AgentBudget.restore(limits(), List.of(), jdbc(budget.checkpoint()));
        assertEquals(budget.snapshot(), restored.snapshot());
        assertTrue(restored.snapshot().sealed());
        assertEquals(
                BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO),
                restored.snapshot().spentTokens());
        assertThrows(AgentBudgetExceededException.class, restored::reserveModel);
    }

    @Test
    void limitOrToolContractDriftDoesNotRestoreBudgetWithFreshAllowances() {
        var budget = new AgentBudget(limits());
        var tool = AgentContractTest.tool("lookup", 9, 1);
        budget.reserveTools(List.of(tool));
        var checkpoint = budget.checkpoint();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentBudget.restore(
                                limits().toBuilder().maxTokens(1000).build(),
                                List.of(tool),
                                checkpoint));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentBudget.restore(limits(), List.of(), checkpoint));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentBudget.restore(
                                limits(),
                                List.of(AgentContractTest.tool("lookup", 8, 1)),
                                checkpoint));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentBudget.restore(
                                limits(),
                                List.of(AgentContractTest.tool("lookup", 9, 2)),
                                checkpoint));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentBudget.restore(limits(), List.of(tool, tool), checkpoint));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format",
                "extra",
                "lastId",
                "usage",
                "negativeId",
                "duplicate",
                "negativeCost",
                "modelCost",
                "modelConcurrency",
                "plannedModel",
                "settled",
                "unknownAck",
                "sealedActive",
                "unknownField",
                "missingField"
            })
    void corruptBudgetDocumentsAreRejectedWithoutHostPayloadOrPartialState(String mode) {
        var budget = new AgentBudget(limits());
        budget.reserveModel();
        var document = new LinkedHashMap<>(budget.checkpoint().asMap());
        var rows = new ArrayList<>(budget.checkpoint().require("reservations", List.class));
        var row = new LinkedHashMap<String, Object>((Map<String, Object>) rows.get(0));
        switch (mode) {
            case "format" -> document.put("formatVersion", 2);
            case "extra" -> document.put("private_payload", "secret");
            case "lastId" -> document.put("lastReservationId", 0L);
            case "usage" -> {
                var usage =
                        new LinkedHashMap<>(AgentDocuments.object(document.get("usage")).asMap());
                usage.put("reservedTokens", BigInteger.ZERO);
                document.put("usage", usage);
            }
            case "negativeId" -> row.put("id", -1);
            case "duplicate" -> rows.add(row);
            case "negativeCost" -> row.put("cost", -1);
            case "modelCost" -> row.put("cost", 0);
            case "modelConcurrency" -> row.put("concurrency", 1);
            case "plannedModel" -> row.put("state", "PLANNED");
            case "settled" -> row.put("state", "SETTLED");
            case "unknownAck" -> row.put("state", "ACKNOWLEDGED");
            case "sealedActive" -> {
                var usage =
                        new LinkedHashMap<>(AgentDocuments.object(document.get("usage")).asMap());
                usage.put("sealed", true);
                document.put("usage", usage);
            }
            case "unknownField" -> row.put("private_payload", "secret");
            case "missingField" -> row.remove("tokens");
            default -> throw new AssertionError(mode);
        }
        rows.set(0, row);
        document.put("reservations", rows);
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> AgentBudget.restore(limits(), List.of(), Values.copyOf(document)));
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("secret"));
        assertEquals(1, budget.snapshot().modelCalls());
        assertEquals(BigInteger.valueOf(20), budget.snapshot().reservedTokens());
    }
}
