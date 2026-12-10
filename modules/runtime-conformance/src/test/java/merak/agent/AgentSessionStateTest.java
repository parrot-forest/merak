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

class AgentSessionStateTest {
    static final String CONTRACT = "a".repeat(64), REQUEST = "b".repeat(64);

    static AgentLimits limits() {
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

    static ToolDescriptor tool() {
        return AgentContractTest.tool("lookup", 3, 2);
    }

    static ToolCall call(String id) {
        return new ToolCall(id, tool().reference(), Values.of("query", id));
    }

    static AgentSessionState session() {
        return new AgentSessionState(CONTRACT, limits(), List.of(tool()));
    }

    static AgentSessionState restore(Values data) {
        return AgentSessionState.restore(CONTRACT, limits(), List.of(tool()), data);
    }

    static Values jdbc(Values data) {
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
                        data);
        try (var store = new JdbcRunStore(source)) {
            store.initialize();
            assertTrue(store.create(run));
            return store.load(id).orElseThrow().checkpoint();
        }
    }

    @Test
    void repeatedModelAndBatchReservationsAfterJdbcRestoreDoNotChargeTwice() {
        var session = session();
        var model = session.reserveModel("model.round.0", REQUEST);
        var calls = List.of(call("one"), call("two"));
        var batch = session.reserveTools("round.0", calls);
        var restored = restore(jdbc(session.checkpoint()));
        var usage = restored.usage();
        assertEquals(model, restored.reserveModel("model.round.0", REQUEST));
        assertEquals(batch, restored.reserveTools("round.0", calls));
        assertEquals(usage, restored.usage());
        assertEquals(1, usage.modelCalls());
        assertEquals(2, usage.toolCalls());
        assertEquals(BigInteger.valueOf(16), usage.reservedEstimatedCostMicros());
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.reserveModel("model.round.0", "c".repeat(64)));
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.reserveTools("round.0", List.of(call("two"), call("one"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.reserveTools("round.0", List.of(call("one"))));
        assertEquals(usage, restored.usage());
    }

    @Test
    void startedOperationCannotBeStartedAgainAndCompletedResultCanBeReusedAfterRestore() {
        var session = session();
        var operation = session.reserveModel("model", REQUEST);
        session.start(operation.key());
        var started = restore(jdbc(session.checkpoint()));
        assertThrows(IllegalStateException.class, () -> started.start(operation.key()));
        var usage = new ModelResponse.Usage(7, 4, 5);
        var result = AgentActionCodec.toValues(new AgentAction.Finish(Values.of("answer", 42)));
        var completed = started.complete(operation.key(), usage, result);
        var restored = restore(jdbc(started.checkpoint()));
        assertEquals(completed, restored.operation(operation.key()).orElseThrow());
        assertEquals(completed, restored.complete(operation.key(), usage, result));
        assertEquals(BigInteger.valueOf(11), restored.usage().spentTokens());
        assertEquals(0, restored.usage().inFlightRequests());
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.complete(operation.key(), new ModelResponse.Usage(1, 1, 1), result));
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.complete(operation.key(), usage, Values.of("answer", 0)));
        assertEquals(1, restored.usage().modelCalls());
    }

    @Test
    void unknownAndStoppedRequestsRetainFeesUntilReportedUsageWhileCloseCancelsUnstartedItems() {
        var session = session();
        var model = session.reserveModel("model", REQUEST);
        session.start(model.key());
        var batch = session.reserveTools("batch", List.of(call("a"), call("b")));
        session.start(batch.get(0).key());
        session.unknown(model.key(), true);
        session.close();
        var restored = restore(jdbc(session.checkpoint()));
        assertTrue(restored.usage().sealed());
        assertEquals(2, restored.usage().uncertainRequests());
        assertEquals(1, restored.usage().inFlightRequests());
        assertEquals(BigInteger.valueOf(13), restored.usage().reservedEstimatedCostMicros());
        assertEquals(
                AgentSessionState.Phase.CANCELLED,
                restored.operation(batch.get(1).key()).orElseThrow().phase());
        assertThrows(IllegalStateException.class, () -> restored.start(batch.get(1).key()));
        assertThrows(
                AgentBudgetExceededException.class, () -> restored.reserveModel("new", REQUEST));
        restored.complete(model.key(), new ModelResponse.Usage(5, 2, 4), Values.of("answer", 42));
        restored.complete(
                batch.get(0).key(), new ModelResponse.Usage(0, 0, 3), Values.of("value", 42));
        assertEquals(BigInteger.valueOf(7), restored.usage().spentTokens());
        assertEquals(BigInteger.valueOf(7), restored.usage().spentEstimatedCostMicros());
        assertEquals(0, restored.usage().uncertainRequests());
        assertEquals(restored.checkpoint(), restore(jdbc(restored.checkpoint())).checkpoint());
    }

    @Test
    void overreportedActualUsageIsCommittedWithResultAndSealsOtherPlannedReservations() {
        var session = session();
        var model = session.reserveModel("model", REQUEST);
        session.start(model.key());
        session.reserveTools("batch", List.of(call("a")));
        var result =
                session.complete(
                        model.key(),
                        new ModelResponse.Usage(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE),
                        Values.of("answer", 42));
        assertTrue(result.budgetExceeded());
        var restored = restore(jdbc(session.checkpoint()));
        assertEquals(session.usage(), restored.usage());
        assertTrue(restored.usage().sealed());
        assertEquals(
                BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO),
                restored.usage().spentTokens());
        assertEquals(BigInteger.ZERO, restored.usage().reservedEstimatedCostMicros());
    }

    @Test
    void closeBeforeDispatchRefundsKnownUnstartedModelWithoutForgettingCallIdentity() {
        var session = session();
        session.reserveModel("model", REQUEST);
        session.close();
        var restored = restore(jdbc(session.checkpoint()));
        assertEquals(1, restored.usage().modelCalls());
        assertEquals(0, restored.usage().uncertainRequests());
        assertEquals(BigInteger.ZERO, restored.usage().reservedTokens());
        assertEquals(
                AgentSessionState.Phase.CANCELLED, restored.reserveModel("model", REQUEST).phase());
        assertThrows(IllegalStateException.class, () -> restored.start("model"));
    }

    @Test
    void toolOverreportCancelsUnstartedModelAndOtherToolsButRetainsActiveUnknownRequest() {
        var session = session();
        session.reserveModel("unstarted", REQUEST);
        var active = session.reserveModel("active", REQUEST);
        session.start(active.key());
        var batch = session.reserveTools("batch", List.of(call("one"), call("two")));
        session.start(batch.get(0).key());
        assertTrue(
                session.complete(
                                batch.get(0).key(),
                                new ModelResponse.Usage(0, 0, 200),
                                Values.of("answer", 42))
                        .budgetExceeded());
        var restored = restore(jdbc(session.checkpoint()));
        assertEquals(1, restored.usage().uncertainRequests());
        assertEquals(BigInteger.valueOf(200), restored.usage().spentEstimatedCostMicros());
        assertEquals(BigInteger.valueOf(10), restored.usage().reservedEstimatedCostMicros());
        assertEquals(
                AgentSessionState.Phase.CANCELLED,
                restored.operation("unstarted").orElseThrow().phase());
        assertEquals(
                AgentSessionState.Phase.CANCELLED,
                restored.operation(batch.get(1).key()).orElseThrow().phase());
        assertEquals(
                AgentSessionState.Phase.UNKNOWN,
                restored.operation("active").orElseThrow().phase());
        restored.complete("active", new ModelResponse.Usage(1, 0, 2), Values.empty());
        assertEquals(BigInteger.valueOf(202), restored.usage().spentEstimatedCostMicros());
        assertEquals(restored.usage(), restore(jdbc(restored.checkpoint())).usage());
    }

    @Test
    void storedToolArgumentsAndResultsAreDeepFrozenAndCannotBeReplacedThroughInputAliases() {
        var arguments = new LinkedHashMap<String, Object>();
        var nested = new ArrayList<>(List.of("one"));
        arguments.put("nested", nested);
        var call = new ToolCall("call", tool().reference(), Values.copyOf(arguments));
        var session = session();
        var operation = session.reserveTools("batch", List.of(call)).get(0);
        nested.add("private_payload");
        arguments.clear();
        assertEquals(
                List.of("one"),
                operation.call().orElseThrow().arguments().require("nested", List.class));
        session.start(operation.key());
        var result = new LinkedHashMap<String, Object>();
        var output = new ArrayList<>(List.of(42));
        result.put("values", output);
        var completed =
                session.complete(
                        operation.key(), new ModelResponse.Usage(0, 0, 3), Values.copyOf(result));
        output.add(99);
        result.clear();
        assertEquals(List.of(42), completed.result().require("values", List.class));
        assertThrows(
                UnsupportedOperationException.class,
                () -> completed.result().require("values", List.class).add(0));
        assertEquals(session.checkpoint(), restore(jdbc(session.checkpoint())).checkpoint());
    }

    @Test
    void wholeBatchIsRejectedBeforeAnyReservationWhenBudgetOrInputValidationFails() {
        var limits = limits().toBuilder().maxEstimatedCostMicros(10).build();
        var session = new AgentSessionState(CONTRACT, limits, List.of(tool()));
        session.reserveModel("model", REQUEST);
        var before = session.checkpoint();
        assertThrows(
                AgentBudgetExceededException.class,
                () -> session.reserveTools("batch", List.of(call("a"), call("b"))));
        assertEquals(before, session.checkpoint());
        assertThrows(
                IllegalArgumentException.class,
                () -> session.reserveTools("batch", List.of(call("a"), call("a"))));
        assertEquals(before, session.checkpoint());
        assertThrows(
                IllegalStateException.class,
                () -> session.complete("model", new ModelResponse.Usage(0, 0, 0), Values.empty()));
        assertEquals(before, session.checkpoint());
    }

    @Test
    void activeSettlementCannotReserveOrStartButCanRecordUsageForAnExistingOperation() {
        var session = session();
        var model = session.reserveModel("model", REQUEST);
        var batch = session.reserveTools("batch", List.of(call("one")));
        session.start(model.key());
        session.restrictToSettlement();
        var before = session.checkpoint();
        assertEquals(model.reservationId(), session.reserveModel("model", REQUEST).reservationId());
        assertEquals(batch, session.reserveTools("batch", List.of(call("one"))));
        assertThrows(IllegalStateException.class, () -> session.reserveModel("new", REQUEST));
        assertThrows(
                IllegalStateException.class,
                () -> session.reserveTools("new", List.of(call("one"))));
        assertThrows(IllegalStateException.class, () -> session.start(batch.get(0).key()));
        assertEquals(before, session.checkpoint());
        session.unknown("model", true);
        session.complete("model", new ModelResponse.Usage(7, 4, 5), Values.of("answer", 42));
        assertEquals(BigInteger.valueOf(11), session.usage().spentTokens());
        assertFalse(session.usage().sealed());
        assertEquals(1, session.usage().modelCalls());
        assertEquals(1, session.usage().toolCalls());
    }

    @Test
    void stableSdkOperationKeySurvivesAttemptAndEpochChangesAndSeparatesRunsPathsNodesAndRounds() {
        var run = UUID.randomUUID();
        var node = new NodeIdentity(run, "/loop/one", "model", 1, 0);
        var key = AgentCallContext.operationKey(node);
        var context1 =
                new AsyncTaskContext(
                        new AttemptIdentity(node, 1, UUID.randomUUID(), 1, 1),
                        Values.empty(),
                        Values.empty(),
                        Map.of(),
                        Values.empty(),
                        Values.empty(),
                        Values.empty(),
                        () -> false,
                        ignored -> () -> {},
                        () -> false,
                        java.util.Set.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty(),
                        java.util.Set.of(),
                        java.util.Set.of(),
                        merak.api.TaskEventSink.unavailable());
        var context2 =
                new AsyncTaskContext(
                        new AttemptIdentity(node, 2, UUID.randomUUID(), 4, 19),
                        Values.empty(),
                        Values.empty(),
                        Map.of(),
                        Values.empty(),
                        Values.empty(),
                        Values.empty(),
                        () -> false,
                        ignored -> () -> {},
                        () -> false,
                        java.util.Set.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty(),
                        java.util.Set.of(),
                        java.util.Set.of(),
                        merak.api.TaskEventSink.unavailable());
        assertEquals(
                key,
                new AgentCallContext(
                                context1,
                                () -> false,
                                CancellationCapability.REQUEST_ONLY,
                                AgentCallContext.operationKey(context1.attemptIdentity().node()))
                        .operationKey());
        assertEquals(
                key,
                new AgentCallContext(
                                context2,
                                () -> false,
                                CancellationCapability.REQUEST_ONLY,
                                AgentCallContext.operationKey(context2.attemptIdentity().node()))
                        .operationKey());
        var keys =
                Set.of(
                        key,
                        AgentCallContext.operationKey(
                                new NodeIdentity(
                                        UUID.randomUUID(), node.path(), node.nodeId(), 1, 0)),
                        AgentCallContext.operationKey(
                                new NodeIdentity(run, "/loop/two", node.nodeId(), 1, 0)),
                        AgentCallContext.operationKey(
                                new NodeIdentity(run, node.path(), "tool", 1, 0)),
                        AgentCallContext.operationKey(
                                new NodeIdentity(run, node.path(), node.nodeId(), 2, 0)));
        assertEquals(5, keys.size());
        assertTrue(key.matches("merak\\.operation\\.v2\\.[a-f0-9]{64}"));
    }

    @Test
    void intentBindsActualAttemptAndSurvivesJdbcWithKnownNotInvokedRefundAfterClose() {
        var session = session();
        var node = NodeIdentity.root(UUID.randomUUID(), "model");
        var attempt = new AttemptIdentity(node, 1, UUID.randomUUID(), 7, 19);
        String key = AgentCallContext.operationKey(node);
        session.reserveModel(key, REQUEST);
        session.start(key, attempt);
        session.close();
        var restored = restore(jdbc(session.checkpoint()));
        assertEquals(attempt, restored.intent(key).orElseThrow());
        assertEquals(
                AgentSessionState.Phase.UNKNOWN, restored.operation(key).orElseThrow().phase());
        restored.notInvoked(key);
        var refunded = restore(jdbc(restored.checkpoint()));
        assertEquals(
                AgentSessionState.Phase.CANCELLED, refunded.operation(key).orElseThrow().phase());
        assertEquals(attempt, refunded.intent(key).orElseThrow());
        assertEquals(BigInteger.ZERO, refunded.usage().reservedTokens());
        assertEquals(0, refunded.usage().uncertainRequests());
        assertEquals(0, refunded.usage().inFlightRequests());
    }

    @Test
    void graphNodeGenerationsHaveDistinctSdkKeysAndTheirActualIntentSurvivesJdbc() {
        var session = session();
        var first = NodeIdentity.root(UUID.randomUUID(), "model");
        var next =
                new NodeIdentity(first.runId(), first.path(), first.nodeId(), first.iteration(), 2);
        String key = AgentCallContext.operationKey(next);
        assertNotEquals(AgentCallContext.operationKey(first), key);
        assertTrue(key.startsWith("merak.operation.v2."));
        var attempt = new AttemptIdentity(next, 1, UUID.randomUUID(), 0, 9);
        session.reserveModel(key, REQUEST);
        session.start(key, attempt);
        var restored = restore(jdbc(session.checkpoint()));
        assertEquals(attempt, restored.intent(key).orElseThrow());
        assertEquals(session.usage(), restored.usage());
    }

    @Test
    void zeroGenerationAndQueryFlagsAreRequiredRatherThanReconstructed() {
        var session = session();
        var node = new NodeIdentity(UUID.randomUUID(), "/", "model", 0, 0);
        var key = AgentCallContext.operationKey(node);
        var attempt = new AttemptIdentity(node, 1, UUID.randomUUID(), 0, 1);
        session.reserveModel(key, REQUEST);
        session.start(key, attempt);
        var original = session.checkpoint();
        var intents = AgentDocuments.object(original.get("intents").orElseThrow());
        var intent = AgentDocuments.object(intents.get(key).orElseThrow());
        assertEquals(0L, intent.get("generation").orElseThrow());
        assertEquals(false, intent.get("query").orElseThrow());
        assertEquals(attempt, restore(jdbc(original)).intent(key).orElseThrow());
        for (String field : List.of("generation", "query")) {
            var incomplete = new LinkedHashMap<>(intent.asMap());
            incomplete.remove(field);
            var changed = new LinkedHashMap<>(original.asMap());
            changed.put("intents", Map.of(key, incomplete));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> restore(jdbc(Values.copyOf(changed))),
                    field);
        }
    }

    @Test
    void oldSessionFormatsAreRejectedWithoutInventingAttemptEvidence() {
        var session = session();
        session.reserveModel("model", REQUEST);
        var original = session.checkpoint();
        for (int version = 1; version <= 6; version++) {
            var previous = new LinkedHashMap<>(original.asMap());
            previous.put("formatVersion", version);
            assertThrows(
                    IllegalArgumentException.class, () -> restore(jdbc(Values.copyOf(previous))));
        }
        var restored = restore(jdbc(original));
        assertEquals(session.usage(), restored.usage());
        assertTrue(restored.intent("model").isEmpty());
        assertEquals(7, restored.checkpoint().require("formatVersion", Integer.class));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "orphan",
                "wrongModelNode",
                "invalidNumber",
                "extra",
                "planned",
                "mixedRuns"
            })
    void malformedOrUnrelatedIntentIsRejectedBeforeUse(String kind) {
        var session = session();
        var node = NodeIdentity.root(UUID.randomUUID(), "model");
        var attempt = new AttemptIdentity(node, 1, UUID.randomUUID(), 1, 1);
        String key = AgentCallContext.operationKey(node);
        session.reserveModel(key, REQUEST);
        session.start(key, attempt);
        var tool = session.reserveTools("batch", List.of(call("one"))).get(0);
        session.start(
                tool.key(),
                new AttemptIdentity(
                        new NodeIdentity(node.runId(), "/tool", "invoke", 0, 0),
                        1,
                        UUID.randomUUID(),
                        1,
                        2));
        var data = new LinkedHashMap<>(session.checkpoint().asMap());
        var intents = new LinkedHashMap<>((Map<String, Object>) data.get("intents"));
        var row = new LinkedHashMap<>((Map<String, Object>) intents.get(key));
        switch (kind) {
            case "orphan" -> {
                intents.put("orphan", row);
            }
            case "wrongModelNode" -> row.put("node", "different");
            case "invalidNumber" -> row.put("number", 0);
            case "extra" -> row.put("private_payload", "secret");
            case "planned" -> {
                var rows = new ArrayList<>((List<Object>) data.get("operations"));
                var operation = new LinkedHashMap<>((Map<String, Object>) rows.get(0));
                operation.put("phase", "PLANNED");
                rows.set(0, operation);
                data.put("operations", rows);
            }
            case "mixedRuns" -> {
                var toolIntent = new LinkedHashMap<>((Map<String, Object>) intents.get(tool.key()));
                toolIntent.put("run", UUID.randomUUID().toString());
                intents.put(tool.key(), toolIntent);
            }
            default -> throw new AssertionError(kind);
        }
        intents.put(key, row);
        data.put("intents", intents);
        assertThrows(IllegalArgumentException.class, () -> restore(Values.copyOf(data)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format",
                "contract",
                "extra",
                "duplicateKey",
                "duplicateId",
                "gapId",
                "phase",
                "unreported",
                "result",
                "request",
                "missingBatch",
                "batchHash",
                "batchKeys",
                "spent",
                "orphan",
                "leasePhase",
                "overCapacity"
            })
    void corruptSessionOrReservationAssociationsAreRejected(String mode) {
        var session = session();
        session.reserveModel("model", REQUEST);
        session.reserveTools("batch", List.of(call("a")));
        var document = new LinkedHashMap<>(session.checkpoint().asMap());
        var rows = new ArrayList<>((List<Object>) document.get("operations"));
        var row = new LinkedHashMap<>((Map<String, Object>) rows.get(0));
        var budget = new LinkedHashMap<>((Map<String, Object>) document.get("budget"));
        switch (mode) {
            case "format" -> document.put("formatVersion", 99);
            case "contract" -> document.put("contract", "c".repeat(64));
            case "extra" -> document.put("private_payload", "secret");
            case "duplicateKey" -> rows.add(row);
            case "duplicateId" -> row.put("reservationId", 2L);
            case "gapId" -> row.put("reservationId", 999L);
            case "phase" -> row.put("phase", "DID_WHATEVER");
            case "unreported" -> row.put("phase", "SUCCEEDED");
            case "result" -> row.put("result", Map.of("private_payload", "secret"));
            case "request" -> {
                var tool = new LinkedHashMap<>((Map<String, Object>) rows.get(1));
                tool.put("requestHash", "c".repeat(64));
                rows.set(1, tool);
            }
            case "missingBatch" -> document.put("batches", Map.of());
            case "batchHash", "batchKeys" -> {
                var batches = new LinkedHashMap<>((Map<String, Object>) document.get("batches"));
                var batch = new LinkedHashMap<>((Map<String, Object>) batches.get("batch"));
                batch.put(
                        mode.equals("batchHash") ? "hash" : "keys",
                        mode.equals("batchHash") ? "c".repeat(64) : List.of("model"));
                batches.put("batch", batch);
                document.put("batches", batches);
            }
            case "spent" -> {
                var usage = new LinkedHashMap<>((Map<String, Object>) budget.get("usage"));
                usage.put("spentTokens", 1);
                budget.put("usage", usage);
            }
            case "orphan" -> rows.remove(1);
            case "leasePhase" -> row.put("phase", "STOPPED");
            case "overCapacity" -> {
                for (int i = 0; i < 20; i++) rows.add(row);
            }
            default -> throw new AssertionError(mode);
        }
        rows.set(0, row);
        document.put("operations", rows);
        document.put("budget", budget);
        var failure =
                assertThrows(
                        IllegalArgumentException.class, () -> restore(Values.copyOf(document)));
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("secret"));
        assertEquals(1, session.usage().modelCalls());
        assertEquals(1, session.usage().toolCalls());
    }
}
