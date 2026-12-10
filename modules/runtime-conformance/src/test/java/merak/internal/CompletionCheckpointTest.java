package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class CompletionCheckpointTest {
    private static Values typed() {
        var values = new merak.core.base.ValueMap();
        values.setObject(7L);
        values.setObject("n", new BigDecimal("1.00"));
        return Values.from(values);
    }

    private static AttemptIdentity source() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/outer/", "plan", 3, 2),
                4,
                UUID.randomUUID(),
                1,
                7);
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode) {
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "unit",
                                "tasks",
                                List.of(Map.of("type", "unit", "version", "1"))));
        return new GraphEvolutionRequest(
                "plan",
                mode,
                mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 0,
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? null
                        : GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(node.asMap())))),
                mode == GraphEvolutionMode.PATCH_SCOPE ? Values.empty() : typed(),
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphPatch.builder().addNode(node).build()
                        : null,
                mode == GraphEvolutionMode.PATCH_SCOPE ? UUID.randomUUID() : null,
                GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME,
                Instant.parse("2030-01-01T00:00:00Z"));
    }

    private static ExecutionProtocol.NodeCompleted completion(
            AttemptIdentity source, GraphEvolutionRequest request) {
        return new ExecutionProtocol.NodeCompleted(
                UUID.randomUUID(),
                source,
                typed(),
                typed(),
                null,
                true,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(request));
    }

    private static Values with(Values value, String key, Object next) {
        var data = new LinkedHashMap<>(value.asMap());
        data.put(key, next);
        return Values.copyOf(data);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void originalRequestAndStagedValuesSurviveJdbcAndTwoOwnershipChanges(GraphEvolutionMode mode) {
        var source = source();
        var request = request(mode);
        var message = completion(source, request);
        var encoded = Values.copyOf(CompletionCheckpoint.encode(message, null));
        var restored =
                CompletionCheckpoint.decode(
                        EvolutionOperationsCheckpointTest.stored(source.node().runId(), encoded)
                                .asMap(),
                        1,
                        2);
        assertEquals(message.eventId(), restored.eventId());
        assertEquals(CheckpointValues.owned(source, 2), restored.attempt());
        assertEquals(request, restored.evolution().orElseThrow());
        assertEquals(request.proposalHash(), restored.evolution().orElseThrow().proposalHash());
        assertEquals(typed(), restored.output());
        assertEquals(typed(), restored.result());
        assertTrue(restored.retryEligible());
        var again =
                CompletionCheckpoint.decode(
                        EvolutionOperationsCheckpointTest.stored(
                                        source.node().runId(),
                                        Values.copyOf(CompletionCheckpoint.encode(restored, null)))
                                .asMap(),
                        2,
                        3);
        assertEquals(CheckpointValues.owned(source, 3), again.attempt());
        assertEquals(request, again.evolution().orElseThrow());
        assertEquals(typed(), again.result());
        assertTrue(again.fanOut().isEmpty());
        assertTrue(again.loop().isEmpty());
        assertTrue(again.waitForEvent().isEmpty());
    }

    @Test
    void ordinaryCompletionKeepsTheOriginalFieldsSelectionAndSafeFailureDiagnostic() {
        var source = source();
        var message =
                new ExecutionProtocol.NodeCompleted(
                        UUID.randomUUID(),
                        source,
                        typed(),
                        typed(),
                        new IllegalStateException("private-message"),
                        false,
                        Optional.of(Set.of("ok")));
        var encoded = CompletionCheckpoint.encode(message, RetryPolicy.FailureKind.FAILURE);
        assertEquals(
                Set.of(
                        "eventId",
                        "attempt",
                        "output",
                        "result",
                        "failure",
                        "retryEligible",
                        "selection"),
                encoded.keySet());
        assertFalse(encoded.toString().contains("private-message"));
        var restored = CompletionCheckpoint.decode(encoded, 1, 4);
        assertEquals(Set.of("ok"), restored.selection().orElseThrow());
        assertFalse(restored.retryEligible());
        assertTrue(restored.evolution().isEmpty());
        assertInstanceOf(CheckpointFailure.class, restored.failure());
        assertNull(restored.failure().getCause());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "unknown",
                "future_epoch",
                "same_epoch",
                "selection",
                "failure",
                "empty_request",
                "request_unknown",
                "request_version",
                "duplicate_selection"
            })
    void invalidStagedControlCannotBecomeARecoveredRequest(String corruption) {
        var source = source();
        var data =
                Values.copyOf(
                        CompletionCheckpoint.encode(
                                completion(source, request(GraphEvolutionMode.EXECUTE_SUBGRAPH)),
                                null));
        var request = CheckpointValues.object(CheckpointValues.get(data, "evolution"));
        var changed =
                switch (corruption) {
                    case "unknown" -> with(data, "private", "marker");
                    case "future_epoch" ->
                            with(
                                    data,
                                    "attempt",
                                    CheckpointValues.attempt(CheckpointValues.owned(source, 2)));
                    case "selection" -> with(data, "selection", List.of(List.of("ok")));
                    case "failure" ->
                            with(
                                    data,
                                    "failure",
                                    CheckpointFailure.encode(
                                            new IllegalStateException("private-marker"), null));
                    case "empty_request" -> with(data, "evolution", Map.of());
                    case "request_unknown" ->
                            with(data, "evolution", with(request, "unknown", true).asMap());
                    case "request_version" ->
                            with(data, "evolution", with(request, "formatVersion", 2).asMap());
                    case "duplicate_selection" ->
                            with(data, "selection", List.of(List.of("ok", "ok")));
                    default -> data;
                };
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                CompletionCheckpoint.decode(
                                        changed.asMap(),
                                        1,
                                        corruption.equals("same_epoch") ? 1 : 3));
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("private"));
    }
}
