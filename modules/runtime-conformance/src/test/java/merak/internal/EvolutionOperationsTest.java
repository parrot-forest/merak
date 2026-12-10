package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionOperationsTest {
    private static GraphDocument document() {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "unit",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "unit", "version",
                                                                "1")))))));
    }

    private static GraphEvolutionRequest request(Values parameters) {
        return GraphEvolutionRequest.subgraph("same", document(), parameters);
    }

    @Test
    void reservesBeforeAcceptanceAndSameKeyReturnsTheOriginalPendingOrSettledEntry() {
        var operations = new EvolutionOperations();
        var request = request(Values.empty());
        assertTrue(operations.lookup("/", request, "policy").isEmpty());
        var entry = operations.reserve("/", request, "policy", 1);
        assertSame(entry, operations.lookup("/", request, "policy").orElseThrow());
        assertEquals(EvolutionOperations.State.VALIDATING, entry.state());
        entry.accept();
        var receipt =
                new GraphEvolutionResult(
                        "same",
                        request.mode(),
                        request.contentHash(),
                        Values.empty(),
                        Values.of("answer", 42),
                        merak.api.GraphEvolutionResult.Status.COMPLETED,
                        java.util.Optional.empty());
        entry.finish(receipt, null);
        assertSame(receipt, operations.lookup("/", request, "policy").orElseThrow().receipt());
        assertTrue(entry.terminal());
        assertThrows(IllegalStateException.class, entry::accept);
        assertThrows(IllegalStateException.class, () -> entry.finish(receipt, null));
    }

    @Test
    void modeRevisionTypedParametersAndCapabilityAreAllPartOfTheOperationIdentity() {
        var operations = new EvolutionOperations();
        var request = request(Values.of("number", 1));
        operations.reserve("/", request, "policy", 4);
        for (var different :
                List.of(
                        request(Values.of("number", 1L)),
                        request(Values.of("number", 2)),
                        new GraphEvolutionRequest(
                                "same",
                                GraphEvolutionMode.REWRITE_SELF,
                                0,
                                document(),
                                request.parameters(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null),
                        new GraphEvolutionRequest(
                                "same",
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                1,
                                document(),
                                request.parameters(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null))) {
            assertNotEquals(request.proposalHash(), different.proposalHash());
            assertEquals(
                    GraphEvolutionException.Reason.IDEMPOTENCY_CONFLICT,
                    assertThrows(
                                    GraphEvolutionException.class,
                                    () -> operations.lookup("/", different, "policy"))
                            .reason());
        }
        assertThrows(
                GraphEvolutionException.class,
                () -> operations.lookup("/", request, "anotherPolicy"));
        assertTrue(operations.lookup("/child/", request, "policy").isEmpty());
    }

    @Test
    void failedReservationsStayBoundedAndCannotBeChangedOrReservedTwice() {
        var operations = new EvolutionOperations();
        var request = request(Values.empty());
        var entry = operations.reserve("/", request, "policy", 1);
        var failure = new GraphEvolutionException(GraphEvolutionException.Reason.INVALID_DOCUMENT);
        entry.finish(null, failure);
        assertSame(failure, operations.lookup("/", request, "policy").orElseThrow().failure());
        assertThrows(
                GraphEvolutionException.class,
                () -> operations.reserve("/another/", request, "policy", 1));
        assertThrows(
                IllegalStateException.class, () -> operations.reserve("/", request, "policy", 2));
        assertEquals(EvolutionOperations.State.FAILED, entry.state());
    }

    @Test
    void proposalHashIncludesTheDefaultSlotAndDoesNotConfuseItWithANamedValue() {
        var values = new merak.core.base.ValueMap();
        values.setObject(7);
        assertNotEquals(
                request(Values.from(values)).proposalHash(),
                request(Values.of("value", 7)).proposalHash());
        assertEquals(
                request(Values.empty()).proposalHash(), request(Values.empty()).proposalHash());
    }

    @Test
    void proposalHashIsStableAcrossFreshJvmMapIterationSeeds() throws Exception {
        String expected = stableRequest().proposalHash();
        for (int i = 0; i < 3; i++) {
            var process =
                    new ProcessBuilder(
                                    java.nio.file.Path.of(
                                                    System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    EvolutionOperationsTest.class.getName())
                            .redirectError(ProcessBuilder.Redirect.INHERIT)
                            .start();
            try {
                assertTrue(process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(0, process.exitValue());
                assertEquals(
                        expected,
                        new String(
                                        process.getInputStream().readAllBytes(),
                                        java.nio.charset.StandardCharsets.UTF_8)
                                .strip());
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
        }
    }

    private static GraphEvolutionRequest stableRequest() {
        var document =
                GraphDocument.parse(
                        "{\"documentVersion\":1,\"graph\":{\"schemaVersion\":1,\"nodes\":[{\"id\":\"unit\",\"tasks\":[{\"type\":\"unit\",\"version\":\"1\"}]}]}}");
        return GraphEvolutionRequest.subgraph("stable", document, Values.of("number", 1L));
    }

    public static void main(String[] args) {
        System.out.print(stableRequest().proposalHash());
    }
}
