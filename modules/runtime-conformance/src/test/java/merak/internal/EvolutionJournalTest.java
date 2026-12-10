package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionJournalTest {
    private static final String POLICY = "a".repeat(64);
    private static final GraphDocument DOCUMENT =
            GraphDocument.of(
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
                                                                    "type",
                                                                    "unit",
                                                                    "version",
                                                                    "1",
                                                                    "config",
                                                                    Map.of(
                                                                            "secret",
                                                                            "private-config-marker"))))))));

    private static AttemptIdentity attempt(UUID id) {
        return new AttemptIdentity(
                new NodeIdentity(id, "/scope/", "planner", 2, 3), 4, UUID.randomUUID(), 5, 6);
    }

    private static GraphEvolutionRequest request(String name) {
        return GraphEvolutionRequest.subgraph(
                name, DOCUMENT, Values.of("private", "private-parameter-marker"));
    }

    private static EvolutionOperations.Entry entry(String name) {
        return new EvolutionOperations().reserve("/scope/", request(name), POLICY, 10);
    }

    private static GraphEvolutionSnapshot publish(
            EvolutionJournal journal,
            AttemptIdentity source,
            EvolutionOperations.Entry entry,
            GraphEvolutionSnapshot.Phase phase) {
        boolean accepted =
                Set.of(
                                GraphEvolutionSnapshot.Phase.APPLIED,
                                GraphEvolutionSnapshot.Phase.COMPLETED,
                                GraphEvolutionSnapshot.Phase.FAILED)
                        .contains(phase);
        var reason =
                phase == GraphEvolutionSnapshot.Phase.REJECTED
                        ? Optional.of(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY)
                        : Optional.<GraphEvolutionException.Reason>empty();
        return journal.publish(
                        source,
                        entry,
                        phase,
                        accepted,
                        1,
                        reason,
                        phase == GraphEvolutionSnapshot.Phase.COMPLETED)
                .orElseThrow();
    }

    private static GraphEvolutionPage page(
            EvolutionJournal journal, UUID id, long cursor, int limit, int bytes) {
        return journal.page(
                new GraphEvolutionQuery(new GraphEvolutionCursor(id, cursor), limit, bytes));
    }

    @Test
    void latestMetadataReplacesEarlierStagesAndRetainsExactIdentityWithoutRequestOrResultBodies() {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 2);
        var source = attempt(id);
        var entry = entry("one");
        var proposed = publish(journal, source, entry, GraphEvolutionSnapshot.Phase.PROPOSED);
        var cursor = page(journal, id, 0, 1, 10000).nextCursor();
        publish(journal, source, entry, GraphEvolutionSnapshot.Phase.VALIDATED);
        entry.accept();
        publish(journal, source, entry, GraphEvolutionSnapshot.Phase.APPLIED);
        entry.finish(
                new GraphEvolutionResult(
                        "one",
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        DOCUMENT.contentHash(),
                        Values.of("private", "private-result-marker"),
                        Values.empty(),
                        merak.api.GraphEvolutionResult.Status.COMPLETED,
                        java.util.Optional.empty()),
                null);
        var completed = publish(journal, source, entry, GraphEvolutionSnapshot.Phase.COMPLETED);
        var page = journal.page(new GraphEvolutionQuery(cursor, 2, 10000));
        assertEquals(List.of(completed), page.operations());
        assertEquals(4, page.lastSequence());
        assertFalse(page.hasMore());
        assertEquals(source, completed.sourceAttempt());
        assertEquals(request("one").proposalHash(), completed.proposalHash());
        assertEquals(POLICY, completed.policyHash());
        assertTrue(completed.resultReference().isPresent());
        assertEquals("one", completed.resultReference().orElseThrow().operationId());
        assertEquals(GraphEvolutionSnapshot.Phase.PROPOSED, proposed.phase());
        assertFalse(page.toValues().asMap().toString().contains("private-config-marker"));
        assertFalse(page.toValues().asMap().toString().contains("private-parameter-marker"));
        assertFalse(page.toValues().asMap().toString().contains("private-result-marker"));
        assertFalse(completed.eventMetadata().asMap().containsKey("sourceAttempt"));
        assertFalse(completed.eventMetadata().asMap().containsKey("scope"));
        assertThrows(UnsupportedOperationException.class, () -> page.operations().clear());
        assertTrue(page(journal, id, completed.sequence(), 1, 10000).operations().isEmpty());
    }

    @Test
    void pageByteLimitIncludesItsEnvelopeAndARecordThatCannotFitIsRejectedWithoutAdvancing() {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 3);
        publish(journal, attempt(id), entry("one"), GraphEvolutionSnapshot.Phase.PROPOSED);
        var original = page(journal, id, 0, 2, 10000);
        int exact = ExpansionValues.bytes(original.toValues().asMap(), 10000);
        assertEquals(original, page(journal, id, 0, 2, exact));
        assertThrows(IllegalArgumentException.class, () -> page(journal, id, 0, 2, exact - 1));
        publish(journal, attempt(id), entry("two"), GraphEvolutionSnapshot.Phase.PROPOSED);
        var first = page(journal, id, 0, 1, exact);
        assertEquals(1, first.operations().size());
        assertTrue(first.hasMore());
        assertTrue(ExpansionValues.bytes(first.toValues().asMap(), exact) <= exact);
        var second = journal.page(new GraphEvolutionQuery(first.nextCursor(), 1, exact));
        assertEquals("two", second.operations().get(0).operationId());
        assertFalse(second.hasMore());
        assertEquals(first, page(journal, id, 0, 1, exact));
    }

    @Test
    void cursorsAreBoundToTheRunAndFutureOffsetsOrUnboundedRequestsAreRejected() {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 1);
        assertThrows(
                IllegalArgumentException.class,
                () -> page(journal, UUID.randomUUID(), 0, 1, 10000));
        assertThrows(IllegalArgumentException.class, () -> page(journal, id, 1, 1, 10000));
        assertThrows(IllegalArgumentException.class, () -> new GraphEvolutionCursor(id, -1));
        for (int limit : List.of(0, 257))
            assertThrows(IllegalArgumentException.class, () -> page(journal, id, 0, limit, 10000));
        for (int bytes : List.of(255, 1048577))
            assertThrows(IllegalArgumentException.class, () -> page(journal, id, 0, 1, bytes));
        assertTrue(page(journal, id, 0, 1, 256).operations().isEmpty());
    }

    @Test
    void pageBoundsCountUtf8BytesOfIdentityAndTheWholeEnvelopeRatherThanJavaCharacters()
            throws Exception {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 1);
        var source =
                new AttemptIdentity(
                        new NodeIdentity(id, "/\u4e2d\u6587/", "\u89c4\u5212", 2, 3),
                        4,
                        UUID.randomUUID(),
                        5,
                        6);
        var entry =
                new EvolutionOperations()
                        .reserve(source.node().path(), request("unicode"), POLICY, 1);
        publish(journal, source, entry, GraphEvolutionSnapshot.Phase.PROPOSED);
        var original = page(journal, id, 0, 1, 10000);
        var json =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .writeValueAsString(original.toValues().asMap());
        int bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        assertTrue(bytes > json.length());
        assertEquals(bytes, ExpansionValues.bytes(original.toValues().asMap(), 10000));
        assertEquals(original, page(journal, id, 0, 1, bytes));
        assertThrows(IllegalArgumentException.class, () -> page(journal, id, 0, 1, bytes - 1));
        assertThrows(IllegalArgumentException.class, () -> page(journal, id, 0, 1, json.length()));
        assertEquals(original, page(journal, id, 0, 1, bytes));
    }

    @Test
    void paginationUsesLatestUpdateOrderAndCanDeliverALaterChangeAfterTheCallerPassedAnOperation() {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 20);
        var first = entry("op.0");
        var source = attempt(id);
        publish(journal, source, first, GraphEvolutionSnapshot.Phase.PROPOSED);
        for (int i = 1; i < 20; i++)
            publish(journal, attempt(id), entry("op." + i), GraphEvolutionSnapshot.Phase.PROPOSED);
        var initial = page(journal, id, 0, 3, 10000);
        assertEquals(
                List.of("op.0", "op.1", "op.2"),
                initial.operations().stream().map(GraphEvolutionSnapshot::operationId).toList());
        publish(journal, source, first, GraphEvolutionSnapshot.Phase.VALIDATED);
        var cursor = initial.nextCursor();
        var seen = new ArrayList<String>();
        while (true) {
            var page = journal.page(new GraphEvolutionQuery(cursor, 3, 10000));
            seen.addAll(
                    page.operations().stream().map(GraphEvolutionSnapshot::operationId).toList());
            cursor = page.nextCursor();
            if (!page.hasMore()) break;
        }
        assertEquals(18, seen.size());
        assertEquals("op.0", seen.get(seen.size() - 1));
        assertEquals(21, cursor.afterSequence());
        assertEquals(20, page(journal, id, 0, 256, 100000).operations().size());
    }

    @Test
    void finiteCapacityCountsLogicalOperationsAndTerminalEntriesCannotGrowMoreStages() {
        var id = UUID.randomUUID();
        var journal = new EvolutionJournal(id, 1);
        var source = attempt(id);
        var entry = entry("one");
        publish(journal, source, entry, GraphEvolutionSnapshot.Phase.PROPOSED);
        publish(journal, source, entry, GraphEvolutionSnapshot.Phase.VALIDATED);
        assertTrue(
                journal.publish(
                                source,
                                entry,
                                GraphEvolutionSnapshot.Phase.VALIDATED,
                                false,
                                1,
                                Optional.empty(),
                                false)
                        .isEmpty());
        var rejected = publish(journal, source, entry, GraphEvolutionSnapshot.Phase.REJECTED);
        assertEquals(3, rejected.sequence());
        assertThrows(
                IllegalStateException.class,
                () -> publish(journal, source, entry, GraphEvolutionSnapshot.Phase.APPLIED));
        assertThrows(
                IllegalStateException.class,
                () ->
                        publish(
                                journal,
                                attempt(id),
                                entry("two"),
                                GraphEvolutionSnapshot.Phase.PROPOSED));
        assertEquals(List.of(rejected), page(journal, id, 0, 1, 10000).operations());
        assertThrows(
                IllegalStateException.class,
                () -> publish(journal, attempt(id), entry, GraphEvolutionSnapshot.Phase.REJECTED));
    }
}
