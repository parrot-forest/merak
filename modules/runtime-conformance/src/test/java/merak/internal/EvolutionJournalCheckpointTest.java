package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionJournalCheckpointTest {
    private static final String POLICY = "a".repeat(64);

    private static GraphEvolutionRequest request(String name) {
        return GraphEvolutionRequest.subgraph(
                        name,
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
                                                                                        "private",
                                                                                        "private-document-marker")))))))),
                        Values.empty())
                .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
    }

    private record Fixture(
            UUID id,
            EvolutionOperations operations,
            EvolutionJournal journal,
            EvolutionOperations.Entry entry) {}

    private static void admit(Fixture fixture) {
        var entry = fixture.entry();
        var manifest =
                new GraphBindingManifest(
                        entry.request().contentHash(),
                        "b".repeat(64),
                        "handlers.1",
                        POLICY,
                        List.of(),
                        List.of());
        fixture.operations()
                .admit(
                        entry,
                        fixture.operations()
                                .prepareAdmission(
                                        entry,
                                        "/e." + entry.source().id() + "/",
                                        0,
                                        0,
                                        manifest,
                                        new GraphStructureCost(1, 0, 1),
                                        1));
    }

    private static Fixture fixture(GraphEvolutionSnapshot.Phase phase) {
        var id = UUID.randomUUID();
        var operations = new EvolutionOperations();
        var journal = new EvolutionJournal(id, 4);
        var source =
                new AttemptIdentity(
                        new NodeIdentity(id, "/", "planner", 0, 3), 1, UUID.randomUUID(), 1, 5);
        var request = request("one");
        var entry = operations.reserve(source, request, POLICY, 4);
        var fixture = new Fixture(id, operations, journal, entry);
        publish(fixture, GraphEvolutionSnapshot.Phase.PROPOSED);
        if (phase == GraphEvolutionSnapshot.Phase.PROPOSED) return fixture;
        publish(fixture, GraphEvolutionSnapshot.Phase.VALIDATED);
        if (phase == GraphEvolutionSnapshot.Phase.VALIDATED) return fixture;
        if (phase != GraphEvolutionSnapshot.Phase.REJECTED) {
            admit(fixture);
            publish(fixture, GraphEvolutionSnapshot.Phase.APPLIED);
        }
        if (phase == GraphEvolutionSnapshot.Phase.APPLIED) return fixture;
        if (phase == GraphEvolutionSnapshot.Phase.COMPLETED)
            entry.finish(
                    new GraphEvolutionResult(
                            request.operationId(),
                            request.mode(),
                            request.contentHash(),
                            Values.of("private", "private-output-marker"),
                            Values.of("answer", 42),
                            merak.api.GraphEvolutionResult.Status.COMPLETED,
                            java.util.Optional.empty()),
                    null);
        else if (phase == GraphEvolutionSnapshot.Phase.REJECTED)
            entry.finish(
                    GraphEvolutionResult.failed(
                            request, false, GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY),
                    new GraphEvolutionException(
                            GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY));
        else if (phase == GraphEvolutionSnapshot.Phase.FAILED)
            entry.finish(
                    GraphEvolutionResult.failed(
                            request, true, GraphEvolutionException.Reason.EXECUTION_FAILED),
                    new IllegalStateException("private-exception-marker"));
        else
            entry.finish(
                    null,
                    new java.util.concurrent.CancellationException("private-cancellation-marker"));
        publish(fixture, phase);
        return fixture;
    }

    private static GraphEvolutionSnapshot publish(
            Fixture fixture, GraphEvolutionSnapshot.Phase phase) {
        var entry = fixture.entry();
        return fixture.journal()
                .publish(
                        entry.source(),
                        entry,
                        phase,
                        entry.accepted(),
                        0,
                        entry.failureReason(),
                        entry.receipt() != null)
                .orElseThrow();
    }

    private static GraphEvolutionQuery query(UUID id, long after) {
        return new GraphEvolutionQuery(new GraphEvolutionCursor(id, after), 4, 10000);
    }

    private static Values with(Values original, String key, Object value) {
        var data = new LinkedHashMap<>(original.asMap());
        data.put(key, value);
        return Values.copyOf(data);
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionSnapshot.Phase.class)
    void realJdbcRestoresLatestPhaseCursorAndExactLedgerIdentityWithoutPublishingASecondEvent(
            GraphEvolutionSnapshot.Phase phase) {
        var fixture = fixture(phase);
        var before = fixture.journal().page(query(fixture.id(), 0));
        var saved =
                EvolutionOperationsCheckpointTest.stored(
                        fixture.id(),
                        Values.copyOf(
                                Map.of(
                                        "ledger",
                                        fixture.operations().checkpoint().asMap(),
                                        "journal",
                                        fixture.journal().snapshot().checkpoint().asMap())));
        var operations =
                EvolutionOperations.restore(
                        fixture.id(),
                        2,
                        CheckpointValues.object(CheckpointValues.get(saved, "ledger")),
                        4);
        var journal =
                EvolutionJournal.restore(
                        fixture.id(),
                        2,
                        CheckpointValues.object(CheckpointValues.get(saved, "journal")),
                        4,
                        operations);
        var after = journal.page(query(fixture.id(), 0));
        assertEquals(before.lastSequence(), after.lastSequence());
        assertEquals(before.nextCursor(), after.nextCursor());
        var row = after.operations().get(0);
        assertEquals(phase, row.phase());
        assertEquals(fixture.entry().terminal() ? 1 : 2, row.sourceAttempt().ownerEpoch());
        assertEquals(fixture.entry().source().id(), row.sourceAttempt().id());
        assertEquals(
                fixture.entry().source().node().generation(),
                row.sourceAttempt().node().generation());
        assertFalse(after.toValues().asMap().toString().contains("private-"));
        assertTrue(journal.page(query(fixture.id(), before.lastSequence())).operations().isEmpty());
        var twice =
                EvolutionOperationsCheckpointTest.stored(
                        fixture.id(),
                        Values.copyOf(
                                Map.of(
                                        "ledger",
                                        operations.checkpoint().asMap(),
                                        "journal",
                                        journal.snapshot().checkpoint().asMap())));
        var again =
                EvolutionOperations.restore(
                        fixture.id(),
                        3,
                        CheckpointValues.object(CheckpointValues.get(twice, "ledger")),
                        4);
        assertEquals(
                phase,
                EvolutionJournal.restore(
                                fixture.id(),
                                3,
                                CheckpointValues.object(CheckpointValues.get(twice, "journal")),
                                4,
                                again)
                        .page(query(fixture.id(), 0))
                        .operations()
                        .get(0)
                        .phase());
        if (phase == GraphEvolutionSnapshot.Phase.APPLIED) {
            var entry = operations.lookup("/", request("one"), POLICY).orElseThrow();
            entry.finish(
                    new GraphEvolutionResult(
                            "one",
                            entry.mode(),
                            entry.contentHash(),
                            Values.empty(),
                            Values.of("answer", 42),
                            merak.api.GraphEvolutionResult.Status.COMPLETED,
                            java.util.Optional.empty()),
                    null);
            var completed =
                    journal.publish(
                                    entry.source(),
                                    entry,
                                    GraphEvolutionSnapshot.Phase.COMPLETED,
                                    true,
                                    0,
                                    Optional.empty(),
                                    true)
                            .orElseThrow();
            assertEquals(before.lastSequence() + 1, completed.sequence());
            assertEquals(
                    List.of(completed),
                    journal.page(query(fixture.id(), before.lastSequence())).operations());
        }
    }

    @Test
    void queryImageCapturedBeforeLaterTransitionsIsStillACompleteEarlierCheckpoint() {
        var fixture = fixture(GraphEvolutionSnapshot.Phase.PROPOSED);
        var image = fixture.journal().snapshot();
        var operations = fixture.operations().checkpoint();
        publish(fixture, GraphEvolutionSnapshot.Phase.VALIDATED);
        admit(fixture);
        publish(fixture, GraphEvolutionSnapshot.Phase.APPLIED);
        var restored = EvolutionOperations.restore(fixture.id(), 2, operations, 4);
        var journal = EvolutionJournal.restore(fixture.id(), 2, image.checkpoint(), 4, restored);
        assertEquals(1, journal.page(query(fixture.id(), 0)).lastSequence());
        assertEquals(
                GraphEvolutionSnapshot.Phase.PROPOSED,
                journal.page(query(fixture.id(), 0)).operations().get(0).phase());
        assertThrows(IllegalArgumentException.class, () -> journal.page(query(fixture.id(), 2)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format",
                "run",
                "sequence_ahead",
                "sequence_behind",
                "missing",
                "duplicate",
                "unknown",
                "source",
                "source_epoch",
                "scope",
                "operation",
                "proposal",
                "content",
                "policy",
                "mode",
                "phase",
                "reason",
                "result",
                "empty_ledger"
            })
    void queryMetadataMustMatchTheSavedOperationLedgerBeforeItCanBeRestored(String corruption) {
        var fixture = fixture(GraphEvolutionSnapshot.Phase.COMPLETED);
        var checkpoint = fixture.journal().snapshot().checkpoint();
        var row = CheckpointValues.object(CheckpointValues.list(checkpoint, "operations").get(0));
        var invalidRow =
                switch (corruption) {
                    case "unknown" -> with(row, "sdk", true);
                    case "source" ->
                            with(
                                    row,
                                    "sourceAttempt",
                                    CheckpointValues.attempt(
                                            new AttemptIdentity(
                                                    fixture.entry().source().node(),
                                                    1,
                                                    UUID.randomUUID(),
                                                    1,
                                                    5)));
                    case "source_epoch" ->
                            with(
                                    row,
                                    "sourceAttempt",
                                    CheckpointValues.attempt(
                                            CheckpointValues.owned(fixture.entry().source(), 2)));
                    case "scope" -> with(row, "scope", "/elsewhere/");
                    case "operation" -> with(row, "operationId", "unknown");
                    case "proposal" -> with(row, "proposalHash", "b".repeat(64));
                    case "content" -> with(row, "contentHash", "b".repeat(64));
                    case "policy" -> with(row, "policyHash", "b".repeat(64));
                    case "mode" -> with(row, "mode", "REWRITE_SELF");
                    case "phase" -> with(row, "phase", "APPLIED");
                    case "reason" -> with(row, "reason", List.of("EXECUTION_FAILED"));
                    case "result" -> with(row, "resultAvailable", false);
                    default -> row;
                };
        var invalid =
                switch (corruption) {
                    case "format" -> with(checkpoint, "formatVersion", 2);
                    case "run" -> with(checkpoint, "runId", UUID.randomUUID().toString());
                    case "sequence_ahead" -> with(checkpoint, "sequence", 5);
                    case "sequence_behind" -> with(checkpoint, "sequence", 3);
                    case "missing" -> with(checkpoint, "operations", List.of());
                    case "duplicate" ->
                            with(checkpoint, "operations", List.of(row.asMap(), row.asMap()));
                    default -> with(checkpoint, "operations", List.of(invalidRow.asMap()));
                };
        var operations =
                corruption.equals("empty_ledger")
                        ? new EvolutionOperations()
                        : EvolutionOperations.restore(
                                fixture.id(), 2, fixture.operations().checkpoint(), 4);
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> EvolutionJournal.restore(fixture.id(), 2, invalid, 4, operations));
        assertNull(failure.getCause());
        assertEquals(
                GraphEvolutionSnapshot.Phase.COMPLETED,
                fixture.journal().page(query(fixture.id(), 0)).operations().get(0).phase());
    }
}
