package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class HoldCheckpointTest {
    private static java.util.function.Supplier<Task> task() {
        return () -> {
            throw new AssertionError("Checkpoint invoked a factory");
        };
    }

    private record Fixture(
            ExecutionCoordinator state,
            EvolutionHolds ledger,
            AttemptIdentity source,
            AttemptIdentity other) {}

    private static Fixture fixture() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), task())
                        .node("other", List.of(), task())
                        .node("first", List.of(), task())
                        .node("second", List.of(), task())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var ready = state.takeReady(4, 2);
        ready.forEach(value -> assertTrue(state.started(value.attempt())));
        return new Fixture(
                state, new EvolutionHolds(), ready.get(0).attempt(), ready.get(1).attempt());
    }

    private static PreparedEvolution prepare(Fixture f, String target) {
        var prepared =
                f.ledger()
                        .prepare(
                                f.source(),
                                new PrepareEvolutionRequest(
                                        0, Set.of(target), Duration.ofSeconds(10), null, false),
                                f.state().index().topologySnapshot(),
                                GraphEvolutionHoldLimits.defaults(),
                                Instant.now(),
                                System.nanoTime());
        f.state().hold(prepared);
        return prepared;
    }

    private static void release(Fixture f, PreparedEvolution hold) {
        f.ledger().remove(hold.leaseId());
        f.state().releaseHold(hold.leaseId());
    }

    private static Values with(Values data, String key, Object value) {
        var map = new LinkedHashMap<>(data.asMap());
        map.put(key, value);
        return Values.copyOf(map);
    }

    @Test
    void emptyLiveAndClosedLedgersHaveOneCompleteFormatAndCannotLoseRequiredFields() {
        var fixture = fixture();
        var empty = fixture.ledger().closedCheckpoint();
        var hold = prepare(fixture, "first");
        var active = fixture.ledger().checkpoint(Instant.now(), System.nanoTime());
        release(fixture, hold);
        var closed = fixture.ledger().closedCheckpoint();
        for (var image : List.of(empty, active, closed)) {
            assertEquals(10, CheckpointValues.number(image, "formatVersion"));
            assertEquals(
                    Set.of("formatVersion", "issued", "issues", "active"), image.asMap().keySet());
            assertDoesNotThrow(() -> HoldCheckpoint.decode(image));
            for (int version = 1; version <= 9; version++) {
                var changed = with(image, "formatVersion", version);
                assertThrows(
                        InvalidCheckpointException.class, () -> HoldCheckpoint.decode(changed));
            }
            var incomplete = new LinkedHashMap<>(image.asMap());
            incomplete.remove("active");
            assertThrows(
                    InvalidCheckpointException.class,
                    () -> HoldCheckpoint.decode(Values.copyOf(incomplete)));
        }
        assertThrows(InvalidCheckpointException.class, () -> HoldCheckpoint.decodeClosed(active));
        var row = CheckpointValues.object(CheckpointValues.list(active, "active").get(0));
        for (String field :
                List.of(
                        "stopPhase",
                        "stopTargets",
                        "stopProofs",
                        "stopPending",
                        "stopAliases",
                        "dispatchPending")) {
            var incomplete = new LinkedHashMap<>(row.asMap());
            incomplete.remove(field);
            var changed = with(active, "active", List.of(incomplete));
            assertThrows(
                    InvalidCheckpointException.class, () -> HoldCheckpoint.decode(changed), field);
        }
    }

    @Test
    void closedHistoryRoundTripsAndCannotRecreateAReleasedLeaseOrRefundItsQuota() throws Exception {
        var f = fixture();
        var first = prepare(f, "first");
        assertThrows(InvalidCheckpointException.class, f.ledger()::closedCheckpoint);
        release(f, first);
        var frozen = f.ledger().closedCheckpoint();
        var second = prepare(f, "second");
        release(f, second);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var data =
                CheckpointValues.object(
                        mapper.readValue(
                                mapper.writeValueAsBytes(f.ledger().closedCheckpoint().asMap()),
                                Map.class));
        var restored = EvolutionHolds.restoreClosed(data);
        assertEquals(2, restored.issuedCount());
        assertEquals(f.ledger().issuanceHistory(), restored.issuanceHistory());
        assertEquals(1, EvolutionHolds.restoreClosed(frozen).issuedCount());
        assertTrue(restored.get(first.leaseId()).isEmpty());
        assertTrue(restored.barrier(first.leaseId()).isEmpty());
        assertEquals(
                GraphEvolutionException.Reason.LIMIT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        restored.prepare(
                                                f.source(),
                                                new PrepareEvolutionRequest(
                                                        0,
                                                        Set.of("first"),
                                                        Duration.ofSeconds(1),
                                                        null,
                                                        false),
                                                f.state().index().topologySnapshot(),
                                                new GraphEvolutionHoldLimits(
                                                        1, 2, 1, Duration.ofSeconds(10)),
                                                Instant.now(),
                                                System.nanoTime()))
                        .reason());
        assertThrows(UnsupportedOperationException.class, () -> restored.issuanceHistory().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> restored.issuanceHistory().get(0).members().clear());
    }

    @Test
    void stoppingReplacementRecordsItsTransferredLeaseAndRecomputesActiveAdmission() {
        var f = fixture();
        var old = prepare(f, "first");
        var request =
                PrepareEvolutionRequest.stopping(
                        0, Set.of("source", "first"), Duration.ofSeconds(5));
        var replacement =
                f.ledger()
                        .prepare(
                                f.other(),
                                request,
                                f.state().index().topologySnapshot(),
                                new GraphEvolutionHoldLimits(1, 2, 3, Duration.ofSeconds(10)),
                                Instant.now(),
                                System.nanoTime());
        f.state().hold(replacement);
        f.ledger().remove(old.leaseId());
        release(f, replacement);
        var image = f.ledger().closedCheckpoint();
        var restored = EvolutionHolds.restoreClosed(image);
        assertEquals(2, restored.issuedCount());
        assertEquals(Set.of(old.leaseId()), restored.issuanceHistory().get(1).replaced());
        assertEquals(1, restored.issuanceHistory().get(1).admittedActive());
        var rows = CheckpointValues.list(image, "issues");
        var second = CheckpointValues.object(rows.get(1));
        for (var invalid :
                List.of(
                        with(second, "admittedActive", 2),
                        with(second, "replaced", List.of()),
                        with(second, "replaced", List.of(UUID.randomUUID().toString()))))
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            EvolutionHolds.restoreClosed(
                                    with(image, "issues", List.of(rows.get(0), invalid.asMap()))));
    }

    @Test
    void aRegionBatchKeepsItsFullAdmissionCostEvenWhenEveryBarrierWasReleasedWithoutClaim() {
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode("source", List.of(), policy, task())
                        .node("first", List.of(), task())
                        .node("second", List.of(), task())
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "one", "source", Set.of("first"), Duration.ofSeconds(10)))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "two", "source", Set.of("second"), Duration.ofSeconds(10)))
                        .build();
        var state = new ExecutionCoordinator(graph);
        var ledger = new EvolutionHolds();
        var barriers =
                ledger.prepareRegions(
                        graph, state.index().topologySnapshot(), Instant.now(), System.nanoTime());
        assertThrows(InvalidCheckpointException.class, ledger::closedCheckpoint);
        barriers.forEach(value -> ledger.removeBarrier(value.leaseId()));
        var restored = EvolutionHolds.restoreClosed(ledger.closedCheckpoint());
        assertEquals(2, restored.issuedCount());
        assertTrue(
                restored.issuanceHistory().stream()
                        .allMatch(
                                issue ->
                                        issue.batchEnd() == 2
                                                && issue.admittedActive() == 2
                                                && issue.owner().isEmpty()));
    }

    @Test
    void inconsistentCountersIdentitiesAndLifecycleEventsCannotRestoreAClosedHistory() {
        var f = fixture();
        var first = prepare(f, "first");
        release(f, first);
        var second = prepare(f, "second");
        release(f, second);
        var image = f.ledger().closedCheckpoint();
        var rows = CheckpointValues.list(image, "issues");
        var row = CheckpointValues.object(rows.get(0));
        var bad = new ArrayList<Values>();
        for (var entry :
                Map.<String, Object>ofEntries(
                                Map.entry("ordinal", 2),
                                Map.entry("batchEnd", 2),
                                Map.entry("admittedActive", 2),
                                Map.entry("openedAt", 0),
                                Map.entry("closedAt", 0),
                                Map.entry("owner", List.of()),
                                Map.entry("members", Map.of()),
                                Map.entry("kind", "STOP"),
                                Map.entry("ttlNanos", 0),
                                Map.entry("unknown", true))
                        .entrySet())
            bad.add(
                    with(
                            image,
                            "issues",
                            List.of(
                                    with(row, entry.getKey(), entry.getValue()).asMap(),
                                    rows.get(1))));
        bad.add(with(image, "issued", 1));
        bad.add(with(image, "issues", List.of(rows.get(0), rows.get(0))));
        bad.add(with(image, "issues", List.of(rows.get(1), rows.get(0))));
        bad.add(with(image, "formatVersion", 2));
        bad.add(with(image, "issues", List.of(with(row, "closedAt", 3).asMap(), rows.get(1))));
        for (var invalid : bad)
            assertThrows(
                    InvalidCheckpointException.class, () -> EvolutionHolds.restoreClosed(invalid));
        assertEquals(image, EvolutionHolds.restoreClosed(image).closedCheckpoint());
    }
}
