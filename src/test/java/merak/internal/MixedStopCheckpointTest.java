package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class MixedStopCheckpointTest {
    @ParameterizedTest
    @ValueSource(strings = {"pending", "revoked", "confirmed"})
    void oneOrdinaryStopKeepsBothExecutionAndUnclaimedTargetsAcrossJson(String phase)
            throws Exception {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Checkpoint created a task");
                };
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("target", List.of(), unused)
                        .node("queued", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var ready = coordinator.takeReady(3);
        var source = ready.get(0).attempt();
        var running = ready.get(1).attempt();
        var queued = ready.get(2).attempt();
        assertTrue(coordinator.started(source));
        assertTrue(coordinator.started(running));
        var holds = new EvolutionHolds();
        var wall = Instant.now();
        var prepared =
                holds.prepare(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("target", "queued"), Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(prepared);
        var active = new DispatchGate().issue(running);
        assertTrue(active.claim());
        active.stopProof().enter();
        var binding =
                new StopRecoveryCheckpoint.Binding(
                        0, new TaskReference("external", "1"), "a".repeat(64), true);
        var execution = StopRecoveryCheckpoint.capture(active, List.of(binding));
        var lease = new DispatchGate().issue(queued);
        assertTrue(lease.revoke());
        var revoked = RevokedDispatchCheckpoint.capture(lease);
        var proofs = new ArrayList<HoldCheckpoint.StopProof>();
        if (!phase.equals("pending")) proofs.add(RevokedDispatchCheckpoint.resolved(revoked, 2));
        if (phase.equals("confirmed")) proofs.add(StopRecoveryCheckpoint.resolved(execution, 2));
        var deadline =
                holds.deadline(prepared.leaseId())
                        .orElseThrow()
                        .checkpoint(wall, System.nanoTime());
        var live =
                new HoldCheckpoint.Live(
                        prepared.leaseId(),
                        prepared.leaseId(),
                        Optional.of(source),
                        0,
                        prepared.expiresAt(),
                        deadline,
                        phase.equals("confirmed")
                                ? PreparedEvolution.StopPhase.CONFIRMED
                                : PreparedEvolution.StopPhase.STOPPING,
                        proofs,
                        phase.equals("confirmed") ? List.of() : List.of(execution),
                        Map.of(),
                        phase.equals("pending") ? List.of(revoked) : List.of());
        var image =
                HoldCheckpoint.encode(
                        new HoldCheckpoint.Image(holds.issuanceHistory(), List.of(live)));
        assertEquals(9, CheckpointValues.number(image, "formatVersion"));
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var json =
                CheckpointValues.object(
                        mapper.readValue(mapper.writeValueAsBytes(image.asMap()), Map.class));
        var decoded = HoldCheckpoint.decode(json).live().get(0);
        assertEquals(live.owner(), decoded.owner());
        assertEquals(live.stopPhase(), decoded.stopPhase());
        assertEquals(live.pendingStops(), decoded.pendingStops());
        assertEquals(live.pendingDispatches(), decoded.pendingDispatches());
        assertEquals(live.stopProofs().size(), decoded.stopProofs().size());
        for (var proof : decoded.stopProofs()) {
            assertEquals(2, CheckpointValues.number(proof.confirmation(), "ownerEpoch"));
            if (RevokedDispatchCheckpoint.recovered(proof.confirmation()))
                assertEquals(
                        revoked,
                        RevokedDispatchCheckpoint.validateResolved(
                                proof.confirmation(), queued, "REVOKED"));
            else
                assertEquals(
                        execution,
                        StopRecoveryCheckpoint.validateResolved(
                                proof.confirmation(), running, "CLAIMED"));
        }
        var restored = EvolutionHolds.restore(json);
        assertEquals(
                live.pendingStops(),
                restored.pendingStops().getOrDefault(prepared.leaseId(), List.of()));
        assertEquals(
                live.pendingDispatches(),
                restored.pendingDispatches().getOrDefault(prepared.leaseId(), List.of()));
        assertEquals(
                decoded.stopProofs(),
                restored.stopProofs().getOrDefault(prepared.leaseId(), List.of()));
        var downgraded = new LinkedHashMap<>(image.asMap());
        downgraded.put("formatVersion", 8);
        if (phase.equals("pending"))
            assertThrows(
                    InvalidCheckpointException.class,
                    () -> HoldCheckpoint.decode(Values.copyOf(downgraded)));
        else assertDoesNotThrow(() -> HoldCheckpoint.decode(Values.copyOf(downgraded)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void legacyResolvedOrdinaryStopProofsKeepTheirVersionSevenAndEightMeaning(boolean execution) {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Legacy codec invoked a task");
                };
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("queued", List.of(), unused)
                        .node("target", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var ready = coordinator.takeReady(3);
        var source = ready.get(0).attempt();
        var queued = ready.get(1).attempt();
        var target = ready.get(2).attempt();
        assertTrue(coordinator.started(source));
        if (execution) assertTrue(coordinator.started(target));
        var holds = new EvolutionHolds();
        var wall = Instant.now();
        var prepared =
                holds.prepare(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0,
                                execution ? Set.of("queued", "target") : Set.of("queued"),
                                Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(prepared);
        var lease = new DispatchGate().issue(queued);
        assertTrue(lease.revoke());
        var proofs = new ArrayList<HoldCheckpoint.StopProof>();
        proofs.add(RevokedDispatchCheckpoint.resolved(RevokedDispatchCheckpoint.capture(lease), 2));
        if (execution) {
            var active = new DispatchGate().issue(target);
            assertTrue(active.claim());
            active.stopProof().enter();
            var binding =
                    new StopRecoveryCheckpoint.Binding(
                            0, new TaskReference("external", "1"), "a".repeat(64), true);
            proofs.add(
                    StopRecoveryCheckpoint.resolved(
                            StopRecoveryCheckpoint.capture(active, List.of(binding)), 2));
        }
        var deadline =
                holds.deadline(prepared.leaseId())
                        .orElseThrow()
                        .checkpoint(wall, System.nanoTime());
        var live =
                new HoldCheckpoint.Live(
                        prepared.leaseId(),
                        prepared.leaseId(),
                        Optional.of(source),
                        0,
                        prepared.expiresAt(),
                        deadline,
                        PreparedEvolution.StopPhase.CONFIRMED,
                        proofs,
                        List.of());
        var image =
                HoldCheckpoint.encode(
                        new HoldCheckpoint.Image(holds.issuanceHistory(), List.of(live)));
        var legacy = new LinkedHashMap<>(image.asMap());
        legacy.put("formatVersion", execution ? 8 : 7);
        var restored = assertDoesNotThrow(() -> HoldCheckpoint.decode(Values.copyOf(legacy)));
        assertEquals(live, restored.live().get(0));
        assertEquals(
                proofs,
                EvolutionHolds.restore(Values.copyOf(legacy)).stopProofs().get(prepared.leaseId()));
    }
}
