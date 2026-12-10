package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class RevokedDispatchCheckpointTest {
    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/", "target", 0, 0),
                1,
                UUID.randomUUID(),
                1,
                1);
    }

    private static Values with(Values data, String key, Object value) {
        var next = new LinkedHashMap<>(data.asMap());
        next.put(key, value);
        return Values.copyOf(next);
    }

    private static DispatchGate.Lease revoked(AttemptIdentity attempt) {
        var lease = new DispatchGate().issue(attempt);
        assertTrue(lease.revoke());
        return lease;
    }

    @Test
    void immutableRevocationAndOriginalLocalExitRemainDifferentFacts() {
        var attempt = attempt();
        var lease = revoked(attempt);
        var target = RevokedDispatchCheckpoint.capture(lease);
        assertFalse(CheckpointValues.flag(target.local(), "actorStopped"));
        assertFalse(CheckpointValues.flag(target.local(), "ended"));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptStopProof.validateCheckpoint(target.local()));
        var proof = RevokedDispatchCheckpoint.resolved(target, 2);
        assertEquals(
                target,
                RevokedDispatchCheckpoint.validateResolved(
                        proof.confirmation(), attempt, "REVOKED"));
        assertFalse(StopRecoveryCheckpoint.recovered(proof.confirmation()));
        assertTrue(RevokedDispatchCheckpoint.recovered(proof.confirmation()));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptStopProof.validateCheckpoint(proof.confirmation()));
        lease.stopProof().actorStopped(true);
        assertTrue(lease.stopProof().confirmed());
        assertFalse(CheckpointValues.flag(target.local(), "actorStopped"));
        assertTrue(
                CheckpointValues.flag(
                        RevokedDispatchCheckpoint.capture(lease).local(), "actorStopped"));
        assertEquals(
                target,
                RevokedDispatchCheckpoint.decode(RevokedDispatchCheckpoint.encode(target).asMap()));
    }

    @Test
    void issuedClaimedAndFinishedDispatchesCannotSupplyAnUnclaimedRevocation() {
        var lease = new DispatchGate().issue(attempt());
        assertThrows(
                InvalidCheckpointException.class, () -> RevokedDispatchCheckpoint.capture(lease));
        assertTrue(lease.claim());
        assertFalse(lease.revoke());
        assertThrows(
                InvalidCheckpointException.class, () -> RevokedDispatchCheckpoint.capture(lease));
        lease.finish();
        lease.stopProof().actorStopped(false);
        assertThrows(
                InvalidCheckpointException.class, () -> RevokedDispatchCheckpoint.capture(lease));
    }

    @Test
    void oneExitedActorAndOnePendingActorRoundTripAsAnExactProofPartition() {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Proof validation created a task");
                };
        var graph =
                merak.graph.ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("first", List.of(), unused)
                        .node("second", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var attempts = coordinator.takeReady(3);
        var source = attempts.get(0).attempt();
        assertTrue(coordinator.started(source));
        var first = revoked(attempts.get(1).attempt());
        var second = revoked(attempts.get(2).attempt());
        first.stopProof().actorStopped(true);
        var holds = new EvolutionHolds();
        var wall = java.time.Instant.now();
        var prepared =
                holds.prepareDispatchRevocation(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("first", "second"), java.time.Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        merak.graph.GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(prepared);
        holds.recordRevoking(
                prepared.leaseId(),
                List.of(
                        new HoldCheckpoint.StopProof(
                                first.attempt(), "REVOKED", first.stopProof().checkpoint())),
                List.of(RevokedDispatchCheckpoint.capture(second)));
        var image = holds.checkpoint(wall, System.nanoTime());
        assertEquals(10, CheckpointValues.number(image, "formatVersion"));
        var live = HoldCheckpoint.decode(image).live().get(0);
        assertEquals(1, live.stopProofs().size());
        assertEquals(1, live.pendingDispatches().size());
        var leaseId = prepared.leaseId();
        assertThrows(
                GraphEvolutionException.class,
                () -> holds.confirmRestored(leaseId, coordinator.index().topologySnapshot()));
        holds.resolveDispatch(prepared.leaseId(), second.attempt(), 2);
        coordinator.confirmStopping(prepared.leaseId());
        prepared =
                holds.confirmRestored(prepared.leaseId(), coordinator.index().topologySnapshot());
        coordinator.confirmedHold(prepared);
        var confirmed =
                HoldCheckpoint.decode(holds.checkpoint(wall, System.nanoTime())).live().get(0);
        assertEquals(PreparedEvolution.StopPhase.CONFIRMED, confirmed.stopPhase());
        assertTrue(confirmed.pendingDispatches().isEmpty());
        assertEquals(2, confirmed.stopProofs().size());
        assertEquals(
                1,
                confirmed.stopProofs().stream()
                        .filter(proof -> RevokedDispatchCheckpoint.recovered(proof.confirmation()))
                        .count());
        assertFalse(
                CheckpointValues.flag(
                        RevokedDispatchCheckpoint.validateResolved(
                                        confirmed.stopProofs().stream()
                                                .filter(
                                                        proof ->
                                                                RevokedDispatchCheckpoint.recovered(
                                                                        proof.confirmation()))
                                                .findFirst()
                                                .orElseThrow()
                                                .confirmation(),
                                        second.attempt(),
                                        "REVOKED")
                                .local(),
                        "actorStopped"));
    }

    @Test
    void aRunningCoordinatorCannotBeRecastAsAnUnclaimedDispatchByChangingTheEffectFrame() {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Recovery created a task");
                };
        var graph =
                merak.graph.ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("target", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var attempts = coordinator.takeReady(2);
        var source = attempts.get(0).attempt();
        var target = attempts.get(1).attempt();
        assertTrue(coordinator.started(source));
        assertTrue(coordinator.started(target));
        var holds = new EvolutionHolds();
        var wall = java.time.Instant.now();
        var prepared =
                holds.prepareDispatchRevocation(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("target"), java.time.Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        merak.graph.GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(prepared);
        holds.recordRevoking(
                prepared.leaseId(),
                List.of(),
                List.of(RevokedDispatchCheckpoint.capture(revoked(target))));
        var restored = EvolutionHolds.restore(holds.checkpoint(wall, System.nanoTime()));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        restored.restoreLive(
                                Map.of("/", coordinator),
                                0,
                                100,
                                0,
                                wall,
                                wall,
                                System.nanoTime()));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "workers",
                "negativeWorkers",
                "unprovenWrites",
                "completedWrite",
                "operations",
                "ended",
                "actorStopped",
                "extra"
            })
    void pendingLocalFactsCannotContainExecutionOrForgedPartialExit(String mutation) {
        var attempt = attempt();
        var local = RevokedDispatchCheckpoint.capture(revoked(attempt)).local();
        var bad =
                switch (mutation) {
                    case "workers", "unprovenWrites" -> with(local, mutation, 1);
                    case "negativeWorkers" -> with(local, "workers", -1);
                    case "completedWrite", "ended", "actorStopped" -> with(local, mutation, true);
                    case "operations" ->
                            with(
                                    local,
                                    "operations",
                                    List.of(
                                            Map.of(
                                                    "write",
                                                    false,
                                                    "completed",
                                                    true,
                                                    "cancellationAcknowledged",
                                                    false)));
                    default -> with(local, "extra", true);
                };
        assertThrows(
                InvalidCheckpointException.class,
                () -> new RevokedDispatchCheckpoint.Target(attempt, bad));
    }

    @ParameterizedTest
    @ValueSource(strings = {"kind", "format", "epoch", "dispatch", "extra"})
    void resolvedFramesCannotBeRecastAsSdkProofOrAnEarlierOwner(String mutation) {
        var attempt = attempt();
        var target = RevokedDispatchCheckpoint.capture(revoked(attempt));
        var valid = RevokedDispatchCheckpoint.resolved(target, 2).confirmation();
        var bad =
                switch (mutation) {
                    case "kind" -> with(valid, "kind", "SDK_STOPPED");
                    case "format" -> with(valid, "formatVersion", 1);
                    case "epoch" -> with(valid, "ownerEpoch", 1);
                    case "extra" -> with(valid, "actorStopped", true);
                    default -> valid;
                };
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        new HoldCheckpoint.StopProof(
                                attempt, mutation.equals("dispatch") ? "CLAIMED" : "REVOKED", bad));
    }

    @Test
    void effectResolutionPreservesTheUnexitedOriginalAndRequiresTheExactRevokedRecord() {
        var attempt = attempt();
        var lease = revoked(attempt);
        var target = RevokedDispatchCheckpoint.capture(lease);
        var original = AttemptEffectCheckpoint.capture(lease, false, List.of());
        assertFalse(original.confirmed());
        var resolved = original.resolved(2);
        assertTrue(resolved.confirmed());
        assertFalse(resolved.permitted());
        assertEquals(original.local(), resolved.local());
        var frame = new AttemptEffectCheckpoint.Image(Map.of(attempt, resolved)).checkpoint();
        assertEquals(5, CheckpointValues.number(frame, "formatVersion"));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptEffectCheckpoint.decode(with(frame, "formatVersion", 2), 1));
        var old = new AttemptEffectCheckpoint.Image(Map.of(attempt, original)).checkpoint();
        assertEquals(5, CheckpointValues.number(old, "formatVersion"));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptEffectCheckpoint.decode(with(old, "formatVersion", 3), 1));
        var restored = AttemptEffectCheckpoint.decode(frame, 1).entries().get(attempt);
        assertEquals(2, restored.resolvedEpoch());
        assertTrue(RevokedDispatchCheckpoint.recovered(restored.stopProof().confirmation()));
        assertEquals(target.local(), restored.local());
        RevokedDispatchCheckpoint.validateEffect(target, original);
        assertThrows(
                InvalidCheckpointException.class,
                () -> RevokedDispatchCheckpoint.validateEffect(target, null));
        var claimed =
                new AttemptEffectCheckpoint.Entry(
                        attempt, "CLAIMED", false, original.local(), List.of(), 0);
        assertThrows(
                InvalidCheckpointException.class,
                () -> RevokedDispatchCheckpoint.validateEffect(target, claimed));
        assertThrows(InvalidCheckpointException.class, () -> claimed.resolved(2));
        var wrong = AttemptEffectCheckpoint.capture(revoked(attempt()), false, List.of());
        assertThrows(
                InvalidCheckpointException.class,
                () -> RevokedDispatchCheckpoint.validateEffect(target, wrong));
        lease.stopProof().actorStopped(true);
        var exited = RevokedDispatchCheckpoint.capture(lease);
        assertThrows(
                InvalidCheckpointException.class,
                () -> RevokedDispatchCheckpoint.validateEffect(exited, original));
        RevokedDispatchCheckpoint.validateEffect(
                target, AttemptEffectCheckpoint.capture(lease, false, List.of()));
    }
}
