package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ExecutionStopImageCheckpointTest {
    private static final List<StopRecoveryCheckpoint.Binding> BINDINGS =
            List.of(
                    new StopRecoveryCheckpoint.Binding(
                            0,
                            new merak.graph.TaskReference("external", "1"),
                            "a".repeat(64),
                            true));

    private static Values with(Values value, String key, Object replacement) {
        var data = new LinkedHashMap<>(value.asMap());
        data.put(key, replacement);
        return Values.copyOf(data);
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/", "target", 0), 1, UUID.randomUUID(), 1, 1);
    }

    private static AttemptEffectCheckpoint.Entry active(AttemptIdentity attempt, String part) {
        var local =
                Values.copyOf(
                        Map.of(
                                "ended",
                                !part.equals("pipeline"),
                                "actorStopped",
                                !part.equals("actor"),
                                "workers",
                                part.equals("worker") ? 1 : 0,
                                "unprovenWrites",
                                part.equals("write") ? 1 : 0,
                                "completedWrite",
                                false,
                                "operations",
                                List.of()));
        return new AttemptEffectCheckpoint.Entry(attempt, "CLAIMED", true, local, BINDINGS, 0);
    }

    private static AttemptEffectCheckpoint.Entry roundTrip(AttemptEffectCheckpoint.Entry entry)
            throws Exception {
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var image =
                new AttemptEffectCheckpoint.Image(Map.of(entry.attempt(), entry), Map.of())
                        .checkpoint();
        var json =
                CheckpointValues.object(
                        mapper.readValue(mapper.writeValueAsBytes(image.asMap()), Map.class));
        return AttemptEffectCheckpoint.decode(json, 1).entries().get(entry.attempt());
    }

    @ParameterizedTest
    @ValueSource(strings = {"worker", "actor", "pipeline", "write"})
    void explicitResolutionRetainsEveryOriginalUnexitedFactThroughJson(String part)
            throws Exception {
        var original =
                active(attempt(), part).withView(Values.copyOf(Map.of("originalIntent", "frozen")));
        assertFalse(original.confirmed());
        assertFalse(original.writeObserved());
        var target = original.pendingTarget().orElseThrow();
        assertTrue(target.executionFence());
        assertEquals(BINDINGS, target.bindings());
        assertEquals(original, roundTrip(original));
        var resolved = original.resolved(2);
        assertTrue(resolved.confirmed());
        assertEquals(original.local(), resolved.local());
        assertEquals(original.recoveryView(), resolved.recoveryView());
        assertEquals(resolved, roundTrip(resolved));
        var proof = resolved.stopProof();
        assertEquals(3, CheckpointValues.number(proof.confirmation(), "formatVersion"));
        assertEquals(
                target,
                StopRecoveryCheckpoint.validateResolved(
                        proof.confirmation(), original.attempt(), "CLAIMED"));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptStopProof.validateCheckpoint(resolved.local()));
        assertThrows(InvalidCheckpointException.class, () -> original.resolved(1));
    }

    @Test
    void capabilityAloneDoesNotFreezeAnIssuedOrPreSdkIntent() {
        var lease = new DispatchGate().issue(attempt());
        assertFalse(AttemptEffectCheckpoint.capture(lease, true, BINDINGS).needsView());
        assertTrue(lease.claim());
        lease.stopProof().enter();
        var active = AttemptEffectCheckpoint.capture(lease, true, BINDINGS);
        assertFalse(active.needsView());
        try (var sdk = new AsyncOperations(1, Map.of())) {
            lease.stopProof().external(sdk.acquire("read"), false, 0);
            assertTrue(AttemptEffectCheckpoint.capture(lease, true, BINDINGS).needsView());
        }
    }

    @Test
    void executionMetadataRequiresItsOwnImageVersionAndCannotDisappearOnDecode() {
        var entry = active(attempt(), "worker").withView(Values.empty());
        var image =
                new AttemptEffectCheckpoint.Image(Map.of(entry.attempt(), entry), Map.of())
                        .checkpoint();
        assertEquals(4, CheckpointValues.number(image, "formatVersion"));
        assertEquals(
                BINDINGS,
                AttemptEffectCheckpoint.decode(image, 1).entries().get(entry.attempt()).bindings());
        for (int old = 1; old <= 3; old++) {
            var downgraded = with(image, "formatVersion", old);
            assertThrows(
                    InvalidCheckpointException.class,
                    () -> AttemptEffectCheckpoint.decode(downgraded, 1));
        }
        var row = CheckpointValues.object(CheckpointValues.list(image, "entries").get(0));
        var binding = new LinkedHashMap<>(StopRecoveryCheckpoint.binding(BINDINGS.get(0)));
        binding.remove("executionFence");
        var stripped =
                with(image, "entries", List.of(with(row, "bindings", List.of(binding)).asMap()));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptEffectCheckpoint.decode(stripped, 1));
    }

    @Test
    void neitherCompletedWritesNorPartialCapabilitiesCanAuthorizeExecutionResolution() {
        var original = active(attempt(), "worker");
        var completed =
                new AttemptEffectCheckpoint.Entry(
                        original.attempt(),
                        "CLAIMED",
                        true,
                        with(original.local(), "completedWrite", true),
                        BINDINGS,
                        0);
        assertTrue(completed.writeObserved());
        assertTrue(completed.pendingTarget().isEmpty());
        assertThrows(InvalidCheckpointException.class, () -> completed.resolved(2));
        var legacy =
                new StopRecoveryCheckpoint.Binding(0, BINDINGS.get(0).reference(), "a".repeat(64));
        var unsupported =
                new AttemptEffectCheckpoint.Entry(
                        original.attempt(), "CLAIMED", true, original.local(), List.of(legacy), 0);
        assertTrue(unsupported.pendingTarget().isEmpty());
        assertThrows(InvalidCheckpointException.class, () -> unsupported.resolved(2));
        var forbidden =
                new AttemptEffectCheckpoint.Entry(
                        original.attempt(), "CLAIMED", false, original.local(), BINDINGS, 0);
        assertTrue(forbidden.pendingTarget().isEmpty());
        assertThrows(InvalidCheckpointException.class, () -> forbidden.resolved(2));
        var partial =
                List.of(
                        BINDINGS.get(0),
                        new StopRecoveryCheckpoint.Binding(
                                1, legacy.reference(), legacy.configurationHash()));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        new AttemptEffectCheckpoint.Entry(
                                original.attempt(), "CLAIMED", true, original.local(), partial, 0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void holdImageKeepsExecutionPendingAndResolvedAsVersionEight(boolean resolved)
            throws Exception {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Codec invoked a task");
                };
        var graph =
                merak.graph.ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("target", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var ready = coordinator.takeReady(2);
        var source = ready.get(0).attempt();
        var targetAttempt = ready.get(1).attempt();
        ready.forEach(value -> assertTrue(coordinator.started(value.attempt())));
        var holds = new EvolutionHolds();
        var wall = Instant.now();
        var prepared =
                holds.prepare(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("target"), Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        merak.graph.GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(prepared);
        var target = active(targetAttempt, "worker").pendingTarget().orElseThrow();
        holds.recordStopping(prepared.leaseId(), List.of(), List.of(target));
        if (resolved) holds.resolveStopping(prepared.leaseId(), targetAttempt, 2);
        var image = holds.checkpoint(wall, System.nanoTime());
        assertEquals(8, CheckpointValues.number(image, "formatVersion"));
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var decoded =
                HoldCheckpoint.decode(
                                CheckpointValues.object(
                                        mapper.readValue(
                                                mapper.writeValueAsBytes(image.asMap()),
                                                Map.class)))
                        .live()
                        .get(0);
        if (resolved)
            assertEquals(
                    target,
                    StopRecoveryCheckpoint.validateResolved(
                            decoded.stopProofs().get(0).confirmation(), targetAttempt, "CLAIMED"));
        else assertEquals(List.of(target), decoded.pendingStops());
        for (int old = 2; old <= 7; old++) {
            var downgraded = with(image, "formatVersion", old);
            assertThrows(InvalidCheckpointException.class, () -> HoldCheckpoint.decode(downgraded));
        }
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptStopProof.validateCheckpoint(target.local()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void executionStopAndUnclaimedRevocationCanShareOneArchiveWithoutLosingEitherProof(
            boolean resolved) {
        java.util.function.Supplier<Task> unused =
                () -> {
                    throw new AssertionError("Codec invoked a task");
                };
        var graph =
                merak.graph.ActorAgentGraph.builder()
                        .node("source", List.of(), unused)
                        .node("target", List.of(), unused)
                        .node("queued", List.of(), unused)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var ready = coordinator.takeReady(3);
        var source = ready.get(0).attempt();
        var target = ready.get(1).attempt();
        var queued = ready.get(2).attempt();
        assertTrue(coordinator.started(source));
        assertTrue(coordinator.started(target));
        var holds = new EvolutionHolds();
        var wall = Instant.now();
        var execution =
                holds.prepare(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("target"), Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        merak.graph.GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(execution);
        holds.recordStopping(
                execution.leaseId(),
                List.of(),
                List.of(active(target, "worker").pendingTarget().orElseThrow()));
        if (resolved) holds.resolveStopping(execution.leaseId(), target, 2);
        var dispatch =
                holds.prepareDispatchRevocation(
                        source,
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("queued"), Duration.ofSeconds(10)),
                        coordinator.index().topologySnapshot(),
                        merak.graph.GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime());
        coordinator.hold(dispatch);
        var lease = new DispatchGate().issue(queued);
        assertTrue(lease.revoke());
        holds.recordRevoking(
                dispatch.leaseId(), List.of(), List.of(RevokedDispatchCheckpoint.capture(lease)));
        if (resolved) {
            holds.resolveDispatch(dispatch.leaseId(), queued, 2);
            coordinator.confirmStopping(dispatch.leaseId());
            coordinator.confirmedHold(
                    holds.confirmRestored(
                            dispatch.leaseId(), coordinator.index().topologySnapshot()));
        }
        var image = holds.checkpoint(wall, System.nanoTime());
        assertEquals(8, CheckpointValues.number(image, "formatVersion"));
        var decoded = HoldCheckpoint.decode(image);
        assertEquals(2, decoded.live().size());
        var executionLive =
                decoded.live().stream()
                        .filter(live -> live.issueId().equals(execution.leaseId()))
                        .findFirst()
                        .orElseThrow();
        var dispatchLive =
                decoded.live().stream()
                        .filter(live -> live.issueId().equals(dispatch.leaseId()))
                        .findFirst()
                        .orElseThrow();
        assertEquals(resolved ? 1 : 0, executionLive.stopProofs().size());
        assertEquals(resolved ? 0 : 1, executionLive.pendingStops().size());
        assertEquals(resolved ? 1 : 0, dispatchLive.stopProofs().size());
        assertEquals(resolved ? 0 : 1, dispatchLive.pendingDispatches().size());
        assertEquals(image, HoldCheckpoint.encode(decoded));
    }
}
