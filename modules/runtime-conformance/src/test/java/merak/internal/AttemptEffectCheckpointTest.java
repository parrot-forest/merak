package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AttemptEffectCheckpointTest {
    @Test
    void onlyOwnerChangesToTheSameLogicalAttemptCountAsAdditionalRecoveryRecords() {
        var first = attempt();
        var retry = new AttemptIdentity(first.node(), 2, UUID.randomUUID(), 2, 3);
        var generation =
                new AttemptIdentity(
                        new NodeIdentity(first.node().runId(), "/", "sdk", 0, 1),
                        1,
                        first.id(),
                        2,
                        1);
        var iteration =
                new AttemptIdentity(
                        new NodeIdentity(first.node().runId(), "/", "sdk", 1, 0),
                        1,
                        first.id(),
                        2,
                        1);
        assertEquals(
                2,
                AttemptEffectCheckpoint.recoveryRecords(
                        Set.of(
                                first,
                                CheckpointValues.owned(first, 2),
                                CheckpointValues.owned(first, 3),
                                retry,
                                generation,
                                iteration)));
    }

    @Test
    void claimAndEffectCaptureCannotProduceAnUnclaimedSnapshotWithWorkerEffects() throws Exception {
        var start = new java.util.concurrent.CyclicBarrier(2);
        var gate = new DispatchGate();
        var next = new java.util.concurrent.atomic.AtomicReference<DispatchGate.Lease>();
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var worker =
                new Thread(
                        () -> {
                            try {
                                for (int turn = 0; turn < 2000; turn++) {
                                    start.await();
                                    var lease = next.get();
                                    assertTrue(lease.claim());
                                    lease.stopProof().enter();
                                    lease.stopProof().leave();
                                    lease.finish();
                                    start.await();
                                }
                            } catch (Throwable error) {
                                failure.set(error);
                                start.reset();
                            }
                        },
                        "effect-capture-race");
        worker.start();
        try {
            for (int turn = 0; turn < 2000; turn++) {
                var lease = gate.issue(attempt());
                next.set(lease);
                start.await(5, java.util.concurrent.TimeUnit.SECONDS);
                AttemptEffectCheckpoint.capture(lease, true, List.of());
                start.await(5, java.util.concurrent.TimeUnit.SECONDS);
            }
        } finally {
            worker.interrupt();
            worker.join(5000);
        }
        assertFalse(worker.isAlive());
        assertNull(failure.get());
    }

    @Test
    void sdkConfirmationSnapshotKeepsTheTwoFactsConsistentAndDoesNotChangeAfterAcknowledgement() {
        try (var operations = new AsyncOperations(1, Map.of())) {
            var sdk = operations.acquire("sdk");
            var before = sdk.confirmation();
            assertFalse(before.completed());
            assertFalse(before.cancellationAcknowledged());
            assertTrue(sdk.acknowledgeCancellation());
            var after = sdk.confirmation();
            assertTrue(after.completed());
            assertTrue(after.cancellationAcknowledged());
            assertFalse(before.completed());
            assertFalse(before.cancellationAcknowledged());
        }
    }

    @Test
    void oneStopImageRemainsValidWhenSdkSettlementChangesTheLiveLease() {
        var lease = new DispatchGate().issue(attempt());
        assertTrue(lease.claim());
        try (var operations = new AsyncOperations(1, Map.of())) {
            var sdk = operations.acquire("sdk");
            lease.stopProof().external(sdk, false, 0);
            lease.finish();
            lease.stopProof().actorStopped(false);
            var binding =
                    new StopRecoveryCheckpoint.Binding(
                            0, new merak.graph.TaskReference("sdk", "1"), "a".repeat(64));
            var pending = AttemptEffectCheckpoint.capture(lease, true, List.of(binding));
            assertFalse(pending.confirmed());
            assertTrue(pending.pendingTarget().isPresent());
            sdk.complete(null);
            assertTrue(lease.stopProof().confirmed());
            assertFalse(
                    pending.confirmed(),
                    "The pending classification and its encoding share one immutable image");
            assertDoesNotThrow(
                    () -> StopRecoveryCheckpoint.encode(pending.pendingTarget().orElseThrow()));
            var stopped = AttemptEffectCheckpoint.capture(lease, true, List.of(binding));
            assertTrue(stopped.confirmed());
            assertTrue(stopped.pendingTarget().isEmpty());
            assertDoesNotThrow(stopped::stopProof);
        }
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/", "sdk", 0, 0), 1, UUID.randomUUID(), 0, 1);
    }

    private static AttemptEffectCheckpoint.Entry entry(
            AttemptIdentity attempt, AttemptStopProof proof) {
        return new AttemptEffectCheckpoint.Entry(
                attempt, "FINISHED", true, proof.effectsCheckpoint(), List.of(), 0);
    }

    @Test
    void mutableLocalWorkAndPendingSdkRoundTripWithoutBecomingStopProof() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var proof = new AttemptStopProof();
            proof.enter();
            proof.writeEntered();
            var sdk = operations.acquire("sdk");
            proof.external(sdk, true, 2);
            var attempt = attempt();
            var saved =
                    new AttemptEffectCheckpoint.Image(Map.of(attempt, entry(attempt, proof)))
                            .checkpoint();
            proof.leave();
            proof.ended();
            proof.actorStopped(false);
            sdk.acknowledgeCancellation();
            assertTrue(proof.confirmed());
            var decoded = AttemptEffectCheckpoint.decode(saved, 1).entries().get(attempt);
            assertFalse(decoded.confirmed());
            assertFalse(decoded.writeObserved());
            assertEquals(1, CheckpointValues.number(decoded.local(), "workers"));
            assertFalse(
                    CheckpointValues.flag(
                            CheckpointValues.object(
                                    CheckpointValues.list(decoded.local(), "operations").get(0)),
                            "completed"));
            assertThrows(InvalidCheckpointException.class, () -> decoded.resolved(1));
        }
    }

    @Test
    void completedWriteIsStickyAfterLaterReadAndCanNeverResolveToNoEffect() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var proof = new AttemptStopProof();
            proof.writeEntered();
            var write = operations.acquire("write");
            proof.external(write, true, 0);
            write.complete(null);
            var read = operations.acquire("read");
            proof.external(read, false, 1);
            read.complete(null);
            proof.ended();
            proof.actorStopped(false);
            var attempt = attempt();
            var image = new AttemptEffectCheckpoint.Image(Map.of(attempt, entry(attempt, proof)));
            var decoded =
                    AttemptEffectCheckpoint.decode(image.checkpoint(), 1).entries().get(attempt);
            assertTrue(decoded.writeObserved());
            assertFalse(decoded.confirmed());
            assertThrows(InvalidCheckpointException.class, () -> decoded.resolved(1));
        }
    }

    @Test
    void recoveryResolutionRetainsTheOriginalUnconfirmedSdkFacts() {
        try (var operations = new AsyncOperations(1, Map.of())) {
            var proof = new AttemptStopProof();
            var read = operations.acquire("read");
            proof.external(read, false, 0);
            proof.ended();
            proof.actorStopped(false);
            var attempt = attempt();
            var original = entry(attempt, proof);
            var resolved = original.resolved(2);
            var decoded =
                    AttemptEffectCheckpoint.decode(
                                    new AttemptEffectCheckpoint.Image(Map.of(attempt, resolved))
                                            .checkpoint(),
                                    1)
                            .entries()
                            .get(attempt);
            assertFalse(original.confirmed());
            assertTrue(decoded.confirmed());
            assertEquals(original.local(), decoded.local());
            assertEquals(2, decoded.resolvedEpoch());
            assertFalse(
                    CheckpointValues.flag(
                            CheckpointValues.object(
                                    CheckpointValues.list(decoded.local(), "operations").get(0)),
                            "completed"));
            read.acknowledgeCancellation();
        }
    }

    @Test
    void legacyCoverageCannotBypassCompleteEffectsAndDuplicatesOrLimitsAreRejected() {
        var attempt = attempt();
        var proof = new AttemptStopProof();
        proof.ended();
        proof.actorStopped(false);
        var entry = entry(attempt, proof);
        var image = new AttemptEffectCheckpoint.Image(Map.of(attempt, entry)).checkpoint();
        var decoded = AttemptEffectCheckpoint.decode(image, 1);
        assertEquals(Map.of(attempt, entry), decoded.entries());
        var legacy = new LinkedHashMap<>(image.asMap());
        legacy.put(
                "unknownThrough",
                List.of(Map.of("node", CheckpointValues.node(attempt.node()), "attempts", 1)));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptEffectCheckpoint.decode(Values.copyOf(legacy), 1));
        assertThrows(
                InvalidCheckpointException.class, () -> AttemptEffectCheckpoint.decode(image, 0));
        var duplicate = new LinkedHashMap<>(image.asMap());
        var rows = CheckpointValues.list(image, "entries");
        duplicate.put("entries", List.of(rows.get(0), rows.get(0)));
        assertThrows(
                InvalidCheckpointException.class,
                () -> AttemptEffectCheckpoint.decode(Values.copyOf(duplicate), 2));
    }
}
