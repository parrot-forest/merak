package merak.internal;

import org.junit.jupiter.api.Test;
import java.util.Map;
import java.util.concurrent.CancellationException;
import static org.junit.jupiter.api.Assertions.*;

class AttemptStopProofTest {
    @Test
    void aCheckpointRequiresRealWorkerActorAndEverySdkConfirmation() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var proof = new AttemptStopProof();
            proof.enter();
            proof.writeEntered();
            var sdk = operations.acquire("write");
            proof.external(sdk, true);
            proof.ended();
            proof.actorStopped(false);
            sdk.complete(new CancellationException());
            assertThrows(merak.api.InvalidCheckpointException.class, proof::checkpoint);
            sdk.acknowledgeCancellation();
            assertThrows(merak.api.InvalidCheckpointException.class, proof::checkpoint);
            proof.leave();
            var image = proof.checkpoint();
            AttemptStopProof.validateCheckpoint(image);
            for (var entry :
                    Map.<String, Object>of(
                                    "ended",
                                    false,
                                    "actorStopped",
                                    false,
                                    "workers",
                                    1,
                                    "unprovenWrites",
                                    1,
                                    "completedWrite",
                                    true)
                            .entrySet()) {
                var bad = new java.util.LinkedHashMap<>(image.asMap());
                bad.put(entry.getKey(), entry.getValue());
                assertThrows(
                        merak.api.InvalidCheckpointException.class,
                        () -> AttemptStopProof.validateCheckpoint(merak.api.Values.copyOf(bad)));
            }
            var row =
                    new java.util.LinkedHashMap<>(
                            CheckpointValues.object(
                                            CheckpointValues.list(image, "operations").get(0))
                                    .asMap());
            row.put("cancellationAcknowledged", false);
            var bad = new java.util.LinkedHashMap<>(image.asMap());
            bad.put("operations", java.util.List.of(row));
            assertThrows(
                    merak.api.InvalidCheckpointException.class,
                    () -> AttemptStopProof.validateCheckpoint(merak.api.Values.copyOf(bad)));
            assertThrows(
                    UnsupportedOperationException.class, () -> image.asMap().put("workers", 1));
        }
    }

    @Test
    void actorStopAndPipelineEndDoNotProveTheWorkerHasReturned() {
        var proof = new AttemptStopProof();
        proof.enter();
        proof.ended();
        proof.actorStopped(false);
        assertFalse(proof.confirmed());
        proof.leave();
        assertTrue(proof.confirmed());
    }

    @Test
    void cancellationOfAStageDoesNotProveTheExternalOperationStopped() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var lease = operations.acquire("default");
            var proof = new AttemptStopProof();
            proof.external(lease);
            proof.ended();
            proof.actorStopped(false);
            lease.complete(new CancellationException());
            assertFalse(proof.confirmed());
            assertEquals(1, operations.snapshot().inFlight());
            assertTrue(lease.acknowledgeCancellation());
            assertTrue(proof.confirmed());
        }
    }

    @Test
    void closingTheEngineAndAbandoningItsQuotaIsNotAStopAcknowledgement() {
        var operations = new AsyncOperations(2, Map.of());
        var proof = new AttemptStopProof();
        proof.external(operations.acquire("default"));
        proof.ended();
        proof.actorStopped(false);
        operations.close();
        assertFalse(proof.confirmed());
    }

    @Test
    void everyExternalOperationMustBeConfirmedAndNormalCompletionAlsoConfirmsIt() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var first = operations.acquire("default");
            var second = operations.acquire("default");
            var proof = new AttemptStopProof();
            proof.external(first);
            proof.external(second);
            proof.ended();
            proof.actorStopped(false);
            first.complete(null);
            assertFalse(proof.confirmed());
            second.complete(new IllegalStateException("Known completion"));
            assertTrue(proof.confirmed());
        }
    }

    @Test
    void anUnclaimedRevokedDispatchRequiresActorStopButNoPipelineInvocation() {
        var proof = new AttemptStopProof();
        assertFalse(proof.confirmed());
        proof.actorStopped(true);
        assertTrue(proof.confirmed());
    }

    @Test
    void writesNeedNoEffectCancellationAcknowledgementRatherThanNormalCompletion() {
        try (var operations = new AsyncOperations(3, Map.of())) {
            for (Throwable failure :
                    new Throwable[] {
                        null, new IllegalStateException("Write completed with a known error")
                    }) {
                var lease = operations.acquire("write");
                var proof = new AttemptStopProof();
                proof.writeEntered();
                proof.external(lease, true);
                proof.ended();
                proof.actorStopped(false);
                lease.complete(failure);
                assertFalse(proof.confirmed());
                assertTrue(proof.hasCompletedWrite());
                assertFalse(lease.acknowledgeCancellation());
                assertFalse(proof.confirmed());
            }
            var lease = operations.acquire("write");
            var proof = new AttemptStopProof();
            proof.writeEntered();
            proof.external(lease, true);
            proof.ended();
            proof.actorStopped(false);
            lease.requestCancellation();
            assertTrue(lease.acknowledgeCancellation());
            assertTrue(proof.confirmed());
            assertFalse(proof.hasCompletedWrite());
        }
    }

    @Test
    void earlierCompletedWritesCannotBeForgottenWhenLaterOperationsAreRegistered() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var proof = new AttemptStopProof();
            proof.writeEntered();
            var write = operations.acquire("write");
            proof.external(write, true);
            write.complete(null);
            var read = operations.acquire("read");
            proof.external(read);
            read.acknowledgeCancellation();
            proof.ended();
            proof.actorStopped(false);
            assertTrue(proof.hasCompletedWrite());
            assertFalse(proof.confirmed());
        }
    }

    @Test
    void synchronousWriteOrFailureBeforeSdkRegistrationCannotBeProvenSafe() {
        var proof = new AttemptStopProof();
        proof.writeEntered();
        proof.ended();
        proof.actorStopped(false);
        assertFalse(proof.confirmed());
    }

    @Test
    void everyWriteInThePipelineNeedsItsOwnAcknowledgement() {
        try (var operations = new AsyncOperations(2, Map.of())) {
            var proof = new AttemptStopProof();
            proof.writeEntered();
            var first = operations.acquire("write");
            proof.external(first, true);
            proof.writeEntered();
            var second = operations.acquire("write");
            proof.external(second, true);
            proof.ended();
            proof.actorStopped(false);
            first.acknowledgeCancellation();
            assertFalse(proof.confirmed());
            second.acknowledgeCancellation();
            assertTrue(proof.confirmed());
        }
    }
}
