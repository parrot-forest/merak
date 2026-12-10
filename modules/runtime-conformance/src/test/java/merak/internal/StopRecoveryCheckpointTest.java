package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class StopRecoveryCheckpointTest {
    private static Values with(Values row, String key, Object value) {
        var map = new LinkedHashMap<>(row.asMap());
        map.put(key, value);
        return Values.copyOf(map);
    }

    private static ActorAgentGraph.Node node(boolean write) {
        return node(write, false);
    }

    private static class SdkFactory implements StopRecoveryTaskFactory {
        @Override
        public Task apply(Values configuration) {
            throw new AssertionError("Codec invoked a factory");
        }

        @Override
        public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {}

        @Override
        public java.util.concurrent.CompletionStage<StopRecoveryStatus> recoverStop(
                Values configuration, StopRecoveryContext context) {
            throw new AssertionError("Codec invoked an SDK");
        }
    }

    private static final class ExecutionFactory extends SdkFactory
            implements ExecutionStopRecoveryTaskFactory {}

    private static ActorAgentGraph.Node node(boolean write, boolean execution) {
        var reference = new TaskReference("sdk", "1");
        StopRecoveryTaskFactory factory = execution ? new ExecutionFactory() : new SdkFactory();
        var descriptor =
                new TaskDescriptor(
                        reference,
                        ConfigurationSchema.anyObject(),
                        write ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.RECONCILE,
                        write
                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                : TaskDescriptor.StopContract.NONE);
        return ActorAgentGraph.builder()
                .node(
                        "sdk",
                        List.of(),
                        new TaskRegistry()
                                .registerVersion(descriptor, factory)
                                .bind(reference, Values.empty()))
                .build()
                .nodes()
                .get("sdk");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void explicitExecutionRecoveryKeepsAnUnexitedStackAsAFactRatherThanPretendingItExited(
            boolean write) throws Exception {
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(UUID.randomUUID(), "/", "sdk", 0, 0),
                        1,
                        UUID.randomUUID(),
                        1,
                        1);
        var lease = new DispatchGate().issue(attempt);
        assertTrue(lease.claim());
        lease.stopProof().enter();
        var target =
                assertDoesNotThrow(
                        () ->
                                StopRecoveryCheckpoint.capture(
                                        lease, StopRecoveryCheckpoint.bindings(node(write, true))));
        var encoded = StopRecoveryCheckpoint.encode(target);
        assertEquals(true, encoded.get("executionFence").orElseThrow());
        assertEquals(1, CheckpointValues.number(target.local(), "workers"));
        assertFalse(CheckpointValues.flag(target.local(), "ended"));
        assertFalse(CheckpointValues.flag(target.local(), "actorStopped"));
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        assertEquals(
                target,
                StopRecoveryCheckpoint.decode(
                        mapper.readValue(mapper.writeValueAsBytes(encoded.asMap()), Map.class)));
        StopRecoveryCheckpoint.validateBindings(node(write, true), target);
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryCheckpoint.validateBindings(node(write), target));
        var resolved = StopRecoveryCheckpoint.resolved(target, 2);
        assertEquals(4, CheckpointValues.number(resolved.confirmation(), "formatVersion"));
        assertEquals(
                target,
                StopRecoveryCheckpoint.validateResolved(
                        resolved.confirmation(), attempt, "CLAIMED"));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryCheckpoint.validateResolved(
                                with(resolved.confirmation(), "formatVersion", 1),
                                attempt,
                                "CLAIMED"));
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryCheckpoint.decode(with(encoded, "executionFence", false)));
    }

    @Test
    void mixedAndLegacyPipelinesCannotExportAnUnexitedExecutionOrEraseACompletedWrite() {
        var full = node(false, true);
        var old = node(false);
        var mixed =
                new ActorAgentGraph.Node(
                        full.id(),
                        full.dependencies(),
                        List.of(full.pipeline().get(0), old.pipeline().get(0)),
                        full.bindings(),
                        full.executionPolicy(),
                        full.controls(),
                        full.fanOuts(),
                        full.loops(),
                        full.evolutionPolicy());
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(UUID.randomUUID(), "/", "sdk", 0, 0),
                        1,
                        UUID.randomUUID(),
                        1,
                        1);
        var lease = new DispatchGate().issue(attempt);
        assertTrue(lease.claim());
        lease.stopProof().enter();
        for (var definition : List.of(old, mixed))
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryCheckpoint.capture(
                                    lease, StopRecoveryCheckpoint.bindings(definition)));
        try (var operations = new AsyncOperations(1, Map.of())) {
            var sdk = operations.acquire("sdk");
            lease.stopProof().writeEntered();
            lease.stopProof().external(sdk, true, 0);
            sdk.complete(null);
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryCheckpoint.capture(
                                    lease, StopRecoveryCheckpoint.bindings(node(true, true))));
        }
    }

    private static StopRecoveryCheckpoint.Target pending(boolean write) {
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(UUID.randomUUID(), "/", "sdk", 0, 0),
                        1,
                        UUID.randomUUID(),
                        0,
                        1);
        var local =
                Values.copyOf(
                        Map.of(
                                "ended",
                                true,
                                "actorStopped",
                                true,
                                "workers",
                                0,
                                "unprovenWrites",
                                0,
                                "completedWrite",
                                false,
                                "operations",
                                List.of(
                                        Map.of(
                                                "pipelineIndex",
                                                0,
                                                "write",
                                                write,
                                                "completed",
                                                false,
                                                "cancellationAcknowledged",
                                                false))));
        return new StopRecoveryCheckpoint.Target(
                attempt, "FINISHED", local, StopRecoveryCheckpoint.bindings(node(write)));
    }

    @Test
    void readAndWriteTargetsRequireExplicitFormatAndFalseExecutionCapabilities() {
        for (boolean write : List.of(false, true)) {
            var target = pending(write);
            var image = StopRecoveryCheckpoint.encode(target);
            assertEquals(3, CheckpointValues.number(image, "formatVersion"));
            assertFalse(CheckpointValues.flag(image, "executionFence"));
            assertEquals(target, StopRecoveryCheckpoint.decode(image.asMap()));
            for (String field : List.of("formatVersion", "executionFence")) {
                var missing = new LinkedHashMap<>(image.asMap());
                missing.remove(field);
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> StopRecoveryCheckpoint.decode(missing));
            }
            var binding =
                    new LinkedHashMap<>(StopRecoveryCheckpoint.binding(target.bindings().get(0)));
            assertEquals(false, binding.remove("executionFence"));
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryCheckpoint.decode(
                                    with(image, "bindings", List.of(binding)).asMap()));
            for (int version : List.of(1, 2, 4)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                StopRecoveryCheckpoint.decode(
                                        with(image, "formatVersion", version).asMap()));
            }
            var resolved = StopRecoveryCheckpoint.resolved(target, 2);
            assertEquals(4, CheckpointValues.number(resolved.confirmation(), "formatVersion"));
            for (int version : List.of(1, 2, 3)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                StopRecoveryCheckpoint.validateResolved(
                                        with(resolved.confirmation(), "formatVersion", version),
                                        target.attempt(),
                                        target.dispatchState()));
            }
        }
    }

    @Test
    void pendingAndResolvedProofsRetainActualLocalAndSdkFactsThroughJson() throws Exception {
        for (boolean write : new boolean[] {false, true}) {
            var target = pending(write);
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var restored =
                    StopRecoveryCheckpoint.decode(
                            mapper.readValue(
                                    mapper.writeValueAsBytes(
                                            StopRecoveryCheckpoint.encode(target).asMap()),
                                    Map.class));
            assertEquals(target, restored);
            StopRecoveryCheckpoint.validateBindings(node(write), restored);
            var resolved = StopRecoveryCheckpoint.resolved(target, 2);
            assertEquals(
                    target,
                    StopRecoveryCheckpoint.validateResolved(
                            resolved.confirmation(), target.attempt(), "FINISHED"));
            assertFalse(
                    CheckpointValues.flag(
                            CheckpointValues.object(
                                    CheckpointValues.list(target.local(), "operations").get(0)),
                            "cancellationAcknowledged"));
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryCheckpoint.validateResolved(
                                    with(resolved.confirmation(), "resolution", "UNKNOWN"),
                                    target.attempt(),
                                    "FINISHED"));
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryCheckpoint.validateResolved(
                                    with(resolved.confirmation(), "ownerEpoch", 0),
                                    target.attempt(),
                                    "FINISHED"));
        }
    }

    @Test
    void incompleteLocalExitAndMismatchedOperationBindingsCannotRestore() {
        var target = pending(true);
        var image = StopRecoveryCheckpoint.encode(target);
        var bad = new ArrayList<Values>();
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
                        .entrySet())
            bad.add(
                    with(
                            image,
                            "local",
                            with(target.local(), entry.getKey(), entry.getValue()).asMap()));
        bad.add(with(image, "bindings", List.of()));
        bad.add(with(image, "dispatchState", "ISSUED"));
        bad.add(with(image, "dispatchState", "REVOKED"));
        var operations =
                CheckpointValues.object(CheckpointValues.list(target.local(), "operations").get(0));
        bad.add(
                with(
                        image,
                        "local",
                        with(
                                        target.local(),
                                        "operations",
                                        List.of(with(operations, "completed", true).asMap()))
                                .asMap()));
        bad.add(
                with(
                        image,
                        "local",
                        with(
                                        target.local(),
                                        "operations",
                                        List.of(with(operations, "pipelineIndex", 1).asMap()))
                                .asMap()));
        for (var data : bad)
            assertThrows(
                    InvalidCheckpointException.class, () -> StopRecoveryCheckpoint.decode(data));
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryCheckpoint.validateBindings(node(false), target));
        assertThrows(
                UnsupportedOperationException.class,
                () -> target.local().asMap().put("workers", 1));
    }

    @Test
    void aPendingSnapshotRequiresActualStackExitEvenAfterQuotaAbandonment() {
        try (var operations = new AsyncOperations(1, Map.of())) {
            var proof = new AttemptStopProof();
            proof.enter();
            var sdk = operations.acquire("sdk");
            proof.external(sdk, false, 0);
            proof.ended();
            proof.actorStopped(false);
            assertThrows(InvalidCheckpointException.class, proof::pendingCheckpoint);
            proof.leave();
            assertFalse(proof.confirmed());
            assertDoesNotThrow(proof::pendingCheckpoint);
            operations.close();
            assertFalse(proof.confirmed());
        }
    }
}
