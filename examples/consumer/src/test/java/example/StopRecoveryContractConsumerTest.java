package example;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class StopRecoveryContractConsumerTest {
    private static StopRecoveryRequest request(long owner) {
        var id = UUID.randomUUID();
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(id, "/", "sdk", 0, 0), 1, UUID.randomUUID(), 0, 1);
        var state = new TaskStateSnapshot(1, Values.of("operationId", attempt.id().toString()));
        return new StopRecoveryRequest(
                attempt,
                owner,
                0,
                Instant.now().plusSeconds(10),
                new TaskCheckpointView(
                        id,
                        0,
                        true,
                        Values.empty(),
                        Map.of("sdk.intent", state),
                        Map.of(),
                        Map.of(),
                        java.util.Map.of()),
                java.util.Optional.empty());
    }

    @Test
    void anExternalProjectCanBindAndValidateTheDedicatedStopRecoveryContract() throws Exception {
        var queries = new AtomicInteger();
        var reference = new TaskReference("sdk", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        throw new AssertionError("Stop recovery created an ordinary task");
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(
                                request.attempt().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("sdk.intent")
                                        .data()
                                        .require("operationId", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                StopRecoveryStatus.STOPPED_NO_EFFECT);
                    }
                };
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT),
                                factory);
        var binding = registry.bind(reference, Values.empty());
        var request = request(1);
        binding.validateStopRecovery(request);
        assertTrue(binding.recoversStop());
        assertFalse(binding.resumesInFlight());
        assertEquals(0, queries.get());
        assertEquals(
                StopRecoveryStatus.STOPPED_NO_EFFECT,
                binding.recoverStop(
                                new StopRecoveryContext(request, () -> false, action -> () -> {}))
                        .toCompletableFuture()
                        .get());
        assertEquals(1, queries.get());
        assertThrows(
                UnsupportedOperationException.class,
                () -> request.checkpoint().taskStates().clear());
    }

    @Test
    void stopRecoveryKeepsUnknownAndObservedEffectsDistinctFromNoEffectConfirmation() {
        assertEquals(
                Set.of("STOPPED_NO_EFFECT", "PENDING", "EFFECT_OBSERVED", "UNKNOWN"),
                Arrays.stream(StopRecoveryStatus.values())
                        .map(Enum::name)
                        .collect(java.util.stream.Collectors.toSet()));
        assertThrows(IllegalArgumentException.class, () -> request(0));
    }

    @Test
    void checkpointViewFreezesRuntimeParametersWithDefaultSlotsAndNumericTypes() {
        var defaults = new ArrayList<>(List.of("original"));
        var named = new LinkedHashMap<String, Object>(Map.of("integer", 3));
        var parameters = new merak.core.base.ValueMap();
        parameters.setObject(defaults);
        parameters.setObject("named", named);
        parameters.setObject("long", 7L);
        var view =
                new TaskCheckpointView(
                        UUID.randomUUID(),
                        0,
                        true,
                        Values.from(parameters),
                        Map.of(),
                        Map.of(),
                        Map.of("/", Values.from(parameters)),
                        java.util.Map.of());
        defaults.add("later");
        named.put("integer", 4);
        assertEquals(List.of("original"), view.parameters().defaultValue());
        assertEquals(Map.of("integer", 3), view.parameters().require("named", Map.class));
        assertInstanceOf(Long.class, view.parameters().get("long").orElseThrow());
        assertEquals(view.parameters(), view.scopeParameters().get("/"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> view.parameters().require("named", Map.class).clear());
        assertThrows(UnsupportedOperationException.class, () -> view.scopeParameters().clear());
    }
}
