package merak;

import merak.api.*;
import merak.graph.ConfigurationSchema;
import org.junit.jupiter.api.Test;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EventWaitContractTest {
    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                new NodeIdentity(UUID.randomUUID(), "/", "n", 0, 0), 1, UUID.randomUUID(), 0, 1);
    }

    private static WaitRequest request() {
        return new WaitRequest(
                "e", Values.empty(), ConfigurationSchema.anyObject(), Duration.ofSeconds(1), 1000);
    }

    @Test
    void metadataAndPayloadAreDeeplyFrozenAndDefaultDescriptionsExcludeData() {
        var nested = new ArrayList<>(List.of("secret-marker"));
        var values = Values.of("nested", nested);
        var request =
                new WaitRequest(
                        "e", values, ConfigurationSchema.anyObject(), Duration.ofSeconds(1), 1000);
        var event =
                new WaitEvent(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        attempt(),
                        "e",
                        Instant.now(),
                        values);
        nested.clear();
        assertEquals(List.of("secret-marker"), request.metadata().require("nested", List.class));
        assertEquals(request.metadata(), event.payload());
        assertFalse(request.toString().contains("secret-marker"));
        assertFalse(event.toString().contains("secret-marker"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new WaitRequest(
                                "e",
                                Values.of("x", new Object()),
                                ConfigurationSchema.anyObject(),
                                Duration.ofSeconds(1),
                                1000));
    }

    @Test
    void waitLimitsAreFiniteAndMetadataHasItsOwnByteBound() {
        for (var duration :
                List.of(Duration.ZERO, Duration.ofNanos(-1), Duration.ofSeconds(Long.MAX_VALUE)))
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new WaitRequest(
                                    "e",
                                    Values.empty(),
                                    ConfigurationSchema.anyObject(),
                                    duration,
                                    1000));
        for (int bytes : List.of(0, 1, 1_048_577))
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new WaitRequest(
                                    "e",
                                    Values.empty(),
                                    ConfigurationSchema.anyObject(),
                                    Duration.ofSeconds(1),
                                    bytes));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new WaitRequest(
                                "e",
                                Values.of("text", "汉".repeat(10)),
                                ConfigurationSchema.anyObject(),
                                Duration.ofSeconds(1),
                                20));
    }

    @Test
    void snapshotAcceptanceAndOutputHaveExplicitVersionedContracts() {
        var waitId = UUID.randomUUID();
        var eventId = UUID.randomUUID();
        var attempt = attempt();
        var expiry = Instant.now().plusSeconds(1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new WaitSnapshot(
                                waitId,
                                attempt,
                                request(),
                                expiry,
                                WaitSnapshot.Phase.WAITING,
                                Optional.of(eventId)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new WaitSnapshot(
                                waitId,
                                attempt,
                                request(),
                                expiry,
                                WaitSnapshot.Phase.RESUMED,
                                Optional.empty()));
        var snapshot =
                new WaitSnapshot(
                        waitId,
                        attempt,
                        request(),
                        expiry,
                        WaitSnapshot.Phase.WAITING,
                        Optional.empty());
        assertEquals(attempt, snapshot.event(eventId, Values.empty()).attempt());
        var result = new WaitResult(waitId, eventId, "e", Values.of("answer", 42));
        assertEquals(result, WaitResult.from(result.toValues()));
        assertThrows(
                IllegalArgumentException.class,
                () -> WaitResult.from(Values.of("event", Map.of("formatVersion", 2))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        WaitResult.from(
                                Values.of(
                                        "event",
                                        Map.of(
                                                "formatVersion",
                                                1,
                                                "waitId",
                                                "invalid",
                                                "eventId",
                                                eventId.toString(),
                                                "key",
                                                "e",
                                                "payload",
                                                Map.of()))));
    }

    @Test
    void mixedControlActionsAreRejectedAndExistingOutcomeConstructorsStillWork() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(
                                        new LoopRequest(
                                                "rounds",
                                                Values.empty(),
                                                java.util.Optional.empty())),
                                Optional.of(request()),
                                java.util.Optional.empty()));
        assertTrue(
                new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty())
                        .waitForEvent()
                        .isEmpty());
        assertTrue(
                new TaskOutcome(
                                Values.empty(),
                                Values.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty())
                        .waitForEvent()
                        .isEmpty());
        assertTrue(
                TaskOutcome.waiting(Values.empty(), Values.empty(), request())
                        .waitForEvent()
                        .isPresent());
    }

    @Test
    void builderConfigurationRetainsFiniteDefaults() {
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .queueCapacity(10)
                        .maxActiveJobs(10)
                        .compilerThreads(1)
                        .compilerQueueCapacity(10)
                        .closeTimeoutMillis(1000)
                        .cancellationThreads(1)
                        .cancellationQueueCapacity(10)
                        .callbackThreads(1)
                        .callbackQueueCapacity(10)
                        .completionThreads(1)
                        .completionQueueCapacity(10)
                        .observerThreads(1)
                        .observerQueueCapacity(10)
                        .eventHistoryCapacity(10)
                        .observerBufferCapacity(10)
                        .maxNodesPerRun(100)
                        .maxAdmittedNodes(1000)
                        .maxMaterializedNodes(10)
                        .maxResourceWaiters(10)
                        .maxInFlightAsyncOperations(20)
                        .asyncCategoryLimits(Map.of("lookup", 2))
                        .maxAttemptsPerRun(100)
                        .maxRetainedAttemptRecords(1000)
                        .defaultTaskTimeout(1000)
                        .build();
        config.validate();
        assertEquals(1024, config.maxEventWaitsPerRun());
        assertEquals(4096, config.maxEventWaits());
        assertEquals(65536, config.maxEventBytes());
        assertEquals(20, config.maxInFlightAsyncOperations());
        assertEquals(Map.of("lookup", 2), config.asyncCategoryLimits());
        assertThrows(
                IllegalArgumentException.class,
                () -> config.toBuilder().maxEventWaits(0).build().validate());
        assertThrows(
                IllegalArgumentException.class,
                () -> config.toBuilder().maxEventBytes(1_048_577).build().validate());
    }
}
