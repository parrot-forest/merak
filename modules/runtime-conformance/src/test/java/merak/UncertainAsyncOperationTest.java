package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class UncertainAsyncOperationTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitUncertainStartOrStageDoesNotRefundExternalQuotaOrAutomaticallyRetry(
            boolean synchronous) throws Exception {
        var control = new AtomicReference<AsyncTaskControl>();
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("read", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    calls.incrementAndGet();
                                                    var failure =
                                                            new UncertainAsyncOperationException(
                                                                    new java.io.IOException(
                                                                            "connection state unknown"));
                                                    if (synchronous) throw failure;
                                                    return CompletableFuture.failedFuture(
                                                            new CompletionException(failure));
                                                });
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofSeconds(5),
                        Set.of(RetryPolicy.FailureKind.FAILURE));
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "read",
                                List.of(),
                                new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null),
                                registry.bind(new TaskReference("read", "1"), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("uncertain", graph));
            var result = handle.await();
            assertInstanceOf(UncertainAsyncOperationException.class, result.cause());
            assertEquals(1, calls.get());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            assertTrue(control.get().acknowledgeCancellation());
            assertFalse(control.get().acknowledgeCancellation());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            var old = handle.nodeSnapshots();
            assertSame(result, handle.await());
            assertEquals(old, handle.nodeSnapshots());
        }
    }

    @Test
    void ordinarySynchronousStartFailureKeepsTheExistingReleaseContract() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "read",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    throw new java.io.IOException("not started");
                                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertInstanceOf(
                    java.io.IOException.class,
                    engine.submit(MerakJob.of("ordinary", graph)).await().cause());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }
}
