package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class DurableMetricsIntegrationTest {
    private static WaitSnapshot waiting(JobHandle handle) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (true) {
                        var found =
                                handle.waitSnapshots().values().stream()
                                        .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (found.isPresent()) return found.get();
                        Thread.sleep(1);
                    }
                });
    }

    @Test
    void
            actualStorageAndAdmissionAreMeasuredWithoutCountingSuspensionAsFailedOrReplayingWaitHistory()
                    throws Exception {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("wait", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var binding =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        context -> {
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(15),
                                                            1024));
                                        })
                        .bind(descriptor.reference(), Values.empty());
        var graph =
                graphs.publish(
                                "metrics",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder().node("wait", List.of(), binding).build(),
                                null)
                        .graph();
        try (var store = new JdbcRunStore(source);
                var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(1)
                                        .maxActiveJobs(1)
                                        .build()
                                        .toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(MerakJob.of("metrics", graph))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            waiting(handle);
            assertThrows(
                    RejectedExecutionException.class,
                    () -> engine.submitDurable(MerakJob.of("rejected", graph)));
            assertThrows(RejectedExecutionException.class, () -> engine.resume(UUID.randomUUID()));
            assertEquals(2, engine.metrics().rejected());
            assertEquals(1, engine.metrics().control().waits().get(NodeState.WAITING_EVENT));
            engine.suspend(handle.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS));
            assertInstanceOf(RunSuspendedException.class, failure.getCause());
            var paused = engine.metrics();
            assertEquals(1, paused.control().durableSuspensions());
            assertEquals(0, paused.terminalCounts().get(MerakJobResult.Status.FAILED));
            assertEquals(0, paused.control().durableOwnerFailures());
            var restored =
                    engine.resume(handle.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
            var wait = waiting(restored);
            assertEquals(1, engine.metrics().control().waits().get(NodeState.WAITING_EVENT));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    restored.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .status());
            assertEquals(42, restored.await().result().get("answer", Integer.class).get());
            var metrics = engine.metrics();
            assertEquals(4, metrics.submissions());
            assertEquals(2, metrics.rejected());
            assertEquals(1, metrics.terminalCounts().get(MerakJobResult.Status.SUCCEEDED));
            assertEquals(0, metrics.terminalCounts().get(MerakJobResult.Status.FAILED));
            assertTrue(metrics.storage().accepted() >= 4);
            assertEquals(0, metrics.storage().failures());
            assertTrue(metrics.storage().queueNanos() > 0);
            assertTrue(metrics.storage().operationNanos() > 0);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.storageStatistics().reserved() != 0) Thread.sleep(1);
                    });
            assertEquals(0, engine.storageStatistics().queued());
            assertTrue(engine.storageStatistics().accepted() >= 4);
            assertEquals(1, paused.control().durableSuspensions());
            assertEquals(0, paused.terminalCounts().get(MerakJobResult.Status.SUCCEEDED));
        }
    }
}
