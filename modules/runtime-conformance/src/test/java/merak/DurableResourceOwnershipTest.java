package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class DurableResourceOwnershipTest {
    private static ThreadPoolExecutor pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8));
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(2);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(row -> row.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(row -> row.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static void resources(
            MerakEngine engine, int jobs, int nodes, int attempts, int waits) {
        eventually(
                () ->
                        engine.activeJobCount() == jobs
                                && engine.resourceStatistics().admittedNodes() == nodes
                                && engine.resourceStatistics().retainedAttemptRecords() == attempts
                                && engine.resourceStatistics().activeEventWaits() == waits);
        if (jobs == 0) {
            assertEquals(0, engine.resourceStatistics().reservedNodeCells());
            assertEquals(0, engine.queuedTaskCount());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void durablePauseCloseReleasesLocalQuotasAndRestoreRejectsCapacityBeforeClaim(boolean borrowed)
            throws Exception {
        var workers = pool();
        var compilers = pool();
        var calls = new AtomicInteger();
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .queueCapacity(8)
                        .compilerThreads(1)
                        .compilerQueueCapacity(8)
                        .maxActiveJobs(2)
                        .maxNodesPerRun(1)
                        .maxAdmittedNodes(2)
                        .maxMaterializedNodes(1)
                        .maxAttemptsPerRun(1)
                        .maxRetainedAttemptRecords(2)
                        .maxEventWaitsPerRun(1)
                        .maxEventWaits(1)
                        .workerExecutor(borrowed ? workers : null)
                        .compilerExecutor(borrowed ? compilers : null)
                        .build();
        var reference = new TaskReference("wait", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(40),
                                                            1024));
                                        });
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "quota",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "wait",
                                                List.of(),
                                                tasks.bind(reference, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        UUID id;
        WaitSnapshot originalWait;
        StoredRun suspended;
        try (var store = new JdbcRunStore(data)) {
            try (var first =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        first.submitDurable(
                                        MerakJob.of("original", graph)
                                                .withTimeout(Duration.ofSeconds(45)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                originalWait = waiting(handle);
                resources(first, 1, 1, 1, 1);
                first.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                resources(first, 0, 0, 0, 0);
                var stopped =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        handle.completion()
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertInstanceOf(RunSuspendedException.class, stopped.getCause());
                suspended = store.load(id).orElseThrow();
                assertTrue(suspended.suspended());
                assertEquals(RunState.WAITING, suspended.state());
            }
            assertEquals(suspended, store.load(id).orElseThrow());
            assertFalse(workers.isShutdown());
            assertFalse(compilers.isShutdown());
            assertEquals(42, workers.submit(() -> 42).get(3, TimeUnit.SECONDS));
            assertEquals(43, compilers.submit(() -> 43).get(3, TimeUnit.SECONDS));
            try (var next =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var keeper =
                        next.submitDurable(
                                        MerakJob.of("keeper", graph)
                                                .withTimeout(Duration.ofSeconds(45)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                waiting(keeper);
                resources(next, 1, 1, 1, 1);
                var blocked =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        next.resume(id)
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.OVERLOADED,
                        assertInstanceOf(DurabilityException.class, blocked.getCause()).reason());
                assertEquals(suspended, store.load(id).orElseThrow());
                resources(next, 1, 1, 1, 1);
                assertEquals(2, calls.get());
                assertTrue(keeper.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, keeper.await().status());
                resources(next, 0, 0, 0, 0);
                var restored = next.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(restored);
                resources(next, 1, 1, 1, 1);
                assertEquals(originalWait.waitId(), wait.waitId());
                assertEquals(originalWait.attempt().id(), wait.attempt().id());
                assertEquals(2, wait.attempt().ownerEpoch());
                assertEquals(1, wait.attempt().number());
                assertEquals(suspended.deadline(), store.load(id).orElseThrow().deadline());
                assertEquals(2, calls.get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        restored.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertTrue(restored.await().isSucceed());
                resources(next, 0, 0, 0, 0);
                assertEquals(2, calls.get());
            }
            assertFalse(workers.isShutdown());
            assertFalse(compilers.isShutdown());
            assertEquals(44, workers.submit(() -> 44).get(3, TimeUnit.SECONDS));
            assertEquals(45, compilers.submit(() -> 45).get(3, TimeUnit.SECONDS));
        } finally {
            workers.shutdownNow();
            compilers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compilers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
