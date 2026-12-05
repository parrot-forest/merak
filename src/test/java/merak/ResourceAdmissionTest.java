package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class ResourceAdmissionTest {
    private static MerakConfigurator configuration() {
        return new MerakConfigurator(4, 128, 8)
                .toBuilder().maxMaterializedNodes(1).maxResourceWaiters(8).build();
    }

    private static MerakJob one(String name, merak.api.Task task) {
        return MerakJob.of(
                name, ActorAgentGraph.builder().node("root", List.of(), () -> task).build());
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void assertReleased(MerakEngine engine) {
        var stats = engine.resourceStatistics();
        assertEquals(0, stats.admittedNodes());
        assertEquals(0, stats.reservedJobActors());
        assertEquals(0, stats.reservedNodeActors());
        assertEquals(0, stats.materializedNodeActors());
        assertEquals(0, stats.waitingRuns());
        assertEquals(stats.materializationGrants(), stats.materializationReleases());
    }

    @Test
    void onePermitCompletesDeepAndWideGraphsWithoutMaterializingAboveItsLimit() throws Exception {
        var count = new AtomicInteger();
        var violation = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(configuration())) {
            merak.api.Task task =
                    context -> {
                        if (engine.resourceStatistics().reservedNodeActors() > 1
                                || engine.materializedNodeCount() > 1) violation.incrementAndGet();
                        count.incrementAndGet();
                    };
            for (boolean chain : List.of(true, false)) {
                var builder = ActorAgentGraph.builder();
                for (int i = 0; i < 120; i++)
                    builder.node(
                            "n" + i,
                            chain && i > 0 ? List.of("n" + (i - 1)) : List.of(),
                            () -> task);
                var result = engine.runJob(MerakJob.of(chain ? "deep" : "wide", builder.build()));
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(120, result.outputs().size());
                assertReleased(engine);
            }
            assertEquals(240, count.get());
            assertEquals(0, violation.get());
            assertEquals(240, engine.resourceStatistics().materializationGrants());
        }
    }

    @Test
    void waitingRunsAreFifoAndDoNotCreateAttemptsBeforeReceivingAPermit() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var secondEntered = new CountDownLatch(1);
        var secondRelease = new CountDownLatch(1);
        var thirdEffects = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var first =
                    engine.submit(
                            one(
                                    "first",
                                    context -> {
                                        entered.countDown();
                                        release.await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var second =
                    engine.submit(
                            one(
                                    "second",
                                    context -> {
                                        secondEntered.countDown();
                                        secondRelease.await();
                                    }));
            eventually(() -> engine.resourceStatistics().waitingRuns() == 1);
            var third = engine.submit(one("third", context -> thirdEffects.incrementAndGet()));
            eventually(() -> engine.resourceStatistics().waitingRuns() == 2);
            assertEquals(NodeState.READY, second.nodeSnapshots().get("root").state());
            assertEquals(0, second.nodeSnapshots().get("root").attemptsStarted());
            assertEquals(1, engine.materializedNodeCount());
            assertEquals(3, engine.resourceStatistics().reservedJobActors());
            release.countDown();
            assertTrue(first.await().isSucceed());
            assertTrue(secondEntered.await(5, TimeUnit.SECONDS));
            assertEquals(0, thirdEffects.get());
            secondRelease.countDown();
            assertTrue(second.await().isSucceed());
            assertTrue(third.await().isSucceed());
            assertEquals(1, thirdEffects.get());
            assertReleased(engine);
        } finally {
            release.countDown();
            secondRelease.countDown();
        }
    }

    @Test
    void fullWaitQueueRejectsOnlyOverflowAndCancellationOrDeadlineRemovesWaitingRegistration()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var effects = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration().toBuilder().maxResourceWaiters(1).build())) {
            var first =
                    engine.submit(
                            one(
                                    "holder",
                                    context -> {
                                        entered.countDown();
                                        release.await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var waiting = engine.submit(one("waiting", context -> effects.incrementAndGet()));
            eventually(() -> engine.resourceStatistics().waitingRuns() == 1);
            var overflow =
                    engine.submit(one("overflow", context -> effects.incrementAndGet())).await();
            assertEquals(MerakJobResult.Status.FAILED, overflow.status());
            assertInstanceOf(RejectedExecutionException.class, overflow.cause());
            assertEquals(1, engine.resourceStatistics().waitingRejections());
            assertEquals(0, effects.get());
            assertTrue(waiting.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, waiting.await().status());
            assertEquals(0, engine.resourceStatistics().waitingRuns());
            var timed =
                    engine.submit(
                            one("timeout", context -> effects.incrementAndGet())
                                    .withTimeout(Duration.ofMillis(500)));
            eventually(() -> engine.resourceStatistics().waitingRuns() == 1);
            assertEquals(MerakJobResult.Status.TIMED_OUT, timed.await().status());
            assertEquals(0, engine.resourceStatistics().waitingRuns());
            release.countDown();
            assertTrue(first.await().isSucceed());
            assertEquals(0, effects.get());
            assertTrue(
                    engine.runJob(one("reused", context -> effects.incrementAndGet())).isSucceed());
            assertReleased(engine);
        } finally {
            release.countDown();
        }
    }

    @Test
    void knownNodeLimitsRejectBeforeFactoriesAndTotalQuotaIsReleasedWithTheRun() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var factories = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () -> {
                                    factories.incrementAndGet();
                                    return context -> {};
                                })
                        .node(
                                "two",
                                List.of(),
                                () -> {
                                    factories.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration().toBuilder()
                                .maxNodesPerRun(1)
                                .maxAdmittedNodes(1)
                                .build())) {
            assertThrows(
                    RejectedExecutionException.class,
                    () -> engine.submit(MerakJob.of("too_large", graph)));
            assertEquals(0, factories.get());
            assertReleased(engine);
            var first =
                    engine.submit(
                            one(
                                    "holder",
                                    context -> {
                                        entered.countDown();
                                        release.await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var reusable = one("quota", context -> {});
            assertThrows(RejectedExecutionException.class, () -> engine.submit(reusable));
            assertEquals(2, engine.resourceStatistics().nodeAdmissionRejections());
            assertEquals(1, engine.resourceStatistics().admittedNodes());
            release.countDown();
            assertTrue(first.await().isSucceed());
            assertTrue(engine.runJob(reusable).isSucceed());
            assertReleased(engine);
        } finally {
            release.countDown();
        }
    }

    @Test
    void parentAndNodePermitsAreReusableImmediatelyAfterEachDeliveredResult() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(configuration().toBuilder().maxActiveJobs(1).build())) {
            for (int i = 0; i < 80; i++) {
                var result = engine.runJob(one("sequential", context -> {}));
                assertTrue(result.isSucceed());
                assertReleased(engine);
            }
            assertTrue(
                    engine.runJob(
                                    one(
                                            "failed",
                                            context -> {
                                                throw new AssertionError("failure");
                                            }))
                            .isFailed());
            assertReleased(engine);
            var invalid = engine.newJob();
            invalid.setJobName("invalid");
            assertTrue(engine.runJob(invalid).isFailed());
            assertReleased(engine);
        }
    }

    @Test
    void compiledGraphMustPassPerRunAndSharedAdmissionBeforeAnyStrategyTaskRuns() throws Exception {
        String scheduler = "resource_expansion_" + UUID.randomUUID();
        var scheduled = new AtomicInteger();
        var effects = new AtomicInteger();
        MerakEngine.registerDagScheduler(
                scheduler,
                new merak.core.dag.DAGScheduler() {
                    public void setDag(merak.core.dag.Dag dag) {}

                    public void optimize() {}

                    public void scheduler(
                            merak.core.job.JobInfo info, merak.core.job.JobParameter parameters) {
                        scheduled.incrementAndGet();
                        for (int i = 0; i < 4; i++) {
                            var node =
                                    merak.core.task.tasknode.SerialPipelineTaskNode.create(
                                            "expanded" + i);
                            node.setTaskNodeIndex(i + 100);
                            info.addTaskNode(node).get();
                        }
                    }
                });
        for (boolean perRun : List.of(true, false)) {
            var limits =
                    configuration().toBuilder()
                            .maxNodesPerRun(perRun ? 3 : 10)
                            .maxAdmittedNodes(perRun ? 10 : 4)
                            .build();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            try (var engine = MerakEngine.createAndStart(limits)) {
                var holder =
                        engine.submit(
                                one(
                                        "holder",
                                        context -> {
                                            entered.countDown();
                                            release.await();
                                        }));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var expanded =
                        MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 1);
                expanded.setDagSchedulerType(scheduler);
                var result = engine.runJob(expanded);
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertInstanceOf(RejectedExecutionException.class, result.cause());
                assertEquals(1, engine.resourceStatistics().nodeAdmissionRejections());
                assertEquals(1, engine.resourceStatistics().admittedNodes());
                assertEquals(1, engine.metrics().nodesStarted());
                release.countDown();
                assertTrue(holder.await().isSucceed());
                assertReleased(engine);
                assertTrue(
                        engine.runJob(one("next", context -> effects.incrementAndGet()))
                                .isSucceed());
                assertReleased(engine);
            } finally {
                release.countDown();
            }
        }
        assertEquals(2, scheduled.get());
        assertEquals(2, effects.get());
    }

    @Test
    void concurrentWideRunsShareTheGlobalCapAndReleaseAllPermits() throws Exception {
        var effects = new AtomicInteger();
        var violation = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration().toBuilder().maxMaterializedNodes(2).build())) {
            var handles = new java.util.ArrayList<JobHandle>();
            for (int run = 0; run < 8; run++) {
                var graph = ActorAgentGraph.builder();
                for (int i = 0; i < 40; i++)
                    graph.node(
                            "n" + i,
                            List.of(),
                            () ->
                                    context -> {
                                        if (engine.materializedNodeCount() > 2
                                                || engine.resourceStatistics().reservedNodeActors()
                                                        > 2) violation.incrementAndGet();
                                        effects.incrementAndGet();
                                    });
                handles.add(engine.submit(MerakJob.of("shared" + run, graph.build())));
            }
            for (var handle : handles) assertTrue(handle.await().isSucceed());
            assertEquals(320, effects.get());
            assertEquals(0, violation.get());
            assertReleased(engine);
            assertTrue(engine.resourceStatistics().materializationWaits() > 0);
        }
    }

    @Test
    void lateCompilationCannotReacquireNodesAfterCancellationAndCloseReclaimsWaiters()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        String parser = "resource_late_" + UUID.randomUUID();
        MerakEngine.registerDslParser(
                parser,
                dsl -> {
                    entered.countDown();
                    while (release.getCount() != 0) {
                        try {
                            release.await();
                        } catch (InterruptedException ignored) {
                        }
                    }
                    return dsl.getDag();
                });
        var engine = MerakEngine.createAndStart(configuration());
        try {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 1);
            job.setDslParserType(parser);
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(3, engine.resourceStatistics().admittedNodes());
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertReleased(engine);
            release.countDown();
            eventually(() -> engine.runningCompilationCount() == 0);
            assertReleased(engine);
            var holding = new CountDownLatch(1);
            var blocked = new CountDownLatch(1);
            var first =
                    engine.submit(
                            one(
                                    "holding",
                                    context -> {
                                        holding.countDown();
                                        blocked.await();
                                    }));
            assertTrue(holding.await(5, TimeUnit.SECONDS));
            var waiting =
                    engine.submit(one("waiting", context -> fail("cancelled waiter executed")));
            eventually(() -> engine.resourceStatistics().waitingRuns() == 1);
            engine.close();
            assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
            assertEquals(MerakJobResult.Status.CANCELLED, waiting.await().status());
            assertReleased(engine);
            assertTrue(engine.resourceStatistics().closed());
        } finally {
            release.countDown();
            engine.close();
        }
    }

    @Test
    void allResourceLimitsRequirePositiveValues() {
        for (var invalid :
                List.of(
                        configuration().toBuilder().maxNodesPerRun(0).build(),
                        configuration().toBuilder().maxAdmittedNodes(0).build(),
                        configuration().toBuilder().maxMaterializedNodes(0).build(),
                        configuration().toBuilder().maxResourceWaiters(0).build()))
            assertThrows(IllegalArgumentException.class, () -> MerakEngine.createAndStart(invalid));
    }
}
