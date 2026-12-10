package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class NodeStateIntegrationTest {
    private static ActorAgentGraph graph(Task middle) {
        return ActorAgentGraph.builder()
                .node("first", List.of(), () -> context -> context.setResult("partial", 1))
                .node("middle", List.of("first"), () -> middle)
                .node("last", List.of("middle"), () -> context -> context.setResult("final", 2))
                .build();
    }

    @Test
    void snapshotsExposeActualNodeStatesAndClosePreservesSuccessfulContributions()
            throws Exception {
        var entered = new CountDownLatch(1);
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build());
        try {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "states",
                                    graph(
                                            context -> {
                                                entered.countDown();
                                                new CountDownLatch(1).await();
                                            })));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (handle.nodeSnapshots().get("middle").state() != NodeState.RUNNING)
                            Thread.sleep(1);
                    });
            var before = handle.nodeSnapshots();
            assertEquals(List.of("first", "middle", "last"), List.copyOf(before.keySet()));
            assertEquals(NodeState.SUCCEEDED, before.get("first").state());
            assertEquals(NodeState.RUNNING, before.get("middle").state());
            assertEquals(NodeState.PENDING, before.get("last").state());
            assertTrue(before.get("last").latestAttempt().isEmpty());
            engine.close();
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            assertEquals(1, result.result().require("partial", Integer.class));
            assertFalse(result.result().asMap().containsKey("final"));
            var after = handle.nodeSnapshots();
            assertEquals(NodeState.SUCCEEDED, after.get("first").state());
            assertEquals(NodeState.CANCELLED, after.get("middle").state());
            assertEquals(NodeState.CANCELLED, after.get("last").state());
            assertEquals(
                    AttemptState.CANCELLED,
                    after.get("middle").latestAttempt().orElseThrow().state());
            assertEquals(NodeState.RUNNING, before.get("middle").state());
            assertEquals(
                    AttemptState.RUNNING,
                    before.get("middle").latestAttempt().orElseThrow().state());
            assertEquals(1, after.get("middle").attemptsStarted());
            assertEquals(0, after.get("last").attemptsStarted());
            assertEquals(handle.id(), after.get("middle").identity().runId());
            assertThrows(UnsupportedOperationException.class, () -> after.clear());
        } finally {
            engine.close();
        }
    }

    @Test
    void failureMarksItsNodeFailedAndCancelsUnstartedDependents() throws Exception {
        var failure = new IllegalStateException("middle failed");
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "failure",
                                    graph(
                                            context -> {
                                                throw failure;
                                            })));
            assertSame(failure, handle.await().cause());
            var states = handle.nodeSnapshots();
            assertEquals(NodeState.SUCCEEDED, states.get("first").state());
            assertEquals(NodeState.FAILED, states.get("middle").state());
            assertEquals(
                    AttemptState.FAILED,
                    states.get("middle").latestAttempt().orElseThrow().state());
            assertEquals(NodeState.CANCELLED, states.get("last").state());
            assertTrue(states.get("last").latestAttempt().isEmpty());
        }
    }

    @Test
    void timeoutMarksRunningAndPendingNodesWithoutErasingSuccess() throws Exception {
        var entered = new CountDownLatch(1);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                            "timeout",
                                            graph(
                                                    context -> {
                                                        entered.countDown();
                                                        new CountDownLatch(1).await();
                                                    }))
                                    .withTimeout(Duration.ofMillis(500)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(MerakJobResult.Status.TIMED_OUT, handle.await().status());
            var states = handle.nodeSnapshots();
            assertEquals(NodeState.SUCCEEDED, states.get("first").state());
            assertEquals(NodeState.TIMED_OUT, states.get("middle").state());
            assertEquals(NodeState.TIMED_OUT, states.get("last").state());
            assertEquals(
                    AttemptState.TIMED_OUT,
                    states.get("middle").latestAttempt().orElseThrow().state());
        }
    }

    @Test
    void failedCompilationHasNoMaterializedNodeStates() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var job = MerakJob.of("invalid", graph(context -> fail("No business execution")));
            job.setJobName(" ");
            var handle = engine.submit(job);
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
            assertTrue(handle.nodeSnapshots().isEmpty());
        }
    }

    @Test
    void queuedNodeIsDistinctFromRunningAndCancellationNeverCallsItsFactory() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var factories = new java.util.concurrent.atomic.AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var blocker =
                    engine.submit(
                            MerakJob.of(
                                    "block",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "block",
                                                    List.of(),
                                                    () ->
                                                            context -> {
                                                                entered.countDown();
                                                                release.await();
                                                            })
                                            .build()));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var queued =
                        engine.submit(
                                MerakJob.of(
                                        "queued",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "queued",
                                                        List.of(),
                                                        () -> {
                                                            factories.incrementAndGet();
                                                            return context -> {};
                                                        })
                                                .build()));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.queuedTaskCount() != 1) Thread.sleep(1);
                        });
                var state = queued.nodeSnapshots().get("queued");
                assertEquals(NodeState.QUEUED, state.state());
                assertEquals(AttemptState.QUEUED, state.latestAttempt().orElseThrow().state());
                queued.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, queued.await().status());
                assertEquals(NodeState.CANCELLED, queued.nodeSnapshots().get("queued").state());
                assertEquals(0, factories.get());
            } finally {
                release.countDown();
            }
            assertTrue(blocker.await().isSucceed());
        }
    }
}
