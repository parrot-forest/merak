package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class MetricsIntegrationTest {
    private static MerakJob job(merak.api.Task task) {
        return MerakJob.of(
                "metrics", ActorAgentGraph.builder().node("node", List.of(), () -> task).build());
    }

    @Test
    void actualRunsRecordTerminalCountsAndPhaseTimesWithImmutableInstanceSnapshots()
            throws Exception {
        try (var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(1)
                                        .queueCapacity(8)
                                        .maxActiveJobs(4)
                                        .build());
                var independent =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(1)
                                        .queueCapacity(8)
                                        .maxActiveJobs(4)
                                        .build())) {
            var before = engine.metrics();
            assertTrue(engine.submit(job(ctx -> {})).await().isSucceed());
            assertEquals(
                    MerakJobResult.Status.FAILED,
                    engine.submit(
                                    job(
                                            ctx -> {
                                                throw new IllegalStateException("failure");
                                            }))
                            .await()
                            .status());
            assertEquals(
                    MerakJobResult.Status.TIMED_OUT,
                    engine.submit(
                                    job(ctx -> new CountDownLatch(1).await())
                                            .withTimeout(Duration.ofMillis(100)))
                            .await()
                            .status());
            var entered = new CountDownLatch(1);
            var cancelled =
                    engine.submit(
                            job(
                                    ctx -> {
                                        entered.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            cancelled.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, cancelled.await().status());
            var invalid = job(ctx -> fail("Invalid executor must fail before user code"));
            invalid.setJobName(" ");
            assertEquals(MerakJobResult.Status.FAILED, engine.submit(invalid).await().status());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.metrics().nodesFailed() != 3) Thread.sleep(2);
                    });
            var snapshot = engine.metrics();
            assertEquals(5, snapshot.submissions());
            assertEquals(1, snapshot.compileFailures());
            assertEquals(0, snapshot.rejected());
            assertEquals(1, snapshot.terminalCounts().get(MerakJobResult.Status.SUCCEEDED));
            assertEquals(2, snapshot.terminalCounts().get(MerakJobResult.Status.FAILED));
            assertEquals(1, snapshot.terminalCounts().get(MerakJobResult.Status.TIMED_OUT));
            assertEquals(1, snapshot.terminalCounts().get(MerakJobResult.Status.CANCELLED));
            assertEquals(4, snapshot.nodesStarted());
            assertTrue(snapshot.compileNanos() > 0);
            assertTrue(snapshot.queueNanos() > 0);
            assertTrue(snapshot.executionNanos() > 0);
            assertEquals(0, before.submissions());
            assertEquals(0, independent.metrics().submissions());
            assertThrows(
                    UnsupportedOperationException.class, () -> snapshot.terminalCounts().clear());
        }
    }

    @Test
    void callbackFailureIsCountedAndDoesNotChangeSuccessfulRunData() throws Exception {
        var failureObserved = new CountDownLatch(1);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(4)
                                .build())) {
            engine.submit(
                    job(ctx -> ctx.setResult("n", 1)),
                    RunOptions.builder()
                            .observer(
                                    new RunObserver() {
                                        @Override
                                        public void onCompletion(
                                                MerakJobResult result, Throwable failure) {
                                            assertTrue(result.isSucceed());
                                            assertEquals(
                                                    1, result.result().require("n", Integer.class));
                                            throw new IllegalStateException(
                                                    "private callback error");
                                        }

                                        @Override
                                        public void onFailure(Throwable failure) {
                                            failureObserved.countDown();
                                        }
                                    })
                            .build());
            assertTrue(failureObserved.await(5, TimeUnit.SECONDS));
            assertEquals(1, engine.metrics().callbackFailures());
            assertEquals(1, engine.metrics().terminalCounts().get(MerakJobResult.Status.SUCCEEDED));
        }
    }

    @Test
    void invalidOutputSnapshotFailsPromptlyRatherThanBeingLostInsideTheWorkerFuture()
            throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(4)
                                .build())) {
            var handle =
                    engine.submit(
                            job(ctx -> ctx.setOutputObject("invalid", null))
                                    .withTimeout(Duration.ofSeconds(5)));
            var result = handle.completion().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertInstanceOf(NullPointerException.class, result.cause());
            assertEquals(1, engine.metrics().nodesFailed());
            assertTrue(result.outputs().isEmpty());
        }
    }

    @Test
    void publicRetryBranchAndEventWaitExposeFixedCountersWithoutRunOrPayloadLabels()
            throws Exception {
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("route", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            if (calls.incrementAndGet() == 1)
                                                throw new RetryableTaskException("retry");
                                            context.selectBranches(Set.of("left"));
                                        });
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofSeconds(10),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "route",
                                List.of(),
                                NodeBindings.none(),
                                new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null),
                                new NodeControls(
                                        Map.of("left", "left", "right", "right"),
                                        JoinPolicy.ALL_SUCCESS,
                                        Set.of()),
                                registry.bind(new TaskReference("route", "1"), Values.empty()))
                        .node(
                                "left",
                                List.of("route"),
                                () ->
                                        context -> {
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(10),
                                                            1024));
                                        })
                        .node(
                                "right",
                                List.of("route"),
                                () -> {
                                    throw new AssertionError("Skipped factory ran");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var before = engine.metrics();
            var handle = engine.submit(MerakJob.of("private-run", graph));
            var wait =
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(5),
                            () -> {
                                while (true) {
                                    var found =
                                            handle.waitSnapshots().values().stream().findFirst();
                                    if (found.isPresent()) return found.get();
                                    Thread.sleep(1);
                                }
                            });
            var snapshot = engine.metrics();
            assertEquals(1, snapshot.control().retries());
            assertEquals(1, snapshot.control().skippedNodes());
            assertEquals(1, snapshot.control().waits().get(NodeState.WAITING_EVENT));
            assertEquals(1, engine.resourceStatistics().activeEventWaits());
            assertFalse(snapshot.toString().contains(handle.id().toString()));
            assertFalse(snapshot.toString().contains("private-run"));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(wait.event(java.util.UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .status());
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(0, engine.resourceStatistics().activeEventWaits());
            assertEquals(0, before.control().retries());
            assertEquals(0, engine.metrics().storage().accepted());
        }
    }

    @Test
    void asynchronousAndChildWaitTransitionsHaveCountersWhileLiveGaugesReturnToZero()
            throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var child =
                ActorAgentGraph.builder()
                        .node("async", List.of(), () -> (AsyncTask) context -> pending)
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty())))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("waits", graph));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.metrics().control().waits().get(NodeState.ASYNC_WAIT) != 1)
                            Thread.sleep(1);
                    });
            assertEquals(1, engine.metrics().control().waits().get(NodeState.CHILD_WAIT));
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            pending.complete(TaskOutcome.result(Values.of("answer", 42)));
            assertTrue(handle.await().isSucceed());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.asyncOperationStatistics().inFlight() != 0
                                || engine.asyncStatistics().liveOperations() != 0) Thread.sleep(1);
                    });
            assertEquals(0, engine.resourceStatistics().admittedNodes());
            assertEquals(0, engine.resourceStatistics().reservedNodeCells());
        } finally {
            pending.complete(TaskOutcome.empty());
        }
    }
}
