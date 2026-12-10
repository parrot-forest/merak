package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AttemptAdmissionTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @Test
    void cumulativeRunLimitRejectsBeforeTheNextFactoryAndRetainsPriorContributions()
            throws Exception {
        var calls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("one", 1);
                                        })
                        .node(
                                "two",
                                List.of("one"),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("two", 2);
                                        })
                        .node(
                                "three",
                                List.of("two"),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> fail("Must not execute");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().maxAttemptsPerRun(2).build())) {
            var handle = engine.submit(MerakJob.of("cumulative", graph));
            var result = handle.await();
            assertInstanceOf(RejectedExecutionException.class, result.cause());
            assertEquals(2, calls.get());
            assertEquals(1, result.result().get("one", Integer.class).get());
            assertEquals(2, result.result().get("two", Integer.class).get());
            assertEquals(0, handle.nodeSnapshots().get("three").attemptsStarted());
            assertEquals(NodeState.CANCELLED, handle.nodeSnapshots().get("three").state());
            assertEquals(2, handle.identitySnapshot().orElseThrow().acceptedCompletions());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
            assertEquals(0, engine.resourceStatistics().reservedNodeCells());
            assertEquals(1, engine.resourceStatistics().attemptAdmissionRejections());
        }
    }

    @Test
    void retryStormCannotExceedTheRunRecordLimitEvenWhenNodePolicyAllowsMoreAttempts()
            throws Exception {
        var calls = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("retry", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        context -> {
                                            calls.incrementAndGet();
                                            throw new RetryableTaskException("again");
                                        });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                1000,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ZERO,
                                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                policy,
                                registry.bind(descriptor.reference(), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().maxAttemptsPerRun(100).build())) {
            var handle = engine.submit(MerakJob.of("storm", graph));
            assertInstanceOf(RejectedExecutionException.class, handle.await().cause());
            assertEquals(100, calls.get());
            assertEquals(100, handle.nodeSnapshots().get("n").attemptsStarted());
            assertEquals(100, handle.identitySnapshot().orElseThrow().acceptedCompletions());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
            assertEquals(1, engine.resourceStatistics().attemptAdmissionRejections());
        }
    }

    @Test
    void activeRunsShareTheRecordLimitUntilOwnerStopsAndCapacityCanBeReused() throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var retained =
                ActorAgentGraph.builder()
                        .node("one", List.of(), () -> context -> {})
                        .node(
                                "waiting",
                                List.of("one"),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return stage;
                                                })
                        .build();
        var quick =
                ActorAgentGraph.builder()
                        .node(
                                "n",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxRetainedAttemptRecords(2)
                                .build())) {
            var a = engine.submit(MerakJob.of("retained", retained));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(2, engine.resourceStatistics().retainedAttemptRecords());
            var b = engine.submit(MerakJob.of("blocked", quick));
            assertInstanceOf(RejectedExecutionException.class, b.await().cause());
            assertEquals(0, calls.get());
            assertEquals(0, b.nodeSnapshots().get("n").attemptsStarted());
            assertEquals(2, engine.resourceStatistics().retainedAttemptRecords());
            stage.complete(TaskOutcome.empty());
            assertEquals(MerakJobResult.Status.SUCCEEDED, a.await().status());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
            assertEquals(
                    42,
                    engine.submit(MerakJob.of("reused", quick))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertEquals(1, calls.get());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
        }
    }

    @Test
    void cancellationAndCloseReleaseRecordsWithoutClaimingUnconfirmedExternalOperationsStopped()
            throws Exception {
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxRetainedAttemptRecords(1)
                                .build());
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        try {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "cancel",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            (AsyncTask)
                                                                    context -> {
                                                                        entered.countDown();
                                                                        return stage;
                                                                    })
                                            .build()));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertEquals(1, engine.resourceStatistics().retainedAttemptRecords());
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
            eventually(() -> engine.asyncStatistics().liveOperations() == 0);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            engine.close();
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
            assertEquals(1, engine.asyncOperationStatistics().abandoned());
            assertFalse(stage.isDone());
        } finally {
            engine.close();
        }
    }
}
