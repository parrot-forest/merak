package merak;

import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.NodeState;
import merak.api.AsyncTask;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.NodeExecutionPolicy;
import merak.graph.RetryPolicy;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class InitialDispatchBackpressureTest {
    @ParameterizedTest
    @ValueSource(strings = {"complete", "cancel", "expire"})
    void initialDispatchWaitsForWorkerCapacityWithoutClaimingAnAttempt(String ending)
            throws Exception {
        initialDispatchWaitsForCapacity(ending, false);
    }

    @Test
    void completedContinuationBeforeRejectionReturnsStillDefersInitialDispatch() throws Exception {
        initialDispatchWaitsForCapacity("complete", true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completedWorkerCanHandOffToTheNextNodeWhileAnotherJobIsQueued(boolean delayEnqueue)
            throws Exception {
        var submissions = new AtomicInteger();
        var registering = new CountDownLatch(1);
        var completing = new CountDownLatch(1);
        var enqueued = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var dequeue = new CountDownLatch(1);
        var rejected = new CountDownLatch(2);
        var calls = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1)) {
                    @Override
                    protected void afterExecute(Runnable task, Throwable failure) {
                        completing.countDown();
                        try {
                            dequeue.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }

                    @Override
                    public void execute(Runnable task) {
                        int index = submissions.incrementAndGet();
                        try {
                            if (index == 2) {
                                registering.countDown();
                                if (delayEnqueue) assertTrue(completing.await(3, TimeUnit.SECONDS));
                            } else if (index > 2) {
                                assertTrue(enqueued.await(3, TimeUnit.SECONDS));
                            }
                            super.execute(task);
                            if (index == 2) enqueued.countDown();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        } catch (RejectedExecutionException full) {
                            rejected.countDown();
                            throw full;
                        }
                    }
                };
        try (var engine =
                        MerakEngine.createAndStart(
                                RuntimeTestConfiguration.platformBuilder()
                                        .workerThreads(1)
                                        .queueCapacity(1)
                                        .maxActiveJobs(4)
                                        .workerExecutor(workers)
                                        .build());
                AutoCloseable unblock = dequeue::countDown) {
            var graph =
                    ActorAgentGraph.builder()
                            .node("first", List.of(), () -> ctx -> {
                                entered.countDown();
                                finish.await();
                            })
                            .node("second", List.of(), () -> ctx -> calls.incrementAndGet())
                            .build();
            var wide = engine.submit(MerakJob.of("wide", graph));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var small = engine.submit(MerakJob.of("small", ActorAgentGraph.builder()
                    .node("only", List.of(), () -> ctx -> assertEquals(0, calls.get())).build()));
            assertTrue(registering.await(3, TimeUnit.SECONDS));
            if (!delayEnqueue) assertTrue(enqueued.await(3, TimeUnit.SECONDS));
            assertEquals(1, engine.queuedTaskCount());
            assertEquals(delayEnqueue ? 0 : 1, workers.getQueue().size());
            finish.countDown();
            assertTrue(rejected.await(3, TimeUnit.SECONDS), () -> wide.nodeSnapshots().toString());
            assertEquals(NodeState.QUEUED, wide.nodeSnapshots().get("second").state());
            dequeue.countDown();
            assertTrue(small.await().isSucceed());
            assertTrue(wide.await().isSucceed());
            assertEquals(1, calls.get());
            assertEquals(1, wide.nodeSnapshots().get("second").attemptsStarted());
        } finally {
            finish.countDown();
            dequeue.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private void initialDispatchWaitsForCapacity(String ending, boolean drainBeforeRejection)
            throws Exception {
        var rejected = new CountDownLatch(1);
        var continuationDrained = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var occupied = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(1),
                        action -> new Thread(action, "borrowed-capacity-worker")) {
                    @Override
                    public void execute(Runnable action) {
                        try {
                            super.execute(action);
                        } catch (RejectedExecutionException full) {
                            if (drainBeforeRejection) {
                                release.countDown();
                                try {
                                    assertTrue(continuationDrained.await(3, TimeUnit.SECONDS));
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(interrupted);
                                }
                            }
                            rejected.countDown();
                            throw full;
                        }
                    }
                };
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        ending.equals("expire") ? Duration.ofMillis(150) : Duration.ofSeconds(5),
                        RetryPolicy.none(),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "task",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            assertEquals(
                                                    "borrowed-capacity-worker",
                                                    Thread.currentThread().getName());
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.platformBuilder()
                                        .workerThreads(1)
                                        .queueCapacity(1)
                                        .workerExecutor(workers)
                                        .build());
                AutoCloseable unblock = release::countDown) {
            var entered = new CountDownLatch(1);
            var stage = new CompletableFuture<TaskOutcome>();
            var asynchronous =
                    engine.submit(
                            MerakJob.of(
                                            "queued-continuation",
                                            ActorAgentGraph.builder()
                                                    .node(
                                                            "async",
                                                            List.of(),
                                                            () ->
                                                                    (AsyncTask)
                                                                            context -> {
                                                                                entered.countDown();
                                                                                return stage;
                                                                            })
                                                    .build())
                                    .withTimeout(Duration.ofSeconds(8)));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(3),
                    () -> {
                        while (engine.asyncStatistics().waitingOperations() != 1
                                || engine.runningTaskCount() != 0) {
                            Thread.sleep(1);
                        }
                    });
            workers.execute(
                    () -> {
                        occupied.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    });
            assertTrue(occupied.await(2, TimeUnit.SECONDS));
            stage.complete(TaskOutcome.result(Values.of("ready", true)));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(3),
                    () -> {
                        while (engine.queuedTaskCount() != 1) {
                            Thread.sleep(1);
                        }
                    });
            asynchronous
                    .completion()
                    .whenComplete((result, failure) -> continuationDrained.countDown());
            var handle =
                    engine.submit(
                            MerakJob.of("backpressure", graph).withTimeout(Duration.ofSeconds(5)));
            assertTrue(rejected.await(2, TimeUnit.SECONDS));
            if (!drainBeforeRejection) {
                assertEquals(0, calls.get());
                assertEquals(NodeState.QUEUED, handle.nodeSnapshots().get("task").state());
            }
            if (ending.equals("cancel")) {
                handle.cancel();
            } else if (ending.equals("complete")) {
                if (!drainBeforeRejection) {
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                }
                release.countDown();
            }
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (ending.equals("complete")) {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(1, calls.get());
                assertEquals(1, handle.nodeSnapshots().get("task").attemptsStarted());
            } else {
                assertFalse(result.isSucceed());
                if (ending.equals("cancel")) {
                    assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                }
                release.countDown();
                assertEquals(0, calls.get());
            }
            release.countDown();
            assertTrue(
                    asynchronous
                            .completion()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .isSucceed());
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
