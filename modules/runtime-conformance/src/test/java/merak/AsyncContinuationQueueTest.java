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
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AsyncContinuationQueueTest {
    private static ThreadPoolExecutor pool(int capacity) {
        return new ThreadPoolExecutor(
                1,
                1,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(capacity),
                runnable -> {
                    var thread = new Thread(runnable, "continuation-host-worker");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static void eventually(java.util.function.BooleanSupplier predicate) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!predicate.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void occupy(ThreadPoolExecutor pool, CountDownLatch release) throws Exception {
        var entered = new CountDownLatch(1);
        pool.submit(
                () -> {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        assertTrue(entered.await(3, TimeUnit.SECONDS));
    }

    private static NodeExecutionPolicy queuePolicy(long millis, RetryPolicy retry) {
        return new NodeExecutionPolicy(Duration.ZERO, Duration.ofMillis(millis), retry, null);
    }

    private static void drained(MerakEngine engine) {
        eventually(
                () ->
                        engine.asyncStatistics().liveOperations() == 0
                                && engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0);
        assertEquals(0, engine.asyncStatistics().abandoned());
    }

    @Test
    void independentContinuationTimeoutCoversBothAdmissionPendingAndAcceptedWorkerQueues()
            throws Exception {
        for (boolean full : List.of(false, true)) {
            var pool = pool(1);
            var release = new CountDownLatch(1);
            var entered = new CountDownLatch(1);
            var posted = new CountDownLatch(1);
            var stage = new CompletableFuture<TaskOutcome>();
            var posts = new AtomicInteger();
            var definition =
                    ActorAgentGraph.builder()
                            .policyNode(
                                    "n",
                                    List.of(),
                                    queuePolicy(250, RetryPolicy.none()),
                                    () ->
                                            new AsyncTask() {
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    entered.countDown();
                                                    return stage;
                                                }

                                                public void postExecute(MerakTaskContext context) {
                                                    assertTrue(context.isCancelled());
                                                    assertEquals(
                                                            "continuation-host-worker",
                                                            Thread.currentThread().getName());
                                                    posts.incrementAndGet();
                                                    posted.countDown();
                                                }
                                            })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.platformBuilder()
                                    .workerThreads(1)
                                    .queueCapacity(1)
                                    .maxActiveJobs(4)
                                    .build()
                                    .toBuilder()
                                    .workerExecutor(pool)
                                    .build())) {
                try {
                    var handle =
                            engine.submit(
                                    MerakJob.of("continuation_queue_" + full, definition)
                                            .withTimeout(Duration.ZERO));
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    eventually(() -> engine.runningTaskCount() == 0);
                    assertThrows(
                            TimeoutException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(300, TimeUnit.MILLISECONDS));
                    occupy(pool, release);
                    if (full) pool.submit(() -> {});
                    stage.complete(TaskOutcome.result(Values.of("uncommitted", 999)));
                    eventually(() -> engine.asyncStatistics().queuedContinuations() == 1);
                    var result = handle.completion().toCompletableFuture().get(3, TimeUnit.SECONDS);
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    var timeout = assertInstanceOf(AttemptTimeoutException.class, result.cause());
                    assertEquals(AttemptTimeoutException.Phase.CONTINUATION_QUEUE, timeout.phase());
                    assertEquals(1, timeout.attempt().number());
                    assertEquals(NodeState.TIMED_OUT, handle.nodeSnapshots().get("n").state());
                    assertTrue(result.result().get("uncommitted").isEmpty());
                    assertEquals(0, posts.get());
                    assertEquals(1, engine.asyncStatistics().liveOperations());
                    if (!full) assertEquals(1, engine.queuedTaskCount());
                    release.countDown();
                    assertTrue(posted.await(3, TimeUnit.SECONDS));
                    drained(engine);
                    assertEquals(1, posts.get());
                    assertSame(result.cause(), handle.await().cause());
                } finally {
                    release.countDown();
                }
            } finally {
                release.countDown();
                pool.shutdownNow();
            }
        }
    }

    @Test
    void timelyStartIgnoresOldQueueTimersWhilePostRunsAndLaterAsyncTasksUseFreshQueueClocks()
            throws Exception {
        var pool = pool(4);
        var release = new CountDownLatch(1);
        var releasePost = new CountDownLatch(1);
        var first = new CompletableFuture<TaskOutcome>();
        var second = new CompletableFuture<TaskOutcome>();
        var firstEntered = new CountDownLatch(1);
        var postEntered = new CountDownLatch(1);
        var secondEntered = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                queuePolicy(300, RetryPolicy.none()),
                                () ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                firstEntered.countDown();
                                                return first;
                                            }

                                            public void postExecute(MerakTaskContext context)
                                                    throws Exception {
                                                postEntered.countDown();
                                                releasePost.await();
                                                posts.incrementAndGet();
                                            }
                                        },
                                () ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                assertEquals(
                                                        21,
                                                        context.result()
                                                                .require("first", Integer.class));
                                                secondEntered.countDown();
                                                return second;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .queueCapacity(4)
                                .maxActiveJobs(4)
                                .workerExecutor(pool)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("fresh_queue_clocks", graph)
                                        .withTimeout(Duration.ZERO));
                assertTrue(firstEntered.await(3, TimeUnit.SECONDS));
                eventually(() -> engine.runningTaskCount() == 0);
                occupy(pool, release);
                first.complete(TaskOutcome.result(Values.of("first", 21)));
                release.countDown();
                assertTrue(postEntered.await(3, TimeUnit.SECONDS));
                assertThrows(
                        TimeoutException.class,
                        () ->
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(400, TimeUnit.MILLISECONDS));
                releasePost.countDown();
                assertTrue(secondEntered.await(3, TimeUnit.SECONDS));
                second.complete(TaskOutcome.result(Values.of("answer", 42)));
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                assertEquals(2, posts.get());
                drained(engine);
            } finally {
                release.countDown();
                releasePost.countDown();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void continuationQueueFailureUsesQueueRetryClassificationAndDoesNotDropTheOldPost()
            throws Exception {
        var pool = pool(4);
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var first = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var posts = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("async", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                calls.incrementAndGet();
                                                if (context.attemptIdentity().number() == 1) {
                                                    entered.countDown();
                                                    return first;
                                                }
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.result(
                                                                Values.of("answer", 42)));
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ZERO,
                        Set.of(RetryPolicy.FailureKind.QUEUE_TIMEOUT));
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                queuePolicy(400, retry),
                                registry.bind(descriptor.reference(), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .queueCapacity(4)
                                .maxActiveJobs(4)
                                .workerExecutor(pool)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("retry_continuation_queue", graph)
                                        .withTimeout(Duration.ZERO));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                eventually(() -> engine.runningTaskCount() == 0);
                occupy(pool, release);
                first.complete(TaskOutcome.result(Values.of("answer", 999)));
                eventually(() -> handle.nodeSnapshots().get("n").attemptsStarted() == 2);
                assertEquals(1, calls.get());
                assertEquals(0, posts.get());
                release.countDown();
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                eventually(() -> posts.get() == 2);
                assertEquals(2, calls.get());
                drained(engine);
            } finally {
                release.countDown();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void cancellationWinsBeforeQueueDeadlineAndPendingCleanupStillRunsExactlyOnce()
            throws Exception {
        var pool = pool(1);
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var stage = new CompletableFuture<TaskOutcome>();
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                queuePolicy(500, RetryPolicy.none()),
                                () ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                entered.countDown();
                                                return stage;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.platformBuilder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(4)
                                .workerExecutor(pool)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("cancel_queued_continuation", graph)
                                        .withTimeout(Duration.ZERO));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                eventually(() -> engine.runningTaskCount() == 0);
                occupy(pool, release);
                stage.complete(TaskOutcome.result(Values.of("late", 99)));
                eventually(() -> engine.asyncStatistics().queuedContinuations() == 1);
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                release.countDown();
                eventually(() -> posts.get() == 1);
                drained(engine);
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertTrue(handle.await().result().get("late").isEmpty());
            } finally {
                release.countDown();
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
