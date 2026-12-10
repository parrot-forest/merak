package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AsyncTaskIntegrationTest {
    @Test
    void blockingCompletionRegistrationKeepsTheWorkerWindowUntilRegistrationReturns()
            throws Exception {
        var registered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var source =
                new CompletableFuture<TaskOutcome>() {
                    @Override
                    public CompletableFuture<TaskOutcome> whenComplete(
                            java.util.function.BiConsumer<? super TaskOutcome, ? super Throwable>
                                    action) {
                        registered.countDown();
                        boolean interrupted = false;
                        for (; ; )
                            try {
                                release.await();
                                break;
                            } catch (InterruptedException signal) {
                                interrupted = true;
                            }
                        if (interrupted) Thread.currentThread().interrupt();
                        return super.whenComplete(action);
                    }
                };
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "first",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                return source;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        })
                        .node("second", List.of(), () -> context -> {})
                        .node("third", List.of(), () -> context -> {})
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("registration", graph));
                assertTrue(registered.await(3, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertEquals(
                        0,
                        handle.events().events().stream()
                                .filter(
                                        event ->
                                                event.kind() == RunEvent.Kind.NODE_STATE
                                                        && event.state().equals("ASYNC_WAIT"))
                                .count());
                assertEquals(0, handle.nodeSnapshots().get("second").attemptsStarted());
                assertEquals(0, handle.nodeSnapshots().get("third").attemptsStarted());
            } finally {
                release.countDown();
                source.complete(TaskOutcome.result(Values.empty()));
            }
            eventually(() -> posts.get() == 1);
            drained(engine);
        }
    }

    private static void eventually(BooleanSupplier predicate) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!predicate.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static ActorAgentGraph graph(java.util.function.Supplier<? extends Task> factory) {
        return ActorAgentGraph.builder().node("n", List.of(), factory).build();
    }

    private static TaskDescriptor pure() {
        return new TaskDescriptor(
                new TaskReference("async", "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static NodeExecutionPolicy retries(Duration timeout) {
        return new NodeExecutionPolicy(
                timeout,
                Duration.ofSeconds(1),
                new RetryPolicy(
                        3,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofSeconds(5),
                        Set.of(
                                RetryPolicy.FailureKind.TRANSIENT,
                                RetryPolicy.FailureKind.TIMEOUT,
                                RetryPolicy.FailureKind.FAILURE)),
                null);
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
    void mixedPipelineUsesFrozenAsyncInputsAndResumesPostAndTailOnTheWorker() throws Exception {
        var future = new CompletableFuture<TaskOutcome>();
        var request = new AtomicReference<AsyncTaskContext>();
        var trace = new CopyOnWriteArrayList<String>();
        var definition =
                ActorAgentGraph.builder()
                        .node(
                                "n",
                                List.of(),
                                () ->
                                        context -> {
                                            trace.add("sync");
                                            context.setOutput("seed", 7);
                                            context.setResult("base", 1);
                                        },
                                () ->
                                        new AsyncTask() {
                                            public boolean preExecute(MerakTaskContext context) {
                                                trace.add("pre");
                                                context.setOutput("pre", 2);
                                                return true;
                                            }

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                request.set(context);
                                                trace.add("start");
                                                assertTrue(
                                                        Thread.currentThread()
                                                                .getName()
                                                                .startsWith(
                                                                        merak
                                                                                .RuntimeTestConfiguration
                                                                                .workerPrefix()));
                                                assertEquals(
                                                        7,
                                                        context.output()
                                                                .require("seed", Integer.class));
                                                assertEquals(
                                                        2,
                                                        context.output()
                                                                .require("pre", Integer.class));
                                                return future;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                assertTrue(
                                                        Thread.currentThread()
                                                                .getName()
                                                                .startsWith(
                                                                        merak
                                                                                .RuntimeTestConfiguration
                                                                                .workerPrefix()));
                                                trace.add("post");
                                                assertEquals(
                                                        42,
                                                        context.result()
                                                                .require("answer", Integer.class));
                                                context.setResult("post", 3);
                                            }
                                        },
                                () ->
                                        context -> {
                                            trace.add("tail");
                                            assertEquals(
                                                    3,
                                                    context.result()
                                                            .require("post", Integer.class));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(8)
                                .build())) {
            var handle = engine.submit(MerakJob.of("mixed", definition));
            eventually(() -> request.get() != null);
            eventually(
                    () ->
                            handle.nodeSnapshots().get("n").state() == NodeState.ASYNC_WAIT
                                    && engine.runningTaskCount() == 0);
            assertEquals(List.of("sync", "pre", "start"), trace);
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> request.get().inputs().put("bad", Values.empty()));
            assertThrows(
                    java.util.NoSuchElementException.class, () -> request.get().input("missing"));
            var quick =
                    engine.submit(
                            MerakJob.of(
                                    "quick",
                                    graph(() -> context -> context.setResult("quick", 9))));
            assertEquals(9, quick.await().result().get("quick", Integer.class).get());
            future.complete(
                    new TaskOutcome(
                            Values.of("extra", 4),
                            Values.of("answer", 42),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, result.result().get("base", Integer.class).get());
            assertEquals(3, result.result().get("post", Integer.class).get());
            assertEquals(List.of("sync", "pre", "start", "post", "tail"), trace);
            assertTrue(request.get().result().get("answer").isEmpty());
            assertEquals(1, handle.nodeSnapshots().get("n").attemptsStarted());
            drained(engine);
        }
    }

    @Test
    void immediatelyCompletedAndDuplicateCallbackStagesRunPostExactlyOnce() throws Exception {
        for (boolean duplicate : List.of(false, true)) {
            var posts = new AtomicInteger();
            var stage =
                    duplicate
                            ? new CompletableFuture<TaskOutcome>() {
                                @Override
                                public CompletableFuture<TaskOutcome> whenComplete(
                                        java.util.function.BiConsumer<
                                                        ? super TaskOutcome, ? super Throwable>
                                                callback) {
                                    callback.accept(
                                            TaskOutcome.result(Values.of("answer", 42)), null);
                                    callback.accept(
                                            TaskOutcome.result(Values.of("answer", 999)), null);
                                    throw new IllegalArgumentException("late registration failure");
                                }
                            }
                            : CompletableFuture.completedFuture(
                                    TaskOutcome.result(Values.of("answer", 42)));
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(1)
                                    .queueCapacity(16)
                                    .maxActiveJobs(4)
                                    .build())) {
                var handle =
                        engine.submit(
                                MerakJob.of(
                                        "immediate",
                                        graph(
                                                () ->
                                                        new AsyncTask() {
                                                            public CompletionStage<TaskOutcome>
                                                                    executeAsync(
                                                                            AsyncTaskContext
                                                                                    context) {
                                                                return stage;
                                                            }

                                                            public void postExecute(
                                                                    MerakTaskContext context) {
                                                                posts.incrementAndGet();
                                                            }
                                                        })));
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                assertEquals(1, posts.get());
                drained(engine);
            }
        }
    }

    @Test
    void asyncFailureUnwrapsCompletionCauseAndSuppressesPostFailureWithoutLeakingValues()
            throws Exception {
        var failure = new IllegalArgumentException("body");
        var post = new IllegalStateException("post");
        var count = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    MerakJob.of(
                                            "failure",
                                            graph(
                                                    () ->
                                                            new AsyncTask() {
                                                                public boolean preExecute(
                                                                        MerakTaskContext context) {
                                                                    context.setResult("private", 1);
                                                                    return true;
                                                                }

                                                                public CompletionStage<TaskOutcome>
                                                                        executeAsync(
                                                                                AsyncTaskContext
                                                                                        context) {
                                                                    return CompletableFuture
                                                                            .failedFuture(
                                                                                    new CompletionException(
                                                                                            failure));
                                                                }

                                                                public void postExecute(
                                                                        MerakTaskContext context) {
                                                                    count.incrementAndGet();
                                                                    throw post;
                                                                }
                                                            })))
                            .await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertSame(failure, result.cause());
            assertArrayEquals(new Throwable[] {post}, failure.getSuppressed());
            assertTrue(result.result().get("private").isEmpty());
            assertEquals(1, count.get());
            drained(engine);
        }
    }

    @Test
    void preFalseSkipsAsyncStartAndPreFailureDoesNotCallPost() throws Exception {
        for (boolean fail : List.of(false, true)) {
            var starts = new AtomicInteger();
            var posts = new AtomicInteger();
            var failure = new IllegalArgumentException("pre");
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var result =
                        engine.submit(
                                        MerakJob.of(
                                                "pre",
                                                graph(
                                                        () ->
                                                                new AsyncTask() {
                                                                    public boolean preExecute(
                                                                            MerakTaskContext
                                                                                    context) {
                                                                        if (fail) throw failure;
                                                                        return false;
                                                                    }

                                                                    public CompletionStage<
                                                                                    TaskOutcome>
                                                                            executeAsync(
                                                                                    AsyncTaskContext
                                                                                            context) {
                                                                        starts.incrementAndGet();
                                                                        return CompletableFuture
                                                                                .completedFuture(
                                                                                        TaskOutcome
                                                                                                .empty());
                                                                    }

                                                                    public void postExecute(
                                                                            MerakTaskContext
                                                                                    context) {
                                                                        posts.incrementAndGet();
                                                                    }
                                                                })))
                                .await();
                assertEquals(
                        fail ? MerakJobResult.Status.FAILED : MerakJobResult.Status.SUCCEEDED,
                        result.status());
                if (fail) assertSame(failure, result.cause());
                assertEquals(0, starts.get());
                assertEquals(fail ? 0 : 1, posts.get());
                assertEquals(0, engine.asyncStatistics().accepted());
                drained(engine);
            }
        }
    }

    @Test
    void nullStageAndNullOutcomeArePermanentContractFailuresWithOnePost() throws Exception {
        for (boolean nullStage : List.of(false, true)) {
            var calls = new AtomicInteger();
            var posts = new AtomicInteger();
            var registry =
                    new TaskRegistry()
                            .registerVersion(
                                    pure(),
                                    config ->
                                            new AsyncTask() {
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    calls.incrementAndGet();
                                                    return nullStage
                                                            ? null
                                                            : CompletableFuture.completedFuture(
                                                                    null);
                                                }

                                                public void postExecute(MerakTaskContext context) {
                                                    posts.incrementAndGet();
                                                }
                                            });
            var graph =
                    ActorAgentGraph.builder()
                            .policyNode(
                                    "n",
                                    List.of(),
                                    retries(Duration.ZERO),
                                    registry.bind(pure().reference(), Values.empty()))
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var handle = engine.submit(MerakJob.of("null", graph));
                assertInstanceOf(NullPointerException.class, handle.await().cause());
                assertEquals(1, calls.get());
                assertEquals(1, posts.get());
                assertEquals(1, handle.nodeSnapshots().get("n").attemptsStarted());
                drained(engine);
            }
        }
    }

    @Test
    void synchronousAsyncStartOrCallbackRegistrationErrorsStillCallPost() throws Exception {
        for (boolean registration : List.of(false, true)) {
            var failure = new IllegalArgumentException("start_or_registration");
            var posts = new AtomicInteger();
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var result =
                        engine.submit(
                                        MerakJob.of(
                                                "start_failure",
                                                graph(
                                                        () ->
                                                                new AsyncTask() {
                                                                    public CompletionStage<
                                                                                    TaskOutcome>
                                                                            executeAsync(
                                                                                    AsyncTaskContext
                                                                                            context) {
                                                                        if (!registration)
                                                                            throw failure;
                                                                        return new CompletableFuture<>() {
                                                                            @Override
                                                                            public
                                                                            CompletableFuture<
                                                                                            TaskOutcome>
                                                                                    whenComplete(
                                                                                            java
                                                                                                                    .util
                                                                                                                    .function
                                                                                                                    .BiConsumer<
                                                                                                            ? super
                                                                                                                    TaskOutcome,
                                                                                                            ? super
                                                                                                                    Throwable>
                                                                                                    callback) {
                                                                                throw failure;
                                                                            }
                                                                        };
                                                                    }

                                                                    public void postExecute(
                                                                            MerakTaskContext
                                                                                    context) {
                                                                        posts.incrementAndGet();
                                                                    }
                                                                })))
                                .await();
                assertSame(failure, result.cause());
                assertEquals(1, posts.get());
                drained(engine);
            }
        }
    }

    @Test
    void cancellationRunsPostOnWorkerWithoutWaitingForAnUnfinishedStageAndIgnoresLateSuccess()
            throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var count = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "cancel_async",
                                    graph(
                                            () ->
                                                    new AsyncTask() {
                                                        public CompletionStage<TaskOutcome>
                                                                executeAsync(
                                                                        AsyncTaskContext context) {
                                                            context.onCancellation(
                                                                    cancelled::countDown);
                                                            entered.countDown();
                                                            return stage;
                                                        }

                                                        public void postExecute(
                                                                MerakTaskContext context) {
                                                            assertTrue(context.isCancelled());
                                                            assertTrue(
                                                                    Thread.currentThread()
                                                                            .getName()
                                                                            .startsWith(
                                                                                    merak
                                                                                            .RuntimeTestConfiguration
                                                                                            .workerPrefix()));
                                                            count.incrementAndGet();
                                                            posted.countDown();
                                                        }
                                                    })));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(posted.await(3, TimeUnit.SECONDS));
            assertTrue(cancelled.await(3, TimeUnit.SECONDS));
            assertFalse(stage.isDone());
            drained(engine);
            stage.complete(TaskOutcome.result(Values.of("late", 999)));
            assertEquals(1, count.get());
            assertTrue(handle.await().result().get("late").isEmpty());
        }
    }

    @Test
    void timeoutRetriesHaveIndependentStagesAndOldCompletionCannotCompleteTheNewAttempt()
            throws Exception {
        var old = new CompletableFuture<TaskOutcome>();
        var next = new CompletableFuture<TaskOutcome>();
        var second = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                if (context.attemptIdentity().number() == 1)
                                                    return old;
                                                second.countDown();
                                                return next;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
        var definition =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                retries(Duration.ofMillis(400)),
                                registry.bind(pure().reference(), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("retry_async", definition));
            assertTrue(second.await(4, TimeUnit.SECONDS));
            old.complete(TaskOutcome.result(Values.of("answer", 999)));
            assertFalse(handle.completion().toCompletableFuture().isDone());
            assertEquals(2, handle.nodeSnapshots().get("n").attemptsStarted());
            next.complete(TaskOutcome.result(Values.of("answer", 42)));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            eventually(() -> posts.get() == 2);
            drained(engine);
        }
    }

    @Test
    void wrappedAsyncTransientFailureRetriesThroughTheSameCoordinator() throws Exception {
        var count = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                return count.incrementAndGet() < 3
                                                        ? CompletableFuture.failedFuture(
                                                                new CompletionException(
                                                                        new RetryableTaskException(
                                                                                "retry")))
                                                        : CompletableFuture.completedFuture(
                                                                TaskOutcome.result(
                                                                        Values.of("answer", 42)));
                                            }
                                        });
        var definition =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                retries(Duration.ZERO),
                                registry.bind(pure().reference(), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("async_failure_retry", definition));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(3, handle.nodeSnapshots().get("n").attemptsStarted());
            drained(engine);
        }
    }

    @Test
    void manyUnfinishedStagesReleaseTheOnlyWorkerAndControlCancellationRemainsResponsive()
            throws Exception {
        var futures = new ArrayList<CompletableFuture<TaskOutcome>>();
        var handles = new ArrayList<JobHandle>();
        var entered = new CountDownLatch(24);
        var conf =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .queueCapacity(64)
                        .maxActiveJobs(32)
                        .maxMaterializedNodes(32)
                        .build();
        try (var engine = MerakEngine.createAndStart(conf)) {
            for (int i = 0; i < 24; i++) {
                var stage = new CompletableFuture<TaskOutcome>();
                futures.add(stage);
                handles.add(
                        engine.submit(
                                MerakJob.of(
                                        "many_" + i,
                                        graph(
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    entered.countDown();
                                                                    return stage;
                                                                }))));
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            eventually(
                    () ->
                            engine.asyncStatistics().waitingOperations() == 24
                                    && engine.runningTaskCount() == 0);
            assertTrue(handles.get(0).cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handles.get(0).await().status());
            for (int i = 1; i < futures.size(); i++)
                futures.get(i).complete(TaskOutcome.result(Values.of("n", i)));
            for (int i = 1; i < handles.size(); i++)
                assertEquals(i, handles.get(i).await().result().get("n", Integer.class).get());
            assertFalse(futures.get(0).isDone());
            drained(engine);
        }
    }

    @Test
    void saturatedBorrowedWorkerQueueDefersContinuationWithoutRunningPostOnTheCaller()
            throws Exception {
        var pool =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(1),
                        runnable -> new Thread(runnable, "host-worker"));
        var release = new CountDownLatch(1);
        var occupied = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var stage = new CompletableFuture<TaskOutcome>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(4)
                                .workerExecutor(pool)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "saturated_resume",
                                    graph(
                                            () ->
                                                    new AsyncTask() {
                                                        public CompletionStage<TaskOutcome>
                                                                executeAsync(
                                                                        AsyncTaskContext context) {
                                                            entered.countDown();
                                                            return stage;
                                                        }

                                                        public void postExecute(
                                                                MerakTaskContext context) {
                                                            assertEquals(
                                                                    "host-worker",
                                                                    Thread.currentThread()
                                                                            .getName());
                                                        }
                                                    })),
                            RunOptions.builder().executionProfile("platform").build());
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            eventually(() -> engine.runningTaskCount() == 0);
            pool.submit(
                    () -> {
                        occupied.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    });
            assertTrue(occupied.await(3, TimeUnit.SECONDS));
            pool.submit(() -> {});
            stage.complete(TaskOutcome.result(Values.of("answer", 42)));
            eventually(() -> engine.asyncStatistics().queuedContinuations() == 1);
            assertFalse(handle.completion().toCompletableFuture().isDone());
            release.countDown();
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            drained(engine);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void gracefulCloseDrainsAsyncPostsBeforeShuttingDownOwnedWorkers() throws Exception {
        var entered = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        var stage = new CompletableFuture<TaskOutcome>();
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build());
        try {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "close_async",
                                    graph(
                                            () ->
                                                    new AsyncTask() {
                                                        public CompletionStage<TaskOutcome>
                                                                executeAsync(
                                                                        AsyncTaskContext context) {
                                                            entered.countDown();
                                                            return stage;
                                                        }

                                                        public void postExecute(
                                                                MerakTaskContext context) {
                                                            assertTrue(context.isCancelled());
                                                            posted.countDown();
                                                        }
                                                    })));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            engine.close();
            assertEquals(0, posted.getCount());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertEquals(0, engine.asyncStatistics().liveOperations());
            assertEquals(0, engine.asyncStatistics().abandoned());
            assertFalse(stage.isDone());
        } finally {
            engine.close();
        }
    }

    @Test
    void pendingCancellationCleanupConsumesCapacityAndNewAsyncStartsAreRejectedBeforeExternalWork()
            throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var postEntered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var starts = new AtomicInteger();
        var rejectedPosts = new AtomicInteger();
        var conf =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(2)
                        .queueCapacity(16)
                        .maxActiveJobs(4)
                        .maxMaterializedNodes(1)
                        .build();
        try (var engine = MerakEngine.createAndStart(conf)) {
            try {
                var first =
                        engine.submit(
                                MerakJob.of(
                                        "pending_cleanup",
                                        graph(
                                                () ->
                                                        new AsyncTask() {
                                                            public CompletionStage<TaskOutcome>
                                                                    executeAsync(
                                                                            AsyncTaskContext
                                                                                    context) {
                                                                entered.countDown();
                                                                return stage;
                                                            }

                                                            public void postExecute(
                                                                    MerakTaskContext context)
                                                                    throws Exception {
                                                                postEntered.countDown();
                                                                release.await();
                                                            }
                                                        })));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                first.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
                assertTrue(postEntered.await(3, TimeUnit.SECONDS));
                assertEquals(1, engine.asyncStatistics().liveOperations());
                var second =
                        engine.submit(
                                MerakJob.of(
                                        "capacity_rejection",
                                        graph(
                                                () ->
                                                        new AsyncTask() {
                                                            public CompletionStage<TaskOutcome>
                                                                    executeAsync(
                                                                            AsyncTaskContext
                                                                                    context) {
                                                                starts.incrementAndGet();
                                                                return CompletableFuture
                                                                        .completedFuture(
                                                                                TaskOutcome
                                                                                        .empty());
                                                            }

                                                            public void postExecute(
                                                                    MerakTaskContext context) {
                                                                rejectedPosts.incrementAndGet();
                                                            }
                                                        })));
                assertInstanceOf(RejectedExecutionException.class, second.await().cause());
                assertEquals(0, starts.get());
                assertEquals(1, rejectedPosts.get());
                assertEquals(1, engine.asyncStatistics().rejected());
                assertEquals(1, engine.asyncStatistics().capacity());
            } finally {
                release.countDown();
            }
            drained(engine);
        }
    }

    @Test
    void blockedPostMakesCloseFailExplicitlyWithinItsBudgetAndDoesNotCallPostTwice()
            throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build()
                                .toBuilder()
                                .closeTimeoutMillis(300)
                                .build());
        try {
            engine.submit(
                    MerakJob.of(
                            "blocked_cleanup",
                            graph(
                                    () ->
                                            new AsyncTask() {
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    entered.countDown();
                                                    return stage;
                                                }

                                                public void postExecute(MerakTaskContext context)
                                                        throws Exception {
                                                    posts.incrementAndGet();
                                                    release.await();
                                                }
                                            })));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(2),
                    () -> assertThrows(IllegalStateException.class, engine::close));
            assertTrue(engine.isClosed());
            assertEquals(1, posts.get());
            assertEquals(1, engine.asyncStatistics().abandoned());
            release.countDown();
            eventually(() -> engine.runningTaskCount() == 0);
            assertEquals(0, engine.asyncStatistics().liveOperations());
        } finally {
            release.countDown();
            engine.close();
        }
    }
}
