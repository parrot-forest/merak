package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AsyncOperationAdmissionTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static JobHandle submit(
            MerakEngine engine,
            String category,
            CompletableFuture<TaskOutcome> stage,
            AtomicReference<AsyncTaskContext> request,
            AtomicInteger starts,
            AtomicInteger posts) {
        return engine.submit(
                MerakJob.of(
                        "admission",
                        ActorAgentGraph.builder()
                                .node(
                                        "n",
                                        List.of(),
                                        () ->
                                                new AsyncTask() {
                                                    public String operationCategory() {
                                                        return category;
                                                    }

                                                    public CompletionStage<TaskOutcome>
                                                            executeAsync(AsyncTaskContext context) {
                                                        starts.incrementAndGet();
                                                        request.set(context);
                                                        return stage;
                                                    }

                                                    public void postExecute(
                                                            MerakTaskContext context) {
                                                        posts.incrementAndGet();
                                                    }
                                                })
                                .build()));
    }

    @Test
    void fullCategoryRejectsBeforeSdkStartWhileOtherCategoriesAndSyncWorkContinue()
            throws Exception {
        var starts = new AtomicInteger();
        var posts = new AtomicInteger();
        var first = new CompletableFuture<TaskOutcome>();
        var other = new CompletableFuture<TaskOutcome>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxInFlightAsyncOperations(2)
                                .asyncCategoryLimits(Map.of("http", 1))
                                .build())) {
            var a = submit(engine, "http", first, new AtomicReference<>(), starts, posts);
            eventually(() -> starts.get() == 1);
            var b =
                    submit(
                            engine,
                            "http",
                            new CompletableFuture<>(),
                            new AtomicReference<>(),
                            starts,
                            posts);
            assertInstanceOf(RejectedExecutionException.class, b.await().cause());
            assertEquals(1, starts.get());
            var c = submit(engine, "db", other, new AtomicReference<>(), starts, posts);
            eventually(() -> starts.get() == 2);
            var d =
                    submit(
                            engine,
                            "other",
                            new CompletableFuture<>(),
                            new AtomicReference<>(),
                            starts,
                            posts);
            assertInstanceOf(RejectedExecutionException.class, d.await().cause());
            assertEquals(2, starts.get());
            var quick =
                    engine.submit(
                            MerakJob.of(
                                    "quick",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            context ->
                                                                    context.setResult("answer", 42))
                                            .build()));
            assertEquals(42, quick.await().result().get("answer", Integer.class).get());
            first.complete(TaskOutcome.empty());
            other.complete(TaskOutcome.empty());
            assertEquals(MerakJobResult.Status.SUCCEEDED, a.await().status());
            assertEquals(MerakJobResult.Status.SUCCEEDED, c.await().status());
            eventually(() -> posts.get() == 4);
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(2, engine.asyncOperationStatistics().rejected());
        }
    }

    @Test
    void localCancellationAndFutureCancelRetainCapacityUntilExplicitRemoteAcknowledgement()
            throws Exception {
        var request = new AtomicReference<AsyncTaskContext>();
        var stage = new CompletableFuture<TaskOutcome>();
        var starts = new AtomicInteger();
        var posts = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            var handle = submit(engine, "http", stage, request, starts, posts);
            eventually(() -> request.get() != null);
            assertFalse(request.get().acknowledgeCancellation());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            eventually(() -> posts.get() == 1);
            assertTrue(stage.cancel(true));
            eventually(() -> engine.asyncStatistics().liveOperations() == 0);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            var rejected =
                    submit(
                            engine,
                            "http",
                            new CompletableFuture<>(),
                            new AtomicReference<>(),
                            starts,
                            posts);
            assertInstanceOf(RejectedExecutionException.class, rejected.await().cause());
            assertEquals(1, starts.get());
            assertTrue(request.get().acknowledgeCancellation());
            assertFalse(request.get().acknowledgeCancellation());
            var next =
                    submit(
                            engine,
                            "http",
                            CompletableFuture.completedFuture(
                                    TaskOutcome.result(Values.of("answer", 42))),
                            new AtomicReference<>(),
                            starts,
                            posts);
            assertEquals(42, next.await().result().get("answer", Integer.class).get());
            assertEquals(2, starts.get());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationAcknowledged());
        }
    }

    @Test
    void aLateNormalSdkCompletionReleasesItsOwnLeaseWithoutChangingCancelledResult()
            throws Exception {
        var stage = new CompletableFuture<TaskOutcome>();
        var request = new AtomicReference<AsyncTaskContext>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            var handle =
                    submit(
                            engine,
                            "http",
                            stage,
                            request,
                            new AtomicInteger(),
                            new AtomicInteger());
            eventually(() -> request.get() != null);
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            eventually(() -> engine.asyncStatistics().liveOperations() == 0);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            stage.complete(TaskOutcome.result(Values.of("late", 999)));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().completed());
            assertTrue(handle.await().result().get("late").isEmpty());
            assertFalse(request.get().acknowledgeCancellation());
        }
    }

    @Test
    void failedCallbackRegistrationDoesNotClaimTheExternalOperationStopped() throws Exception {
        var callback =
                new AtomicReference<
                        java.util.function.BiConsumer<? super TaskOutcome, ? super Throwable>>();
        var stage =
                new CompletableFuture<TaskOutcome>() {
                    @Override
                    public CompletableFuture<TaskOutcome> whenComplete(
                            java.util.function.BiConsumer<? super TaskOutcome, ? super Throwable>
                                    action) {
                        callback.set(action);
                        throw new IllegalStateException("SDK registration failed");
                    }
                };
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    submit(
                            engine,
                            "http",
                            stage,
                            new AtomicReference<>(),
                            new AtomicInteger(),
                            new AtomicInteger());
            assertEquals("SDK registration failed", handle.await().cause().getMessage());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            callback.get().accept(TaskOutcome.empty(), null);
            callback.get().accept(TaskOutcome.empty(), null);
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().completed());
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
        }
    }

    @Test
    void closeReportsUnconfirmedOperationsAsAbandonedRatherThanRemoteCompletion() throws Exception {
        var engine = MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build());
        var request = new AtomicReference<AsyncTaskContext>();
        var stage = new CompletableFuture<TaskOutcome>();
        try {
            var handle =
                    submit(
                            engine,
                            "http",
                            stage,
                            request,
                            new AtomicInteger(),
                            new AtomicInteger());
            eventually(() -> request.get() != null);
            engine.close();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            var snapshot = engine.asyncOperationStatistics();
            assertTrue(snapshot.closed());
            assertEquals(1, snapshot.abandoned());
            assertEquals(0, snapshot.completed());
            assertFalse(stage.isDone());
            stage.complete(TaskOutcome.empty());
            assertEquals(snapshot, engine.asyncOperationStatistics());
        } finally {
            engine.close();
        }
    }

    @Test
    void
            timeoutRetryCannotBypassTheOldUnconfirmedOperationAndOldAcknowledgementCannotReleaseANewOne()
                    throws Exception {
        var firstRequest = new AtomicReference<AsyncTaskContext>();
        var starts = new AtomicInteger();
        var posts = new AtomicInteger();
        var firstStage = new CompletableFuture<TaskOutcome>();
        var descriptor =
                new merak.graph.TaskDescriptor(
                        new merak.graph.TaskReference("bounded", "1"),
                        merak.graph.ConfigurationSchema.anyObject(),
                        merak.graph.TaskDescriptor.Effect.READ_ONLY,
                        merak.graph.TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new merak.graph.TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new AsyncTask() {
                                            public String operationCategory() {
                                                return "http";
                                            }

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                starts.incrementAndGet();
                                                firstRequest.set(context);
                                                return firstStage;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
        var policy =
                new merak.graph.NodeExecutionPolicy(
                        Duration.ofMillis(200),
                        Duration.ofSeconds(1),
                        new merak.graph.RetryPolicy(
                                3,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(5),
                                Set.of(merak.graph.RetryPolicy.FailureKind.TIMEOUT)),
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
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("retry", graph));
            assertInstanceOf(RejectedExecutionException.class, handle.await().cause());
            assertEquals(1, starts.get());
            assertEquals(2, handle.nodeSnapshots().get("n").attemptsStarted());
            eventually(() -> posts.get() == 2 && engine.asyncStatistics().liveOperations() == 0);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            assertTrue(firstRequest.get().acknowledgeCancellation());
            var nextStage = new CompletableFuture<TaskOutcome>();
            var nextRequest = new AtomicReference<AsyncTaskContext>();
            var next = submit(engine, "http", nextStage, nextRequest, starts, posts);
            eventually(() -> nextRequest.get() != null);
            assertFalse(firstRequest.get().acknowledgeCancellation());
            firstStage.complete(TaskOutcome.result(Values.of("old", 999)));
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            nextStage.complete(TaskOutcome.result(Values.of("answer", 42)));
            assertEquals(42, next.await().result().get("answer", Integer.class).get());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }

    @Test
    void cancellationActionMayAcknowledgeOnlyAfterTheSdkHasActuallyStopped() throws Exception {
        var request = new AtomicReference<AsyncTaskContext>();
        var stopped = new CountDownLatch(1);
        var confirmation = new CountDownLatch(1);
        var stage = new CompletableFuture<TaskOutcome>();
        var observed = new AtomicReference<Boolean>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "confirmed",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            (AsyncTask)
                                                                    context -> {
                                                                        context.onCancellation(
                                                                                () -> {
                                                                                    try {
                                                                                        assertTrue(
                                                                                                confirmation
                                                                                                        .await(
                                                                                                                3,
                                                                                                                TimeUnit
                                                                                                                        .SECONDS));
                                                                                        observed
                                                                                                .set(
                                                                                                        context
                                                                                                                .acknowledgeCancellation());
                                                                                    } catch (
                                                                                            InterruptedException
                                                                                                    failure) {
                                                                                        Thread
                                                                                                .currentThread()
                                                                                                .interrupt();
                                                                                    } finally {
                                                                                        stopped
                                                                                                .countDown();
                                                                                    }
                                                                                });
                                                                        request.set(context);
                                                                        return stage;
                                                                    })
                                            .build()));
            eventually(() -> request.get() != null);
            handle.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertFalse(stage.isDone());
            confirmation.countDown();
            assertTrue(stopped.await(3, TimeUnit.SECONDS));
            assertEquals(Boolean.TRUE, observed.get());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationAcknowledged());
        } finally {
            confirmation.countDown();
        }
    }

    @Test
    void sequentialAsyncTasksReuseOnlyCompletedCapacityAndUseTheirOwnCategories() throws Exception {
        var starts = new CopyOnWriteArrayList<String>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "n",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            public String operationCategory() {
                                                return "http";
                                            }

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                starts.add("http");
                                                return CompletableFuture.completedFuture(
                                                        new TaskOutcome(
                                                                Values.of("seed", 7),
                                                                Values.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty()));
                                            }
                                        },
                                () ->
                                        new AsyncTask() {
                                            public String operationCategory() {
                                                return "db";
                                            }

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                starts.add("db");
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.result(
                                                                Values.of(
                                                                        "answer",
                                                                        context.output()
                                                                                        .require(
                                                                                                "seed",
                                                                                                Integer
                                                                                                        .class)
                                                                                * 6)));
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxInFlightAsyncOperations(1)
                                .asyncCategoryLimits(Map.of("http", 1, "db", 1))
                                .build())) {
            assertEquals(
                    42,
                    engine.submit(MerakJob.of("sequence", graph))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertEquals(List.of("http", "db"), starts);
            assertEquals(2, engine.asyncOperationStatistics().completed());
            assertTrue(engine.asyncOperationStatistics().inFlightByCategory().isEmpty());
        }
    }

    @Test
    void malformedCategoryDoesNotStartSdkAndSynchronousStartFailuresReleaseReservations()
            throws Exception {
        for (boolean malformed : List.of(false, true)) {
            var calls = new AtomicInteger();
            var posts = new AtomicInteger();
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .maxInFlightAsyncOperations(1)
                                    .build())) {
                var handle =
                        engine.submit(
                                MerakJob.of(
                                        "start",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "n",
                                                        List.of(),
                                                        () ->
                                                                new AsyncTask() {
                                                                    public String
                                                                            operationCategory() {
                                                                        return malformed
                                                                                ? " "
                                                                                : "http";
                                                                    }

                                                                    public CompletionStage<
                                                                                    TaskOutcome>
                                                                            executeAsync(
                                                                                    AsyncTaskContext
                                                                                            context) {
                                                                        calls.incrementAndGet();
                                                                        throw new IllegalStateException(
                                                                                "start failed");
                                                                    }

                                                                    public void postExecute(
                                                                            MerakTaskContext
                                                                                    context) {
                                                                        posts.incrementAndGet();
                                                                    }
                                                                })
                                                .build()));
                assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
                assertEquals(malformed ? 0 : 1, calls.get());
                assertEquals(1, posts.get());
                assertEquals(0, engine.asyncOperationStatistics().inFlight());
                assertEquals(malformed ? 0 : 1, engine.asyncOperationStatistics().completed());
                assertEquals(
                        42,
                        submit(
                                        engine,
                                        "http",
                                        CompletableFuture.completedFuture(
                                                TaskOutcome.result(Values.of("answer", 42))),
                                        new AtomicReference<>(),
                                        calls,
                                        posts)
                                .await()
                                .result()
                                .get("answer", Integer.class)
                                .get());
            }
        }
    }

    @Test
    void repeatedLocalCancellationsCannotAccumulateUnlimitedExternalCallsAndEnginesAreIsolated()
            throws Exception {
        var configuration =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .maxInFlightAsyncOperations(3)
                        .build();
        var starts = new AtomicInteger();
        var stages = new java.util.ArrayList<CompletableFuture<TaskOutcome>>();
        try (var engine = MerakEngine.createAndStart(configuration);
                var independent = MerakEngine.createAndStart(configuration)) {
            for (int i = 0; i < 3; i++) {
                var request = new AtomicReference<AsyncTaskContext>();
                var stage = new CompletableFuture<TaskOutcome>();
                stages.add(stage);
                var handle = submit(engine, "http", stage, request, starts, new AtomicInteger());
                eventually(() -> request.get() != null);
                handle.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                eventually(() -> engine.asyncStatistics().liveOperations() == 0);
            }
            for (int i = 0; i < 8; i++)
                assertInstanceOf(
                        RejectedExecutionException.class,
                        submit(
                                        engine,
                                        "other",
                                        new CompletableFuture<>(),
                                        new AtomicReference<>(),
                                        starts,
                                        new AtomicInteger())
                                .await()
                                .cause());
            assertEquals(3, starts.get());
            assertEquals(3, engine.asyncOperationStatistics().inFlight());
            assertEquals(3, engine.asyncOperationStatistics().cancellationPending());
            assertEquals(
                    42,
                    submit(
                                    independent,
                                    "http",
                                    CompletableFuture.completedFuture(
                                            TaskOutcome.result(Values.of("answer", 42))),
                                    new AtomicReference<>(),
                                    new AtomicInteger(),
                                    new AtomicInteger())
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            stages.forEach(stage -> stage.complete(TaskOutcome.empty()));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }
}
