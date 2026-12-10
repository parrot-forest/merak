package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class PreparedAsyncTaskTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .queueCapacity(32)
                .maxInFlightAsyncOperations(1)
                .asyncCategoryLimits(Map.of("model", 1))
                .build();
    }

    private static JobHandle submit(MerakEngine engine, Supplier<? extends Task> task) {
        return engine.submit(
                MerakJob.of(
                        "prepared",
                        ActorAgentGraph.builder().node("model", List.of(), task).build()));
    }

    @Test
    void oneLeaseSpansPreparationAndSdkAndWorkerIsFreeWhileEachStageWaits() throws Exception {
        var ready = new CompletableFuture<Values>();
        var sdk = new CompletableFuture<TaskOutcome>();
        var first = new AtomicReference<AsyncTaskContext>();
        var starts = new AtomicInteger();
        var posts = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            assertTrue(
                                                    Thread.currentThread()
                                                            .getName()
                                                            .startsWith(
                                                                    merak.RuntimeTestConfiguration
                                                                            .workerPrefix()));
                                            first.set(context);
                                            return ready;
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values data) {
                                            starts.incrementAndGet();
                                            assertTrue(
                                                    Thread.currentThread()
                                                            .getName()
                                                            .startsWith(
                                                                    merak.RuntimeTestConfiguration
                                                                            .workerPrefix()));
                                            assertEquals(
                                                    first.get().attemptIdentity(),
                                                    context.attemptIdentity());
                                            assertEquals(
                                                    "stable", data.require("key", String.class));
                                            assertTrue(context.output().get("key").isEmpty());
                                            assertThrows(
                                                    UnsupportedOperationException.class,
                                                    () ->
                                                            data.require("items", List.class)
                                                                    .add("changed"));
                                            return sdk;
                                        }

                                        @Override
                                        public void postExecute(MerakTaskContext context) {
                                            posts.incrementAndGet();
                                            assertEquals(
                                                    42,
                                                    context.result()
                                                            .require("answer", Integer.class));
                                        }
                                    });
            eventually(() -> first.get() != null);
            assertEquals(1, engine.asyncOperationStatistics().accepted());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(0, starts.get());
            var rejected =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            throw new AssertionError(
                                                    "Quota must be checked before preparation");
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            throw new AssertionError();
                                        }
                                    });
            assertInstanceOf(RejectedExecutionException.class, rejected.await().cause());
            var quick =
                    engine.submit(
                            MerakJob.of(
                                    "quick",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "quick",
                                                    List.of(),
                                                    () ->
                                                            context ->
                                                                    context.setResult("answer", 42))
                                            .build()));
            assertTrue(quick.await().isSucceed());
            ready.complete(
                    Values.copyOf(
                            Map.of(
                                    "key",
                                    "stable",
                                    "items",
                                    new ArrayList<>(List.of("original")))));
            eventually(() -> starts.get() == 1);
            assertEquals(1, engine.asyncOperationStatistics().accepted());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            sdk.complete(TaskOutcome.result(Values.of("answer", 42)));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(1, posts.get());
            assertEquals(1, handle.nodeSnapshots().get("model").attemptsStarted());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().completed());
        }
    }

    @Test
    void
            cancellationBeforeSdkReleasesQuotaWithoutWaitingForPreparationAndLatePreparationCannotInvoke()
                    throws Exception {
        var ready = new CompletableFuture<Values>();
        var first = new AtomicReference<AsyncTaskContext>();
        var sdkCalls = new AtomicInteger();
        var nextCalls = new AtomicInteger();
        var nextSdk = new CompletableFuture<TaskOutcome>();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            first.set(context);
                                            return ready;
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            sdkCalls.incrementAndGet();
                                            return CompletableFuture.completedStage(
                                                    TaskOutcome.empty());
                                        }
                                    });
            eventually(() -> first.get() != null);
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            eventually(() -> engine.asyncOperationStatistics().inFlight() == 0);
            var next =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            return CompletableFuture.completedStage(Values.empty());
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            nextCalls.incrementAndGet();
                                            return nextSdk;
                                        }
                                    });
            eventually(() -> nextCalls.get() == 1);
            ready.complete(Values.empty());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(0, sdkCalls.get());
            nextSdk.complete(TaskOutcome.empty());
            assertTrue(next.await().isSucceed());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(0, engine.asyncOperationStatistics().cancellationPending());
        }
    }

    @Test
    void preparationSnapshotsDataBeforeWaitingForWorkerContinuation() throws Exception {
        var ready = new CompletableFuture<Values>();
        var prepared = new AtomicBoolean();
        var occupied = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            prepared.set(true);
                                            return ready;
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values data) {
                                            assertEquals(
                                                    List.of("original"),
                                                    data.require("items", List.class));
                                            return CompletableFuture.completedStage(
                                                    TaskOutcome.empty());
                                        }
                                    });
            eventually(prepared::get);
            var blocker =
                    engine.submit(
                            MerakJob.of(
                                    "blocker",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "blocker",
                                                    List.of(),
                                                    () ->
                                                            context -> {
                                                                occupied.countDown();
                                                                try {
                                                                    assertTrue(
                                                                            release.await(
                                                                                    5,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                                                } catch (
                                                                        InterruptedException
                                                                                failure) {
                                                                    throw new AssertionError(
                                                                            failure);
                                                                }
                                                            })
                                            .build()));
            try {
                assertTrue(occupied.await(5, TimeUnit.SECONDS));
                var items = new ArrayList<>(List.of("original"));
                ready.complete(Values.of("items", items));
                items.add("changed");
            } finally {
                release.countDown();
            }
            assertTrue(blocker.await().isSucceed());
            assertTrue(handle.await().isSucceed());
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "exception",
                "uncertain",
                "cancelled",
                "nullStage",
                "nullValues",
                "object",
                "default",
                "bytes"
            })
    void failedOrInvalidPreparationNeverCallsSdkAndReleasesTheReservation(String kind)
            throws Exception {
        var calls = new AtomicInteger();
        var posts = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            return switch (kind) {
                                                case "exception" ->
                                                        CompletableFuture.failedStage(
                                                                new IllegalStateException(
                                                                        "prepare failed"));
                                                case "uncertain" ->
                                                        CompletableFuture.failedStage(
                                                                new UncertainAsyncOperationException(
                                                                        null));
                                                case "cancelled" ->
                                                        CompletableFuture.failedStage(
                                                                new CancellationException());
                                                case "nullStage" -> null;
                                                case "nullValues" ->
                                                        CompletableFuture.completedStage(null);
                                                case "object" ->
                                                        CompletableFuture.completedStage(
                                                                Values.of("object", new Object()));
                                                case "default" -> {
                                                    var values = new merak.core.base.ValueMap();
                                                    values.setObject("hidden");
                                                    yield CompletableFuture.completedStage(
                                                            Values.from(values));
                                                }
                                                case "bytes" ->
                                                        CompletableFuture.completedStage(
                                                                Values.of(
                                                                        "large",
                                                                        "x".repeat(65536)));
                                                default -> throw new AssertionError(kind);
                                            };
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedStage(
                                                    TaskOutcome.empty());
                                        }

                                        @Override
                                        public void postExecute(MerakTaskContext context) {
                                            posts.incrementAndGet();
                                        }
                                    });
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
            assertEquals(0, calls.get());
            assertEquals(1, posts.get());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(0, engine.asyncOperationStatistics().cancellationPending());
        }
    }

    @Test
    void cancellationAfterSdkStartsKeepsUnknownQuotaUntilAcknowledged() throws Exception {
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskContext>();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            return CompletableFuture.completedStage(Values.empty());
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            control.set(context);
                                            return sdk;
                                        }
                                    });
            eventually(() -> control.get() != null);
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            sdk.cancel(true);
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
            assertTrue(control.get().acknowledgeCancellation());
            assertFalse(control.get().acknowledgeCancellation());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }

    @Test
    void uncertainSdkStartKeepsQuotaWhereasPreparationDoesNotClaimAnyWorldEffect()
            throws Exception {
        var control = new AtomicReference<AsyncTaskContext>();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            return CompletableFuture.completedStage(Values.empty());
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            control.set(context);
                                            throw new UncertainAsyncOperationException(null);
                                        }
                                    });
            assertInstanceOf(UncertainAsyncOperationException.class, handle.await().cause());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            assertTrue(control.get().acknowledgeCancellation());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
        }
    }

    @Test
    void ownerStatePreparationIsConfirmedBeforeSdkOnTheSameWorkerAttempt() throws Exception {
        var calls = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle =
                    submit(
                            engine,
                            () ->
                                    new PreparedAsyncTask() {
                                        @Override
                                        public String operationCategory() {
                                            return "model";
                                        }

                                        @Override
                                        public CompletionStage<Values> prepareAsync(
                                                AsyncTaskContext context) {
                                            return context.state()
                                                    .compareAndSet(
                                                            "intent.v1",
                                                            0,
                                                            Values.of("key", "stable"))
                                                    .thenApply(saved -> saved.current().data());
                                        }

                                        @Override
                                        public CompletionStage<TaskOutcome> executePrepared(
                                                AsyncTaskContext context, Values values) {
                                            assertTrue(
                                                    Thread.currentThread()
                                                            .getName()
                                                            .startsWith(
                                                                    merak.RuntimeTestConfiguration
                                                                            .workerPrefix()));
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedStage(
                                                    TaskOutcome.result(Values.of("answer", 42)));
                                        }
                                    });
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(1, calls.get());
            assertEquals(
                    new TaskStateSnapshot(1, Values.of("key", "stable")),
                    handle.taskStateSnapshots().get("intent.v1"));
            assertEquals(1, engine.asyncOperationStatistics().accepted());
        }
    }

    @Test
    void readinessAndCancellationRaceNeverLosesContextOrStartsSdkTwice() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try (var engine = MerakEngine.createAndStart(config())) {
            for (int round = 0; round < 40; round++) {
                var ready = new CompletableFuture<Values>();
                var sdk = new CompletableFuture<TaskOutcome>();
                var prepared = new AtomicBoolean();
                var calls = new AtomicInteger();
                var start = new CountDownLatch(1);
                var handle =
                        submit(
                                engine,
                                () ->
                                        new PreparedAsyncTask() {
                                            @Override
                                            public String operationCategory() {
                                                return "model";
                                            }

                                            @Override
                                            public CompletionStage<Values> prepareAsync(
                                                    AsyncTaskContext context) {
                                                prepared.set(true);
                                                return ready;
                                            }

                                            @Override
                                            public CompletionStage<TaskOutcome> executePrepared(
                                                    AsyncTaskContext context, Values values) {
                                                assertNotNull(context);
                                                assertEquals(
                                                        handleId(values),
                                                        context.jobId().toString());
                                                calls.incrementAndGet();
                                                return sdk;
                                            }

                                            private String handleId(Values values) {
                                                return values.require("run", String.class);
                                            }
                                        });
                eventually(prepared::get);
                var completion =
                        racers.submit(
                                () -> {
                                    try {
                                        start.await();
                                        ready.complete(Values.of("run", handle.id().toString()));
                                    } catch (InterruptedException failure) {
                                        throw new AssertionError(failure);
                                    }
                                });
                var cancellation =
                        racers.submit(
                                () -> {
                                    try {
                                        start.await();
                                        handle.cancel();
                                    } catch (InterruptedException failure) {
                                        throw new AssertionError(failure);
                                    }
                                });
                start.countDown();
                completion.get();
                cancellation.get();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertTrue(calls.get() <= 1);
                sdk.complete(TaskOutcome.empty());
                eventually(
                        () ->
                                engine.asyncOperationStatistics().inFlight() == 0
                                        && engine.asyncStatistics().liveOperations() == 0);
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
