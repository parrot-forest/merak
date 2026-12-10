package merak;

import merak.api.*;
import merak.api.MerakTaskContext;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
class AsyncRaceMatrixTest {
    enum Entry {
        API,
        STRATEGY
    }

    private static final java.util.Set<String> TERMINAL =
            java.util.Set.of("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT");

    private static final class RepeatedStage extends CompletableFuture<TaskOutcome> {
        final AtomicReference<BiConsumer<? super TaskOutcome, ? super Throwable>> callback =
                new AtomicReference<>();
        final CountDownLatch registered = new CountDownLatch(1);

        @Override
        public CompletableFuture<TaskOutcome> whenComplete(
                BiConsumer<? super TaskOutcome, ? super Throwable> action) {
            callback.set(action);
            registered.countDown();
            return this;
        }

        void respond(int marker) {
            callback.get()
                    .accept(
                            new TaskOutcome(
                                    Values.of("raw", 21),
                                    Values.of("marker", marker),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty()),
                            null);
            callback.get().accept(TaskOutcome.result(Values.of("marker", -999)), null);
            callback.get().accept(null, new IllegalStateException("duplicate failure"));
        }
    }

    private static final class Probe {
        final int marker;
        final CompletionStage<TaskOutcome> stage;
        final AtomicInteger posts = new AtomicInteger(),
                cancels = new AtomicInteger(),
                calls = new AtomicInteger();
        final AtomicReference<AsyncTaskContext> request = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(1);

        Probe(int marker, CompletionStage<TaskOutcome> stage) {
            this.marker = marker;
            this.stage = stage;
        }

        CompletionStage<TaskOutcome> invoke(AsyncTaskContext context) {
            assertEquals(21, context.boundInputs().require("value", Integer.class));
            assertEquals(2, context.parameters().require("factor", Integer.class));
            assertEquals(1, context.inheritedResult().require("root", Integer.class));
            assertEquals(marker, context.output().require("pre", Integer.class));
            assertTrue(
                    Thread.currentThread()
                            .getName()
                            .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
            calls.incrementAndGet();
            request.set(context);
            context.onCancellation(cancels::incrementAndGet);
            entered.countDown();
            return stage;
        }

        Task task(Entry entry) {
            if (entry == Entry.API)
                return new AsyncTask() {
                    public String operationCategory() {
                        return "matrix";
                    }

                    public boolean preExecute(MerakTaskContext context) {
                        context.setOutput("pre", marker);
                        return true;
                    }

                    public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                        return invoke(context);
                    }

                    public void postExecute(MerakTaskContext context) {
                        posts.incrementAndGet();
                    }
                };
            return new AsyncStrategyTask() {
                public String operationCategory() {
                    return "matrix";
                }

                public boolean preExecute(MerakTaskContext context) {
                    context.setOutputInteger("pre", marker);
                    return true;
                }

                public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                    return invoke(context);
                }

                public void postExecute(MerakTaskContext context) {
                    posts.incrementAndGet();
                }
            };
        }

        MerakJob job(Entry entry) {
            var binding =
                    NodeBindings.builder()
                            .input(
                                    "value",
                                    ValueBinding.required(ValueReference.output("root", "seed")))
                            .build();
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "root",
                                    List.of(),
                                    () ->
                                            context -> {
                                                context.setOutput("seed", 21);
                                                context.setResult("root", 1);
                                            })
                            .boundNode("read", List.of(), binding, () -> task(entry))
                            .node(
                                    "tail",
                                    List.of("read"),
                                    () ->
                                            context ->
                                                    context.setResult(
                                                            "answer",
                                                            context.input("read")
                                                                            .require(
                                                                                    "raw",
                                                                                    Integer.class)
                                                                    * context.parameters()
                                                                            .require(
                                                                                    "factor",
                                                                                    Integer.class)))
                            .build();
            return new MerakJob(
                    "race_" + marker, graph, Values.of("factor", 2), Duration.ofSeconds(10));
        }
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0
                                && engine.asyncStatistics().liveOperations() == 0
                                && engine.cancellationStatistics().liveRegistrations() == 0
                                && engine.cancellationStatistics().runningActions() == 0
                                && engine.cancellationStatistics().queuedActions() == 0);
        var resources = engine.resourceStatistics();
        assertEquals(0, engine.activeJobCount());
        assertEquals(0, resources.admittedNodes());
        assertEquals(0, resources.retainedAttemptRecords());
        assertEquals(0, resources.reservedRunCells());
        assertEquals(0, resources.reservedNodeCells());
        assertEquals(0, resources.waitingRuns());
        assertEquals(0, engine.materializedNodeCount());
        assertEquals(0, engine.asyncStatistics().abandoned());
    }

    private static void race(ExecutorService racers, List<Runnable> actions) throws Exception {
        var gate = new CountDownLatch(1);
        var futures = new ArrayList<Future<?>>();
        for (var action : actions)
            futures.add(
                    racers.submit(
                            () -> {
                                try {
                                    gate.await();
                                    action.run();
                                } catch (InterruptedException failure) {
                                    throw new AssertionError(failure);
                                }
                            }));
        gate.countDown();
        for (var future : futures) future.get(5, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void cancellationAndRepeatedCompletionRaceKeepsOneTerminalAndReleasesEveryRegistration(
            Entry entry) throws Exception {
        var racers = Executors.newFixedThreadPool(4);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(64)
                                .maxActiveJobs(16)
                                .maxInFlightAsyncOperations(6)
                                .asyncCategoryLimits(Map.of("matrix", 6))
                                .build())) {
            for (int batch = 0; batch < 12; batch++) {
                var probes = new ArrayList<Probe>();
                var handles = new ArrayList<JobHandle>();
                var actions = new ArrayList<Runnable>();
                for (int i = 0; i < 6; i++) {
                    var stage = new RepeatedStage();
                    var probe = new Probe(batch * 6 + i, stage);
                    probes.add(probe);
                    handles.add(engine.submit(probe.job(entry)));
                }
                for (var probe : probes)
                    assertTrue(((RepeatedStage) probe.stage).registered.await(3, TimeUnit.SECONDS));
                for (int i = 0; i < handles.size(); i++) {
                    var handle = handles.get(i);
                    var probe = probes.get(i);
                    actions.add(handle::cancel);
                    actions.add(() -> ((RepeatedStage) probe.stage).respond(probe.marker));
                }
                race(racers, actions);
                for (int i = 0; i < handles.size(); i++) {
                    var handle = handles.get(i);
                    var probe = probes.get(i);
                    var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertTrue(
                            result.status() == MerakJobResult.Status.SUCCEEDED
                                    || result.status() == MerakJobResult.Status.CANCELLED,
                            () -> String.valueOf(result.cause()));
                    if (result.status() == MerakJobResult.Status.SUCCEEDED) {
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(
                                probe.marker, result.result().get("marker", Integer.class).get());
                    } else assertTrue(result.result().get("answer").isEmpty());
                    assertEquals(1, result.result().get("root", Integer.class).get());
                    assertEquals(1, probe.calls.get());
                    var identity = handle.identitySnapshot();
                    var events = handle.events();
                    var nodes = handle.nodeSnapshots();
                    ((RepeatedStage) probe.stage).respond(-100);
                    assertSame(result, handle.await());
                    assertEquals(identity, handle.identitySnapshot());
                    assertEquals(events, handle.events());
                    assertEquals(nodes, handle.nodeSnapshots());
                    assertEquals(
                            1,
                            events.events().stream()
                                    .filter(
                                            event ->
                                                    event.kind() == RunEvent.Kind.RUN_STATE
                                                            && TERMINAL.contains(event.state()))
                                    .count());
                    assertEquals(0, handle.cleanupDiagnostics().recorded());
                    assertEquals(
                            probe.marker,
                            probe.request.get().output().require("pre", Integer.class));
                }
                released(engine);
                assertEquals(0, engine.asyncOperationStatistics().inFlight());
                for (var probe : probes) {
                    assertEquals(1, probe.posts.get());
                    assertTrue(probe.cancels.get() <= 1);
                }
            }
            assertEquals(72, engine.asyncOperationStatistics().accepted());
            assertEquals(72, engine.asyncOperationStatistics().completed());
            assertEquals(0, engine.asyncOperationStatistics().rejected());
        } finally {
            racers.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void futureCancellationAndRunCancellationRaceRetainsExternalCapacityUntilAcknowledged(
            Entry entry) throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxInFlightAsyncOperations(1)
                                .build())) {
            for (int round = 0; round < 32; round++) {
                var stage = new CompletableFuture<TaskOutcome>();
                var probe = new Probe(round, stage);
                var handle = engine.submit(probe.job(entry));
                assertTrue(probe.entered.await(3, TimeUnit.SECONDS));
                race(racers, List.of(handle::cancel, () -> stage.cancel(true)));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(
                        result.status() == MerakJobResult.Status.CANCELLED
                                || result.status() == MerakJobResult.Status.FAILED);
                assertTrue(result.result().get("answer").isEmpty());
                released(engine);
                assertEquals(1, probe.posts.get());
                assertEquals(1, engine.asyncOperationStatistics().inFlight());
                assertEquals(1, engine.asyncOperationStatistics().cancellationPending());
                assertTrue(probe.request.get().acknowledgeCancellation());
                assertFalse(probe.request.get().acknowledgeCancellation());
                assertEquals(0, engine.asyncOperationStatistics().inFlight());
                assertSame(result, handle.await());
            }
            assertEquals(32, engine.asyncOperationStatistics().cancellationAcknowledged());
            assertEquals(0, engine.asyncOperationStatistics().completed());
        } finally {
            racers.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void closeAndNormalStageCompletionRaceDrainsPostsAndKeepsDeliveredResultsImmutable(Entry entry)
            throws Exception {
        var racers = Executors.newFixedThreadPool(4);
        try {
            for (int round = 0; round < 8; round++) {
                var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(2)
                                        .queueCapacity(64)
                                        .maxActiveJobs(16)
                                        .build());
                try {
                    var probes = new ArrayList<Probe>();
                    var handles = new ArrayList<JobHandle>();
                    var actions = new ArrayList<Runnable>();
                    for (int i = 0; i < 6; i++) {
                        var probe = new Probe(round * 6 + i, new CompletableFuture<TaskOutcome>());
                        probes.add(probe);
                        handles.add(engine.submit(probe.job(entry)));
                    }
                    for (var probe : probes) assertTrue(probe.entered.await(3, TimeUnit.SECONDS));
                    actions.add(engine::close);
                    for (var probe : probes)
                        actions.add(
                                () ->
                                        ((CompletableFuture<TaskOutcome>) probe.stage)
                                                .complete(
                                                        new TaskOutcome(
                                                                Values.of("raw", 21),
                                                                Values.of("marker", probe.marker),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty(),
                                                                java.util.Optional.empty())));
                    race(racers, actions);
                    for (int i = 0; i < handles.size(); i++) {
                        var handle = handles.get(i);
                        var result = handle.await();
                        var probe = probes.get(i);
                        assertTrue(
                                result.status() == MerakJobResult.Status.CANCELLED
                                        || result.status() == MerakJobResult.Status.SUCCEEDED);
                        if (result.status() == MerakJobResult.Status.SUCCEEDED)
                            assertEquals(42, result.result().get("answer", Integer.class).get());
                        else assertTrue(result.result().get("answer").isEmpty());
                        assertEquals(1, probe.posts.get());
                        assertEquals(1, probe.calls.get());
                        assertTrue(probe.cancels.get() <= 1);
                        var identities = handle.identitySnapshot();
                        var events = handle.events();
                        ((CompletableFuture<TaskOutcome>) probe.stage)
                                .complete(TaskOutcome.result(Values.of("answer", 999)));
                        assertSame(result, handle.await());
                        assertEquals(identities, handle.identitySnapshot());
                        assertEquals(events, handle.events());
                    }
                    released(engine);
                    assertTrue(engine.asyncOperationStatistics().closed());
                    assertEquals(0, engine.asyncOperationStatistics().inFlight());
                    assertEquals(
                            6,
                            engine.asyncOperationStatistics().completed()
                                    + engine.asyncOperationStatistics().abandoned());
                } finally {
                    engine.close();
                }
            }
        } finally {
            racers.shutdownNow();
        }
    }
}
