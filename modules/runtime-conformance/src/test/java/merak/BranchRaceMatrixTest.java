package merak;

import merak.api.*;
import merak.api.MerakTaskContext;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(90)
class BranchRaceMatrixTest {
    enum Entry {
        API,
        STRATEGY
    }

    private static final Set<String> TERMINAL =
            Set.of("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT");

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

        void respond(TaskOutcome outcome) {
            callback.get().accept(outcome, null);
            callback.get().accept(TaskOutcome.result(Values.of("answer", -999)), null);
            callback.get().accept(null, new IllegalStateException("duplicate failure"));
        }
    }

    private static final class Probe {
        final CompletionStage<TaskOutcome> stage;
        final AtomicInteger factories = new AtomicInteger(),
                pres = new AtomicInteger(),
                calls = new AtomicInteger(),
                posts = new AtomicInteger(),
                cancels = new AtomicInteger();
        final AtomicReference<AsyncTaskContext> request = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(1);

        Probe(CompletionStage<TaskOutcome> stage) {
            this.stage = stage;
        }

        CompletionStage<TaskOutcome> invoke(AsyncTaskContext context) {
            calls.incrementAndGet();
            request.set(context);
            context.onCancellation(cancels::incrementAndGet);
            entered.countDown();
            return stage;
        }

        Task task(Entry entry) {
            factories.incrementAndGet();
            if (entry == Entry.API)
                return new AsyncTask() {
                    @Override
                    public boolean preExecute(MerakTaskContext context) {
                        pres.incrementAndGet();
                        return true;
                    }

                    @Override
                    public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                        return invoke(context);
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        posts.incrementAndGet();
                    }
                };
            return new AsyncStrategyTask() {
                @Override
                public boolean preExecute(MerakTaskContext context) {
                    pres.incrementAndGet();
                    return true;
                }

                @Override
                public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
                    return invoke(context);
                }

                @Override
                public void postExecute(MerakTaskContext context) {
                    posts.incrementAndGet();
                }
            };
        }
    }

    private static MerakEngine engine() throws Exception {
        return MerakEngine.createAndStart(
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .queueCapacity(32)
                        .maxMaterializedNodes(3)
                        .maxInFlightAsyncOperations(3)
                        .maxRetainedAttemptRecords(5)
                        .build());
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
        assertEquals(0, resources.reservedNodeCells());
        assertEquals(0, resources.reservedRunCells());
        assertEquals(0, resources.waitingRuns());
        assertEquals(0, engine.materializedNodeCount());
        assertEquals(0, engine.asyncOperationStatistics().inFlight());
        assertEquals(0, engine.asyncOperationStatistics().cancellationPending());
        assertEquals(0, engine.asyncStatistics().abandoned());
    }

    private static void race(ExecutorService racers, Runnable... actions) throws Exception {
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

    private static void stable(JobHandle handle, MerakJobResult result, Runnable late)
            throws Exception {
        var nodes = handle.nodeSnapshots();
        var events = handle.events();
        var identity = handle.identitySnapshot();
        late.run();
        assertSame(result, handle.await());
        assertEquals(nodes, handle.nodeSnapshots());
        assertEquals(events, handle.events());
        assertEquals(identity, handle.identitySnapshot());
        assertEquals(
                1,
                events.events().stream()
                        .filter(
                                event ->
                                        event.kind() == RunEvent.Kind.RUN_STATE
                                                && TERMINAL.contains(event.state()))
                        .count());
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void threeConcurrentSuccessfulBranchesFreezeOneAnyWinnerDespiteRepeatedCompletions(Entry entry)
            throws Exception {
        var racers = Executors.newFixedThreadPool(3);
        try (var engine = engine()) {
            for (int round = 0; round < 48; round++) {
                var probes = new ArrayList<Probe>();
                var joins = new AtomicInteger();
                var winner = new AtomicReference<String>();
                var inherited = new AtomicReference<Values>();
                var edges = new AtomicReference<Map<String, InputOutcome>>();
                var builder =
                        ActorAgentGraph.builder()
                                .controlledNode(
                                        "root",
                                        List.of(),
                                        NodeControls.branch(Map.of("a", "a", "b", "b", "c", "c")),
                                        () ->
                                                context -> {
                                                    context.setResult("root", 1);
                                                    context.selectBranches(Set.of("a", "b", "c"));
                                                });
                for (String id : List.of("a", "b", "c")) {
                    var probe = new Probe(new RepeatedStage());
                    probes.add(probe);
                    builder.node(id, List.of("root"), () -> probe.task(entry));
                }
                var graph =
                        builder.controlledNode(
                                        "join",
                                        List.of("a", "b", "c"),
                                        NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                        () ->
                                                context -> {
                                                    joins.incrementAndGet();
                                                    String selected =
                                                            context.joinWinner().orElseThrow();
                                                    winner.set(selected);
                                                    assertEquals(
                                                            Set.of(selected),
                                                            context.inputs().keySet());
                                                    assertEquals(3, context.inputOutcomes().size());
                                                    inherited.set(context.inheritedResult());
                                                    edges.set(context.inputOutcomes());
                                                    assertEquals(
                                                            2, context.inheritedResult().size());
                                                    assertEquals(
                                                            1,
                                                            context.inheritedResult()
                                                                    .require(
                                                                            "root", Integer.class));
                                                    assertTrue(
                                                            context.inheritedResult()
                                                                    .get(selected)
                                                                    .isPresent());
                                                    context.setResult(
                                                            "answer",
                                                            context.input(selected)
                                                                    .require(
                                                                            "value",
                                                                            Integer.class));
                                                })
                                .output(
                                        "answer",
                                        ValueBinding.required(
                                                ValueReference.result("join", "answer")))
                                .build();
                var handle = engine.submit(MerakJob.of("winners", graph));
                for (var probe : probes)
                    assertTrue(((RepeatedStage) probe.stage).registered.await(3, TimeUnit.SECONDS));
                var a =
                        new TaskOutcome(
                                Values.of("value", 21),
                                Values.of("a", 21),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty());
                var b =
                        new TaskOutcome(
                                Values.of("value", 42),
                                Values.of("b", 42),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty());
                var c =
                        new TaskOutcome(
                                Values.of("value", 63),
                                Values.of("c", 63),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty());
                race(
                        racers,
                        () -> ((RepeatedStage) probes.get(0).stage).respond(a),
                        () -> ((RepeatedStage) probes.get(1).stage).respond(b),
                        () -> ((RepeatedStage) probes.get(2).stage).respond(c));
                var result = handle.await();
                assertEquals(
                        MerakJobResult.Status.SUCCEEDED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                int expected = Map.of("a", 21, "b", 42, "c", 63).get(winner.get());
                assertEquals(expected, result.result().get("answer", Integer.class).get());
                assertEquals(1, joins.get());
                assertEquals(5, handle.identitySnapshot().orElseThrow().acceptedCompletions());
                assertEquals(NodeState.SUCCEEDED, edges.get().get(winner.get()).state());
                assertEquals(2, inherited.get().size());
                stable(
                        handle,
                        result,
                        () ->
                                probes.forEach(
                                        probe ->
                                                ((RepeatedStage) probe.stage)
                                                        .respond(
                                                                TaskOutcome.result(
                                                                        Values.of(
                                                                                "answer", 999)))));
                released(engine);
                for (var probe : probes) {
                    assertEquals(1, probe.calls.get());
                    assertEquals(1, probe.posts.get());
                    assertEquals(0, probe.cancels.get());
                }
            }
        } finally {
            racers.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void selectingBranchesRacesTotalCancellationWithoutRunningUnselectedFactories(Entry entry)
            throws Exception {
        var racers = Executors.newFixedThreadPool(3);
        try (var engine = engine()) {
            for (int round = 0; round < 64; round++) {
                var root = new Probe(new RepeatedStage());
                var leftStage = new CompletableFuture<TaskOutcome>();
                var left = new Probe(leftStage);
                var right = new Probe(new CompletableFuture<>());
                var joins = new AtomicInteger();
                Set<String> choice = round % 2 == 0 ? Set.of("left") : Set.of();
                var graph =
                        ActorAgentGraph.builder()
                                .controlledNode(
                                        "root",
                                        List.of(),
                                        NodeControls.branch(
                                                Map.of("left", "left", "right", "right")),
                                        () -> root.task(entry))
                                .node("left", List.of("root"), () -> left.task(entry))
                                .node("right", List.of("root"), () -> right.task(entry))
                                .controlledNode(
                                        "join",
                                        List.of("left", "right"),
                                        NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                        () ->
                                                context -> {
                                                    joins.incrementAndGet();
                                                    context.setResult(
                                                            "answer",
                                                            context.inputs().isEmpty()
                                                                    ? 0
                                                                    : context.input("left")
                                                                            .require(
                                                                                    "value",
                                                                                    Integer.class));
                                                })
                                .build();
                var handle = engine.submit(MerakJob.of("cancel_branch", graph));
                assertTrue(((RepeatedStage) root.stage).registered.await(3, TimeUnit.SECONDS));
                var outcome = TaskOutcome.routed(Values.empty(), Values.of("root", 1), choice);
                race(
                        racers,
                        handle::cancel,
                        () -> ((RepeatedStage) root.stage).respond(outcome),
                        () ->
                                leftStage.complete(
                                        new TaskOutcome(
                                                Values.of("value", 42),
                                                Values.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty())));
                var result = handle.await();
                assertTrue(
                        result.status() == MerakJobResult.Status.CANCELLED
                                || result.status() == MerakJobResult.Status.SUCCEEDED);
                if (result.isSucceed())
                    assertEquals(
                            choice.isEmpty() ? 0 : 42,
                            result.result().get("answer", Integer.class).get());
                assertEquals(0, right.factories.get());
                assertEquals(0, right.calls.get());
                assertEquals(0, handle.nodeSnapshots().get("right").attemptsStarted());
                if (choice.isEmpty()) {
                    assertEquals(0, left.factories.get());
                    assertEquals(0, handle.nodeSnapshots().get("left").attemptsStarted());
                }
                assertTrue(joins.get() <= 1);
                stable(
                        handle,
                        result,
                        () ->
                                ((RepeatedStage) root.stage)
                                        .respond(
                                                TaskOutcome.routed(
                                                        Values.empty(),
                                                        Values.empty(),
                                                        Set.of("right"))));
                released(engine);
                assertEquals(1, root.posts.get());
                assertTrue(root.cancels.get() <= 1);
                assertEquals(left.pres.get(), left.posts.get());
                assertTrue(left.calls.get() <= left.pres.get());
                assertTrue(left.pres.get() <= 1);
                assertTrue(left.cancels.get() <= 1);
            }
        } finally {
            racers.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void handledFailureCancellationAndSuccessJoinRaceCannotOverrideTotalCancellation(Entry entry)
            throws Exception {
        var racers = Executors.newFixedThreadPool(4);
        try (var engine = engine()) {
            for (int round = 0; round < 48; round++) {
                var probes = new ArrayList<Probe>();
                var builder = ActorAgentGraph.builder();
                var joins = new AtomicInteger();
                for (String id : List.of("success", "failure", "cancelled")) {
                    var probe = new Probe(new CompletableFuture<>());
                    probes.add(probe);
                    builder.node(id, List.of(), () -> probe.task(entry));
                }
                var controls =
                        new NodeControls(
                                Map.of(),
                                JoinPolicy.ANY_SUCCESS,
                                Set.of("success", "failure", "cancelled"));
                var graph =
                        builder.controlledNode(
                                        "join",
                                        List.of("success", "failure", "cancelled"),
                                        controls,
                                        () ->
                                                context -> {
                                                    joins.incrementAndGet();
                                                    assertEquals(
                                                            "success",
                                                            context.joinWinner().orElseThrow());
                                                    assertEquals(
                                                            Set.of("success"),
                                                            context.inputs().keySet());
                                                    assertTrue(
                                                            context.inheritedResult()
                                                                    .get("bad")
                                                                    .isEmpty());
                                                    context.setResult("answer", 42);
                                                })
                                .build();
                var handle = engine.submit(MerakJob.of("mixed_cancel", graph));
                for (var probe : probes) assertTrue(probe.entered.await(3, TimeUnit.SECONDS));
                race(
                        racers,
                        handle::cancel,
                        () ->
                                ((CompletableFuture<TaskOutcome>) probes.get(0).stage)
                                        .complete(
                                                new TaskOutcome(
                                                        Values.of("value", 42),
                                                        Values.empty(),
                                                        java.util.Optional.empty(),
                                                        java.util.Optional.empty(),
                                                        java.util.Optional.empty(),
                                                        java.util.Optional.empty(),
                                                        java.util.Optional.empty())),
                        () ->
                                ((CompletableFuture<TaskOutcome>) probes.get(1).stage)
                                        .completeExceptionally(
                                                new IllegalArgumentException("handled")),
                        () -> ((CompletableFuture<TaskOutcome>) probes.get(2).stage).cancel(true));
                var result = handle.await();
                assertTrue(
                        result.isSucceed() || result.status() == MerakJobResult.Status.CANCELLED,
                        () -> String.valueOf(result.cause()));
                assertTrue(joins.get() <= 1);
                if (result.isSucceed()) {
                    assertEquals(1, joins.get());
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                }
                for (var probe : probes) probe.request.get().acknowledgeCancellation();
                stable(handle, result, () -> assertFalse(handle.cancel()));
                released(engine);
                for (var probe : probes) {
                    assertEquals(1, probe.calls.get());
                    assertEquals(1, probe.posts.get());
                    assertTrue(probe.cancels.get() <= 1);
                }
            }
        } finally {
            racers.shutdownNow();
        }
    }
}
