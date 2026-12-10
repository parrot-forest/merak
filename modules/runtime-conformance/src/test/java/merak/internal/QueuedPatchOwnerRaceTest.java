package merak.internal;

import merak.runtime.spi.CellSystem;
import merak.runtime.akka.AkkaBackend;
import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class QueuedPatchOwnerRaceTest {
    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(7, TimeUnit.SECONDS);
    }

    private static void until(java.util.function.BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < end);
            Thread.sleep(1);
        }
    }

    private static GraphPatch patch(String node, String source, TaskReference task) {
        return GraphPatch.builder()
                .replaceNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        node,
                                        "dependsOn",
                                        List.of(source),
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type",
                                                        task.type(),
                                                        "version",
                                                        task.version())))))
                .build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"cancel", "close", "cas", "approval", "revoke"})
    void ownerTerminationOrAnotherRevisionWinsWhileTheOriginalActorsStopIsStillPending(
            String ending) throws Exception {
        run(ending);
    }

    @ParameterizedTest
    @ValueSource(strings = {"late-cancel", "late-timeout"})
    void confirmedStopCannotCommitWhenAuthorizationReturnsAfterCancellationOrItsDeadline(
            String ending) throws Exception {
        run(ending);
    }

    private void run(String ending) throws Exception {
        var pauseNext = new AtomicBoolean();
        var blockedOnce = new AtomicBoolean();
        var pausedWork = new AtomicReference<Runnable>();
        var beforeClaim = new CountDownLatch(1);
        var workerRelease = new CountDownLatch(1);
        var stopEntered = new CountDownLatch(1);
        var stopRelease = new CountDownLatch(1);
        var authorizationEntered = new CountDownLatch(1);
        var authorizationRelease = new CountDownLatch(1);
        var workers =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (!pauseNext.compareAndSet(true, false)) return;
                        pausedWork.set(action);
                        beforeClaim.countDown();
                        boolean interrupted = false;
                        while (workerRelease.getCount() != 0)
                            try {
                                assertTrue(workerRelease.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        if (interrupted) thread.interrupt();
                    }

                    @Override
                    public boolean remove(Runnable action) {
                        if (action == pausedWork.get()
                                && Thread.currentThread().getName().contains("akka")
                                && blockedOnce.compareAndSet(false, true)) {
                            stopEntered.countDown();
                            boolean interrupted = false;
                            while (stopRelease.getCount() != 0)
                                try {
                                    assertTrue(stopRelease.await(10, TimeUnit.SECONDS));
                                } catch (InterruptedException ignored) {
                                    interrupted = true;
                                }
                            if (interrupted) Thread.currentThread().interrupt();
                        }
                        return super.remove(action);
                    }
                };
        var sourceReady = new CompletableFuture<Void>();
        var gateReady = new CompletableFuture<Void>();
        var otherReady = new CompletableFuture<Void>();
        var source = new CompletableFuture<TaskOutcome>();
        var gate = new CompletableFuture<TaskOutcome>();
        var other = new CompletableFuture<TaskOutcome>();
        var oldCalls = new AtomicInteger();
        var targetCalls = new AtomicInteger();
        var futureCalls = new AtomicInteger();
        var replacement = new TaskReference("replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            if (context.nodeId().equals("target"))
                                                targetCalls.incrementAndGet();
                                            else futureCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var commitChecks = new AtomicInteger();
        var policyBuilder =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (ending.equals("revoke") || ending.startsWith("late-"))
            policyBuilder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("host.auth", "1"),
                            java.time.Duration.ofSeconds(ending.equals("late-timeout") ? 2 : 5),
                            Optional.empty(),
                            request -> {
                                if (request.stage()
                                        == GraphEvolutionAuthorization.Stage.BEFORE_COMMIT) {
                                    commitChecks.incrementAndGet();
                                    if (ending.equals("revoke")) return false;
                                    authorizationEntered.countDown();
                                    boolean interrupted = false;
                                    while (authorizationRelease.getCount() != 0)
                                        try {
                                            assertTrue(
                                                    authorizationRelease.await(
                                                            10, TimeUnit.SECONDS));
                                        } catch (InterruptedException ignored) {
                                            interrupted = true;
                                        }
                                    if (interrupted) Thread.currentThread().interrupt();
                                }
                                return true;
                            }));
        var capability = policyBuilder.build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                capability,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    sourceReady.complete(null);
                                                    return source;
                                                })
                        .node(
                                "gate",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                gateReady.complete(null);
                                                return gate;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                pauseNext.set(true);
                                            }
                                        })
                        .node(
                                "target",
                                List.of("gate"),
                                () -> {
                                    oldCalls.incrementAndGet();
                                    return context -> fail("Revoked factory was invoked");
                                })
                        .evolvingNode(
                                "other",
                                List.of(),
                                capability,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    otherReady.complete(null);
                                                    return other;
                                                })
                        .node(
                                "future",
                                List.of("other"),
                                () -> context -> fail("Original future was invoked"))
                        .build();
        var configuration =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(2)
                        .queueCapacity(16)
                        .maxActiveJobs(1)
                        .maxMaterializedNodes(4)
                        .workerExecutor(workers)
                        .closeTimeoutMillis(5000)
                        .build();
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        2,
                        4096,
                        4096,
                        1);
        var closing = Executors.newSingleThreadExecutor();
        try (var runtime =
                new RuntimeManager(
                        configuration,
                        (backend, executor, guardian, name, controlCapacity) ->
                                new AkkaBackend()
                                        .start(guardian, name, dispatcher, controlCapacity))) {
            var handle = runtime.submit(MerakJob.of("queued.patch.owner.race", graph));
            try {
                await(sourceReady);
                await(gateReady);
                await(otherReady);
                gate.complete(TaskOutcome.empty());
                assertTrue(beforeClaim.await(6, TimeUnit.SECONDS));
                var request =
                        GraphEvolutionRequest.patch(
                                "replace.target", 0, patch("target", "source", replacement));
                if (ending.equals("approval"))
                    request = request.withAdmissionDeadline(java.time.Instant.now().plusSeconds(2));
                source.complete(TaskOutcome.evolving(Values.empty(), Values.empty(), request));
                assertTrue(stopEntered.await(6, TimeUnit.SECONDS));
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                assertEquals(6, runtime.resourceStatistics().admittedNodes());
                var provisional = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, provisional.proposedOperations());
                assertEquals(0, provisional.appliedOperations());
                assertEquals(0, provisional.generatedNodes());
                assertEquals(5, provisional.admittedNodes());
                assertEquals(1, provisional.reservedCandidateNodes());
                if (ending.startsWith("late-")) {
                    assertEquals(0, commitChecks.get());
                    stopRelease.countDown();
                    workerRelease.countDown();
                    assertTrue(authorizationEntered.await(6, TimeUnit.SECONDS));
                    assertEquals(1, commitChecks.get());
                    var topology = handle.topologySnapshots().get("/");
                    assertEquals(0, topology.revision());
                    assertEquals(1, topology.holds().size());
                    assertEquals(
                            PreparedEvolution.StopPhase.CONFIRMED,
                            topology.holds().values().iterator().next().stopPhase());
                    assertEquals(
                            NodeState.CANCELLED, topology.active().get("target").node().state());
                    assertEquals(
                            1, handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes());
                }
                Future<?> shutdown = null;
                if (ending.equals("cas")) {
                    other.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch(
                                            "replace.future",
                                            0,
                                            patch("future", "other", replacement))));
                    until(() -> handle.topologySnapshots().get("/").revision() == 1);
                    until(() -> futureCalls.get() == 1);
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                } else if (ending.equals("revoke")) {
                    assertEquals(0, commitChecks.get());
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                } else if (ending.equals("approval") || ending.equals("late-timeout")) {
                    until(() -> handle.snapshot().orElseThrow().state().terminal());
                    assertEquals(RunState.FAILED, handle.snapshot().orElseThrow().state());
                    assertEquals(0, handle.topologySnapshots().get("/").revision());
                } else {
                    if (ending.equals("cancel") || ending.equals("late-cancel"))
                        assertTrue(handle.cancel());
                    else shutdown = closing.submit(runtime::close);
                    until(() -> handle.snapshot().orElseThrow().state().terminal());
                    assertEquals(RunState.CANCELLED, handle.snapshot().orElseThrow().state());
                    assertEquals(0, handle.topologySnapshots().get("/").revision());
                }
                if (ending.startsWith("late-")) assertEquals(1, authorizationRelease.getCount());
                assertEquals(0, targetCalls.get());
                assertEquals(0, oldCalls.get());
                stopRelease.countDown();
                workerRelease.countDown();
                authorizationRelease.countDown();
                var result = await(handle.completion());
                if (ending.equals("cas")) {
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(
                            GraphEvolutionException.Reason.REVISION_CONFLICT,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                    var topology = handle.topologySnapshots().get("/");
                    assertEquals(1, topology.revision());
                    assertEquals(0, topology.active().get("target").node().identity().generation());
                    assertEquals(
                            NodeState.CANCELLED, topology.active().get("target").node().state());
                    assertEquals(1, topology.active().get("future").node().identity().generation());
                } else if (ending.equals("approval")
                        || ending.equals("revoke")
                        || ending.equals("late-timeout")) {
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(
                            ending.equals("revoke")
                                    ? GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY
                                    : GraphEvolutionException.Reason.DEADLINE,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                    var target = handle.topologySnapshots().get("/").active().get("target").node();
                    assertEquals(0, target.identity().generation());
                    assertEquals(NodeState.CANCELLED, target.state());
                    if (ending.equals("revoke")) assertEquals(1, commitChecks.get());
                } else assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                if (shutdown != null) shutdown.get(7, TimeUnit.SECONDS);
                until(
                        () ->
                                runtime.resourceStatistics().admittedNodes() == 0
                                        && runtime.resourceStatistics().reservedNodeCells() == 0
                                        && runtime.queuedTaskCount() == 0
                                        && runtime.runningTaskCount() == 0);
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(0, usage.reservedCandidateNodes());
                assertEquals(ending.equals("cas") ? 1 : 0, usage.appliedOperations());
                assertEquals(ending.equals("cas") ? 1 : 0, usage.generatedNodes());
                assertEquals(ending.equals("cas") ? 6 : 5, usage.admittedNodes());
                assertEquals(ending.equals("cas") ? 1 : 0, usage.maxNodeGeneration());
                assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                assertEquals(0, targetCalls.get());
                assertEquals(0, oldCalls.get());
            } finally {
                stopRelease.countDown();
                workerRelease.countDown();
                authorizationRelease.countDown();
            }
        } finally {
            stopRelease.countDown();
            workerRelease.countDown();
            authorizationRelease.countDown();
            closing.shutdownNow();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
