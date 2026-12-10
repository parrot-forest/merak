package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class QueuedDispatchLifecycleTest {
    private static final TaskReference OLD = new TaskReference("queue.old", "1"),
            NEW = new TaskReference("queue.new", "1");

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        retry ->
                                Stream.of(false, true)
                                        .flatMap(
                                                async ->
                                                        Stream.of(
                                                                        "cancel",
                                                                        "close",
                                                                        "job",
                                                                        "queue",
                                                                        "retry-budget",
                                                                        "patch")
                                                                .map(
                                                                        ending ->
                                                                                Arguments.of(
                                                                                        retry,
                                                                                        async,
                                                                                        ending))));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static void until(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void counts(AtomicInteger[] counters, int expected) {
        for (var counter : counters) assertEquals(expected, counter.get());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            queuedFirstAndRetryAttemptsCannotEnterLifecycleAfterTerminationAndRejectedRetryPatchesLeaveTheOriginalLeaseUsable(
                    boolean retry, boolean async, String ending) throws Exception {
        var blockNext = new AtomicBoolean();
        var beforeClaim = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var afterGate = new CountDownLatch(1);
        var blocked = new AtomicReference<Runnable>();
        var workers =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (!blockNext.compareAndSet(true, false)) return;
                        blocked.set(action);
                        beforeClaim.countDown();
                        boolean interrupted = false;
                        while (release.getCount() != 0)
                            try {
                                assertTrue(release.await(15, TimeUnit.SECONDS));
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        if (interrupted) thread.interrupt();
                    }

                    @Override
                    protected void afterExecute(Runnable action, Throwable failure) {
                        if (action == blocked.get()) afterGate.countDown();
                    }
                };
        var sourceEntered = new CompletableFuture<Void>();
        var sourceReply = new CompletableFuture<TaskOutcome>();
        var fresh = new AtomicInteger();
        var counters =
                new AtomicInteger[] {
                    new AtomicInteger(),
                    new AtomicInteger(),
                    new AtomicInteger(),
                    new AtomicInteger()
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    counters[0].incrementAndGet();
                                    return async
                                            ? new AsyncTask() {
                                                @Override
                                                public boolean preExecute(
                                                        MerakTaskContext context) {
                                                    counters[1].incrementAndGet();
                                                    return true;
                                                }

                                                @Override
                                                public void postExecute(MerakTaskContext context) {
                                                    counters[3].incrementAndGet();
                                                }

                                                @Override
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) throws Exception {
                                                    counters[2].incrementAndGet();
                                                    if (retry
                                                            && context.attemptIdentity().number()
                                                                    == 1) {
                                                        blockNext.set(true);
                                                        throw new RetryableTaskException(
                                                                "first transient failure");
                                                    }
                                                    return CompletableFuture.completedStage(
                                                            TaskOutcome.result(
                                                                    Values.of("answer", 42)));
                                                }
                                            }
                                            : new Task() {
                                                @Override
                                                public boolean preExecute(
                                                        MerakTaskContext context) {
                                                    counters[1].incrementAndGet();
                                                    return true;
                                                }

                                                @Override
                                                public void postExecute(MerakTaskContext context) {
                                                    counters[3].incrementAndGet();
                                                }

                                                @Override
                                                public void execute(MerakTaskContext context)
                                                        throws Exception {
                                                    counters[2].incrementAndGet();
                                                    if (retry
                                                            && context.attemptIdentity()
                                                                            .orElseThrow()
                                                                            .number()
                                                                    == 1) {
                                                        blockNext.set(true);
                                                        throw new RetryableTaskException(
                                                                "first transient failure");
                                                    }
                                                    context.setResult("answer", 42);
                                                }
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            fresh.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.queue")
                        .allowTask(NEW)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var retryPolicy =
                retry || ending.equals("retry-budget")
                        ? new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                ending.equals("retry-budget")
                                        ? Duration.ofSeconds(1)
                                        : Duration.ofSeconds(20),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT))
                        : RetryPolicy.none();
        var execution =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        ending.equals("queue") ? Duration.ofSeconds(1) : Duration.ZERO,
                        retryPolicy,
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    sourceEntered.complete(null);
                                                    return sourceReply;
                                                })
                        .node(
                                "admit",
                                List.of(),
                                () ->
                                        context -> {
                                            await(sourceEntered);
                                            if (!retry) blockNext.set(true);
                                        })
                        .policyNode(
                                "target",
                                List.of("admit"),
                                execution,
                                tasks.bind(OLD, Values.empty()))
                        .build();
        var config =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(2)
                        .queueCapacity(16)
                        .maxMaterializedNodes(3)
                        .workerExecutor(workers)
                        .closeTimeoutMillis(150)
                        .build();
        try (var engine = MerakEngine.createAndStart(config)) {
            try {
                var job = MerakJob.of("queued.lifecycle", graph);
                if (ending.equals("job")) job = job.withTimeout(Duration.ofSeconds(2));
                var handle = engine.submit(job);
                assertTrue(beforeClaim.await(8, TimeUnit.SECONDS));
                var queued = handle.nodeSnapshots().get("target");
                assertEquals(NodeState.QUEUED, queued.state());
                assertEquals(retry ? 2 : 1, queued.attemptsStarted());
                assertEquals(AttemptState.QUEUED, queued.latestAttempt().orElseThrow().state());
                counts(counters, retry ? 1 : 0);
                assertEquals(0, fresh.get());
                boolean patched = ending.equals("patch") && !retry;
                if (ending.equals("patch")) {
                    var patch =
                            GraphPatch.builder()
                                    .replaceNode(
                                            Values.copyOf(
                                                    Map.of(
                                                            "id",
                                                            "target",
                                                            "dependsOn",
                                                            List.of("source"),
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type",
                                                                            NEW.type(),
                                                                            "version",
                                                                            NEW.version())))))
                                    .build();
                    sourceReply.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("replace", 0, patch)
                                            .withFailurePolicy(
                                                    GraphEvolutionRequest.FailurePolicy
                                                            .RETURN_OUTCOME)));
                    if (retry) {
                        until(
                                () ->
                                        handle.nodeSnapshots().get("source").state()
                                                == NodeState.SUCCEEDED);
                        var operation = handle.graphEvolutions(8, 65536).operations().get(0);
                        assertFalse(operation.accepted());
                        assertEquals(
                                Optional.of(GraphEvolutionException.Reason.TARGET_STARTED),
                                operation.reason());
                        assertEquals(queued, handle.nodeSnapshots().get("target"));
                        assertFalse(handle.completion().toCompletableFuture().isDone());
                    }
                } else if (ending.equals("cancel")) assertTrue(handle.cancel());
                else if (ending.equals("close")) engine.close();
                MerakJobResult early = null;
                if (!ending.equals("patch") || patched) {
                    early = await(handle.completion());
                    assertEquals(patched, early.isSucceed(), String.valueOf(early.cause()));
                    counts(counters, retry ? 1 : 0);
                    assertEquals(patched ? 1 : 0, fresh.get());
                    if (ending.equals("cancel") || ending.equals("close"))
                        assertEquals(MerakJobResult.Status.CANCELLED, early.status());
                    if (ending.equals("job"))
                        assertEquals(MerakJobResult.Status.TIMED_OUT, early.status());
                    if (ending.equals("queue") || ending.equals("retry-budget")) {
                        var timeout =
                                assertInstanceOf(AttemptTimeoutException.class, early.cause());
                        assertEquals(
                                ending.equals("queue")
                                        ? AttemptTimeoutException.Phase.QUEUE
                                        : AttemptTimeoutException.Phase.RETRY_BUDGET,
                                timeout.phase());
                        assertEquals(
                                queued.latestAttempt().orElseThrow().identity(), timeout.attempt());
                    }
                }
                release.countDown();
                assertTrue(afterGate.await(8, TimeUnit.SECONDS));
                var result = await(handle.completion());
                if (early != null) assertSame(early, result);
                assertEquals(ending.equals("patch"), result.isSucceed());
                counts(counters, ending.equals("patch") && retry ? 2 : retry ? 1 : 0);
                var topology = handle.topologySnapshots().get("/");
                assertEquals(patched ? 1 : 0, topology.revision());
                assertTrue(topology.holds().isEmpty());
                if (patched) {
                    assertEquals(1, topology.retired().size());
                    var retired = topology.retired().values().iterator().next().node();
                    assertEquals(queued.identity(), retired.identity());
                    assertEquals(NodeState.CANCELLED, retired.state());
                    assertEquals(1, retired.attemptsStarted());
                    assertEquals(1, topology.active().get("target").node().identity().generation());
                } else {
                    assertTrue(topology.retired().isEmpty());
                    assertEquals(
                            queued.identity(), handle.nodeSnapshots().get("target").identity());
                    assertEquals(
                            retry ? 2 : 1, handle.nodeSnapshots().get("target").attemptsStarted());
                }
                if (ending.equals("patch"))
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                assertFalse(workers.isShutdown(), "Borrowed executor ownership changed");
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.queuedTaskCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
            } finally {
                release.countDown();
                sourceReply.complete(TaskOutcome.empty());
            }
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(8, TimeUnit.SECONDS));
        }
    }
}
