package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimePatchAdmissionRaceTest {
    private static final TaskReference LEAF = new TaskReference("patch.race.leaf", "1");

    private enum Boundary {
        COMPILER,
        BEFORE_COMPILE,
        AFTER_APPROVAL,
        BEFORE_APPLY
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(Boundary.values())
                .flatMap(
                        boundary ->
                                Stream.of(
                                                "cancel",
                                                "close",
                                                "job",
                                                "attempt",
                                                "admission",
                                                "late-release",
                                                "hold-expire",
                                                "cas",
                                                "authorization")
                                        .filter(
                                                ending ->
                                                        boundary != Boundary.COMPILER
                                                                || !ending.equals("authorization"))
                                        .flatMap(
                                                ending ->
                                                        Stream.of(false, true)
                                                                .flatMap(
                                                                        async ->
                                                                                Arrays.stream(
                                                                                                GraphEvolutionRequest
                                                                                                        .FailurePolicy
                                                                                                        .values())
                                                                                        .map(
                                                                                                policy ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        boundary,
                                                                                                                        ending,
                                                                                                                        async,
                                                                                                                        policy)))));
    }

    private static final class Gate {
        final CountDownLatch entered = new CountDownLatch(1),
                release = new CountDownLatch(1),
                exited = new CountDownLatch(1);

        void pause() {
            entered.countDown();
            boolean interrupted = false;
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            try {
                while (release.getCount() != 0) {
                    assertTrue(System.nanoTime() < end, "Admission gate was not released");
                    try {
                        release.await(100, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                }
            } finally {
                exited.countDown();
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        void open() {
            release.countDown();
        }
    }

    private static void until(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static Values node(String id, String dependency, int value) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        List.of(dependency),
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        LEAF.type(),
                                        "version",
                                        LEAF.version(),
                                        "config",
                                        Map.of("value", value)))));
    }

    private static WaitSnapshot approval(JobHandle handle) {
        until(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    @ParameterizedTest
    @MethodSource("cases")
    void pendingPatchRechecksItsOriginalSourceRevisionDeadlineAndHoldAfterEveryAdmissionBoundary(
            Boundary boundary,
            String ending,
            boolean async,
            GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var gate = new Gate();
        var pauseCompilation = new AtomicBoolean();
        var compiler =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (pauseCompilation.compareAndSet(true, false)) gate.pause();
                    }
                };
        var prepared = new CompletableFuture<PreparedEvolution>();
        var access = new AtomicReference<GraphEvolutionAccess>();
        var other = new CompletableFuture<TaskOutcome>();
        var otherEntered = new CountDownLatch(1);
        var oldEntered = new CountDownLatch(1);
        var oldCalls = new AtomicInteger();
        var targetFactories = new AtomicInteger();
        var otherFactories = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    if (config.require("value", Integer.class) == 42)
                                        targetFactories.incrementAndGet();
                                    else otherFactories.incrementAndGet();
                                    return context ->
                                            context.setResult(
                                                    "new", config.require("value", Integer.class));
                                });
        var policyBuilder =
                GraphEvolutionPolicy.builder(tasks, "handlers.race")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (boundary != Boundary.COMPILER) {
            var timeout =
                    ending.equals("authorization") ? Duration.ofSeconds(3) : Duration.ofSeconds(12);
            var approval =
                    boundary == Boundary.AFTER_APPROVAL
                            ? Optional.of(
                                    new GraphEvolutionAuthorization.Approval(
                                            Duration.ofSeconds(12), 65536))
                            : Optional.<GraphEvolutionAuthorization.Approval>empty();
            policyBuilder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("patch.race.auth", "1"),
                            timeout,
                            approval,
                            request -> {
                                if (request.proposal().operationId().equals("proposal")
                                        && request.stage().name().equals(boundary.name()))
                                    gate.pause();
                                return true;
                            }));
        }
        var policy = policyBuilder.build();
        var patch = GraphPatch.builder().replaceNode(node("target", "planner", 42)).build();
        var nodePolicy =
                ending.equals("attempt")
                        ? new NodeExecutionPolicy(
                                Duration.ofSeconds(3), Duration.ZERO, RetryPolicy.none(), null)
                        : NodeExecutionPolicy.defaults();
        Supplier<Task> source =
                async
                        ? () ->
                                (AsyncTask)
                                        context -> {
                                            access.set(context.evolution());
                                            return context.evolution()
                                                    .prepareEvolution(
                                                            new PrepareEvolutionRequest(
                                                                    0,
                                                                    Set.of("target"),
                                                                    ending.equals("hold-expire")
                                                                            ? Duration.ofSeconds(3)
                                                                            : Duration.ofSeconds(
                                                                                    15),
                                                                    null,
                                                                    false))
                                                    .thenApply(
                                                            hold -> {
                                                                prepared.complete(hold);
                                                                if (boundary == Boundary.COMPILER)
                                                                    pauseCompilation.set(true);
                                                                var request =
                                                                        GraphEvolutionRequest.patch(
                                                                                        "proposal",
                                                                                        hold,
                                                                                        patch)
                                                                                .withFailurePolicy(
                                                                                        failurePolicy);
                                                                if (ending.equals("admission"))
                                                                    request =
                                                                            request
                                                                                    .withAdmissionDeadline(
                                                                                            Instant
                                                                                                    .now()
                                                                                                    .plusSeconds(
                                                                                                            3));
                                                                return TaskOutcome.evolving(
                                                                        Values.of("source", 7),
                                                                        Values.empty(),
                                                                        request);
                                                            });
                                        }
                        : () ->
                                context -> {
                                    access.set(context.evolution());
                                    var hold =
                                            await(
                                                    context.evolution()
                                                            .prepareEvolution(
                                                                    new PrepareEvolutionRequest(
                                                                            0,
                                                                            Set.of("target"),
                                                                            ending.equals(
                                                                                            "hold-expire")
                                                                                    ? Duration
                                                                                            .ofSeconds(
                                                                                                    3)
                                                                                    : Duration
                                                                                            .ofSeconds(
                                                                                                    15),
                                                                            null,
                                                                            false)));
                                    prepared.complete(hold);
                                    if (boundary == Boundary.COMPILER) pauseCompilation.set(true);
                                    var request =
                                            GraphEvolutionRequest.patch("proposal", hold, patch)
                                                    .withFailurePolicy(failurePolicy);
                                    if (ending.equals("admission"))
                                        request =
                                                request.withAdmissionDeadline(
                                                        Instant.now().plusSeconds(3));
                                    context.setOutput("source", 7);
                                    context.requestGraphEvolution(request);
                                };
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                NodeBindings.none(),
                                nodePolicy,
                                policy,
                                source)
                        .node(
                                "target",
                                List.of(),
                                () ->
                                        context -> {
                                            oldCalls.incrementAndGet();
                                            context.setResult("old", 11);
                                            oldEntered.countDown();
                                        })
                        .evolvingNode(
                                "other",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    otherEntered.countDown();
                                                    return other;
                                                })
                        .build();
        var configuration =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(3)
                        .maxMaterializedNodes(1)
                        .compilerThreads(2)
                        .compilerQueueCapacity(16)
                        .compilerExecutor(compiler)
                        .closeTimeoutMillis(250)
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            try {
                var job = MerakJob.of("patch.admission.race", graph);
                if (ending.equals("job")) job = job.withTimeout(Duration.ofSeconds(3));
                var handle = engine.submit(job);
                var hold = await(prepared);
                if (boundary == Boundary.AFTER_APPROVAL) {
                    var wait = approval(handle);
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(
                                            handle.signal(
                                                    wait.event(
                                                            UUID.randomUUID(),
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "approved",
                                                                            true,
                                                                            "contentHash",
                                                                            wait.request()
                                                                                    .metadata()
                                                                                    .require(
                                                                                            "contentHash",
                                                                                            String
                                                                                                    .class))))))
                                    .status());
                }
                assertTrue(gate.entered.await(7, TimeUnit.SECONDS));
                assertFalse(handle.completion().toCompletableFuture().isDone());
                var before = handle.topologySnapshots().get("/");
                var original = before.active().get("target");
                assertEquals(0, before.revision());
                assertTrue(before.retired().isEmpty());
                assertEquals(NodeState.READY, original.node().state());
                assertEquals(Set.of(hold.leaseId()), before.holds().keySet());
                assertEquals(0, targetFactories.get());
                assertEquals(0, oldCalls.get());
                assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertTrue(otherEntered.await(7, TimeUnit.SECONDS));
                if (ending.equals("cas")) {
                    other.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch(
                                            "competitor",
                                            0,
                                            GraphPatch.builder()
                                                    .addNode(node("other.new", "other", 9))
                                                    .build())));
                    if (boundary == Boundary.AFTER_APPROVAL) {
                        var wait = approval(handle);
                        assertEquals("other", wait.attempt().node().nodeId());
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(
                                                handle.signal(
                                                        wait.event(
                                                                UUID.randomUUID(),
                                                                Values.copyOf(
                                                                        Map.of(
                                                                                "approved",
                                                                                true,
                                                                                "contentHash",
                                                                                wait.request()
                                                                                        .metadata()
                                                                                        .require(
                                                                                                "contentHash",
                                                                                                String
                                                                                                        .class))))))
                                        .status());
                    }
                    until(
                            () ->
                                    handle.topologySnapshots().get("/").revision() == 1
                                            && otherFactories.get() == 1);
                    assertEquals(
                            original.instanceId(),
                            handle.topologySnapshots()
                                    .get("/")
                                    .active()
                                    .get("target")
                                    .instanceId());
                    assertEquals(0, oldCalls.get());
                } else other.complete(TaskOutcome.result(Values.of("other", 9)));
                if (ending.equals("late-release")) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> await(access.get().release(hold.leaseId())));
                    assertEquals(
                            GraphEvolutionException.Reason.STALE_ATTEMPT,
                            assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                    .reason());
                    assertEquals(
                            Set.of(hold.leaseId()),
                            handle.topologySnapshots().get("/").holds().keySet());
                }
                if (ending.equals("hold-expire")) {
                    assertTrue(oldEntered.await(7, TimeUnit.SECONDS));
                    until(
                            () ->
                                    handle.nodeSnapshots().get("target").state()
                                            == NodeState.SUCCEEDED);
                    assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                    assertEquals(1, oldCalls.get());
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                } else if (ending.equals("cancel")) assertTrue(handle.cancel());
                else if (ending.equals("close")) engine.close();
                boolean beforeRelease =
                        Set.of("cancel", "close", "job", "attempt", "admission", "authorization")
                                .contains(ending);
                MerakJobResult early = null;
                if (beforeRelease) {
                    early = await(handle.completion());
                    assertFalse(early.isSucceed());
                    assertEquals(1, gate.release.getCount());
                    assertEquals(0, targetFactories.get());
                    assertEquals(0, handle.topologySnapshots().get("/").revision());
                    assertFalse(
                            handle.nodeSnapshots().get("planner").state() == NodeState.SUCCEEDED);
                }
                gate.open();
                assertTrue(gate.exited.await(7, TimeUnit.SECONDS));
                var result = await(handle.completion());
                if (early != null) assertSame(early, result);
                boolean applied = ending.equals("late-release");
                boolean repairable = Set.of("hold-expire", "cas").contains(ending);
                boolean succeeds =
                        applied
                                || repairable
                                        && failurePolicy
                                                == GraphEvolutionRequest.FailurePolicy
                                                        .RETURN_OUTCOME;
                assertEquals(succeeds, result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(applied ? 1 : 0, targetFactories.get());
                var reason =
                        ending.equals("cas")
                                ? GraphEvolutionException.Reason.REVISION_CONFLICT
                                : ending.startsWith("hold-")
                                        ? GraphEvolutionException.Reason.HOLD_EXPIRED
                                        : ending.equals("cancel") || ending.equals("close")
                                                ? GraphEvolutionException.Reason.CANCELLED
                                                : GraphEvolutionException.Reason.DEADLINE;
                if (applied) {
                    assertEquals(
                            7, result.outputs().get("planner").require("source", Integer.class));
                    assertEquals(42, result.result().get("new", Integer.class).get());
                    assertEquals(0, oldCalls.get());
                    assertTrue(
                            GraphEvolutionResult.from(result.outputs().get("planner")).succeeded());
                } else if (succeeds) {
                    assertEquals(
                            7, result.outputs().get("planner").require("source", Integer.class));
                    assertEquals(11, result.result().get("old", Integer.class).get());
                    var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                    assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
                    assertEquals(Optional.of(reason), receipt.failureReason());
                } else if (ending.equals("cancel") || ending.equals("close"))
                    assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                else if (ending.equals("job"))
                    assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
                else if (ending.equals("attempt"))
                    assertInstanceOf(AttemptTimeoutException.class, result.cause());
                else
                    assertEquals(
                            reason,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                var operation =
                        handle.graphEvolutions(8, 65536).operations().stream()
                                .filter(op -> op.operationId().equals("proposal"))
                                .findFirst()
                                .orElseThrow();
                var operationReason =
                        ending.equals("job") || ending.equals("attempt")
                                ? GraphEvolutionException.Reason.CANCELLED
                                : reason;
                assertEquals(applied, operation.accepted());
                assertEquals(
                        applied ? Optional.empty() : Optional.of(operationReason),
                        operation.reason());
                var after = handle.topologySnapshots().get("/");
                assertEquals(ending.equals("cas") || applied ? 1 : 0, after.revision());
                assertEquals(applied ? 1 : 0, after.retired().size());
                assertTrue(after.holds().isEmpty());
                if (applied) {
                    assertNotEquals(
                            original.instanceId(), after.active().get("target").instanceId());
                    assertTrue(after.retired().containsKey(original.instanceId()));
                } else
                    assertEquals(original.instanceId(), after.active().get("target").instanceId());
                assertEquals(
                        applied ? 1 : 0,
                        after.active().get("target").node().identity().generation());
                assertEquals(0, before.revision());
                assertEquals(Set.of(hold.leaseId()), before.holds().keySet());
                assertEquals(NodeState.READY, original.node().state());
                assertEquals(3, graph.nodes().size());
                assertTrue(graph.nodes().get("target").dependencies().isEmpty());
                until(
                        () ->
                                engine.runningCompilationCount() == 0
                                        && engine.queuedCompilationCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.activeJobCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0
                                        && engine.resourceStatistics().activeEventWaits() == 0);
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(ending.equals("cas") || applied ? 1 : 0, usage.appliedOperations());
                assertEquals(ending.equals("cas") || applied ? 1 : 0, usage.generatedNodes());
                assertEquals(ending.equals("cas") || applied ? 4 : 3, usage.admittedNodes());
                assertEquals(0, usage.reservedCandidateNodes());
                assertEquals(applied ? 1 : 0, targetFactories.get());
                assertEquals(ending.equals("cas") ? 1 : 0, otherFactories.get());
                assertFalse(compiler.isShutdown(), "Borrowed compiler ownership changed");
            } finally {
                gate.open();
                other.complete(TaskOutcome.empty());
            }
        } finally {
            gate.open();
            compiler.shutdownNow();
            assertTrue(compiler.awaitTermination(7, TimeUnit.SECONDS));
        }
    }
}
