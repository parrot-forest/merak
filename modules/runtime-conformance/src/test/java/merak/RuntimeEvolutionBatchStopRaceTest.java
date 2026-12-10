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

@Timeout(35)
class RuntimeEvolutionBatchStopRaceTest {
    private static final TaskReference OLD = new TaskReference("batch.stop.old", "1"),
            FRESH = new TaskReference("batch.stop.fresh", "1");

    private static Stream<Arguments> cases() {
        return Stream.of(
                        "apply",
                        "cancel-pending",
                        "close-pending",
                        "conflict-pending",
                        "expire-pending",
                        "cancel-confirmed",
                        "conflict-confirmed",
                        "expire-confirmed",
                        "deny-confirmed")
                .flatMap(
                        ending ->
                                Stream.of(false, true)
                                        .flatMap(
                                                write ->
                                                        Stream.of(false, true)
                                                                .flatMap(
                                                                        reverse ->
                                                                                Stream.of(
                                                                                                "root",
                                                                                                "fanout",
                                                                                                "loop")
                                                                                        .map(
                                                                                                scope ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        ending,
                                                                                                                        write,
                                                                                                                        reverse,
                                                                                                                        scope)))));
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

    private static ScopeTopologySnapshot scope(JobHandle handle) {
        return handle.topologySnapshots().values().stream()
                .filter(value -> value.active().containsKey("planner"))
                .findFirst()
                .orElseThrow();
    }

    private static Values fresh(String id, List<String> dependencies) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(Map.of("type", FRESH.type(), "version", FRESH.version()))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void twoStartedTargetsNeedBothExactStopProofsAndLateAcknowledgementsCannotDefeatOwnerDecisions(
            String ending, boolean write, boolean reverse, String nesting) throws Exception {
        var entered = new CountDownLatch(2);
        var cancelled = new CountDownLatch(2);
        var controls = new ConcurrentHashMap<String, AsyncTaskControl>();
        var stages = new ConcurrentHashMap<String, CompletableFuture<TaskOutcome>>();
        var oldFactories = new AtomicInteger();
        var newFactories = new AtomicInteger();
        var otherCalls = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var begin = new CompletableFuture<Void>();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var reply = new CompletableFuture<TaskOutcome>();
        var other = new CompletableFuture<TaskOutcome>();
        var allowed = new AtomicBoolean(true);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    oldFactories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                var stage = new CompletableFuture<TaskOutcome>();
                                                controls.put(context.nodeId(), context.control());
                                                stages.put(context.nodeId(), stage);
                                                context.onCancellation(cancelled::countDown);
                                                entered.countDown();
                                                return stage;
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        FRESH,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    newFactories.incrementAndGet();
                                    return context -> {
                                        assertTrue(
                                                Set.of("left", "right").contains(context.nodeId()));
                                        context.setOutput("answer", 42);
                                    };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.batch.stop")
                        .allowTask(FRESH)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(
                                new GraphEvolutionAuthorization(
                                        new TaskReference("batch.stop.permission", "1"),
                                        Duration.ofSeconds(10),
                                        Optional.empty(),
                                        request ->
                                                request.stage()
                                                                != GraphEvolutionAuthorization.Stage
                                                                        .BEFORE_APPLY
                                                        || allowed.get()))
                        .build();
        var ttl = ending.startsWith("expire") ? Duration.ofMillis(600) : Duration.ofSeconds(15);
        var patch =
                GraphPatch.builder()
                        .replaceNode(fresh("left", List.of("planner")))
                        .replaceNode(fresh("right", List.of("planner")))
                        .build();
        var fixture =
                ActorAgentGraph.builder()
                        .node("left", List.of(), tasks.bind(OLD, Values.empty()))
                        .node("right", List.of(), tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return begin.thenCompose(
                                                                    ignored ->
                                                                            context.evolution()
                                                                                    .prepareEvolution(
                                                                                            PrepareEvolutionRequest
                                                                                                    .stopping(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "left",
                                                                                                                            "right"),
                                                                                                            ttl)))
                                                            .thenCompose(
                                                                    receipt -> {
                                                                        prepared.complete(receipt);
                                                                        return reply;
                                                                    });
                                                })
                        .evolvingNode(
                                "other",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    otherCalls.incrementAndGet();
                                                    return other;
                                                })
                        .node(
                                "finish",
                                List.of("left", "right", "planner", "other"),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    42,
                                                    context.input("left")
                                                            .require("answer", Integer.class));
                                            assertEquals(
                                                    42,
                                                    context.input("right")
                                                            .require("answer", Integer.class));
                                            if (nesting.equals("loop"))
                                                LoopStep.finish(
                                                                Values.empty(),
                                                                Values.of("answer", 84))
                                                        .toValues()
                                                        .asMap()
                                                        .forEach(context::setResult);
                                            else context.setResult("answer", 84);
                                        })
                        .build();
        var graph =
                switch (nesting) {
                    case "root" -> fixture;
                    case "fanout" ->
                            ActorAgentGraph.builder()
                                    .fanOutNode(
                                            "outer",
                                            List.of(),
                                            new FanOutDefinition(
                                                    "scope",
                                                    fixture,
                                                    FanOutLimits.defaults(),
                                                    FanOutDefinition.FailurePolicy.FAIL_FAST,
                                                    merak.graph.FanOutDefinition.ResultMode
                                                            .AGGREGATE),
                                            () ->
                                                    context ->
                                                            context.requestFanOut(
                                                                    new FanOutRequest(
                                                                            "scope",
                                                                            List.of(
                                                                                    new FanOutItem(
                                                                                            "one",
                                                                                            Values
                                                                                                    .empty())))))
                                    .build();
                    case "loop" ->
                            ActorAgentGraph.builder()
                                    .loopNode(
                                            "outer",
                                            List.of(),
                                            new LoopDefinition(
                                                    "scope", fixture, LoopLimits.defaults()),
                                            () ->
                                                    context ->
                                                            context.requestLoop(
                                                                    new LoopRequest(
                                                                            "scope",
                                                                            Values.empty(),
                                                                            java.util.Optional
                                                                                    .empty())))
                                    .build();
                    default -> throw new AssertionError(nesting);
                };
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(4)
                        .maxMaterializedNodes(6)
                        .build();
        try (var engine = MerakEngine.createAndStart(config)) {
            try {
                var handle = engine.submit(MerakJob.of("batch.stop.race", graph));
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                await(access);
                until(() -> otherCalls.get() == 1);
                var before = scope(handle);
                assertEquals(0, before.revision());
                assertEquals(2, oldFactories.get());
                begin.complete(null);
                assertTrue(cancelled.await(8, TimeUnit.SECONDS));
                var stopping = await(await(access).snapshot());
                assertEquals(1, stopping.holds().size());
                var lease = stopping.holds().values().iterator().next();
                assertEquals(PreparedEvolution.StopPhase.STOPPING, lease.stopPhase());
                assertEquals(Set.of("left", "right"), lease.members().keySet());
                String first = reverse ? "right" : "left", last = reverse ? "left" : "right";
                assertTrue(controls.get(first).acknowledgeCancellation());
                await(await(access).snapshot());
                assertFalse(prepared.isDone());
                assertEquals(0, newFactories.get());
                assertEquals(0, scope(handle).revision());
                boolean pending = ending.endsWith("pending");
                if (!pending) {
                    assertTrue(controls.get(last).acknowledgeCancellation());
                    var confirmed = await(prepared);
                    assertEquals(lease.leaseId(), confirmed.leaseId());
                    assertEquals(lease.expiresAt(), confirmed.expiresAt());
                    assertEquals(PreparedEvolution.StopPhase.CONFIRMED, confirmed.stopPhase());
                    for (String id : List.of("left", "right")) {
                        assertEquals(
                                before.active().get(id).instanceId(),
                                confirmed.members().get(id).instanceId());
                        assertEquals(
                                before.active()
                                        .get(id)
                                        .node()
                                        .latestAttempt()
                                        .orElseThrow()
                                        .identity(),
                                confirmed.stoppedAttempts().get(id));
                        assertEquals(
                                NodeState.CANCELLED, confirmed.members().get(id).node().state());
                    }
                }
                if (ending.startsWith("cancel")) assertTrue(handle.cancel());
                else if (ending.startsWith("close")) engine.close();
                else if (ending.startsWith("conflict")) {
                    other.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch(
                                            "other",
                                            0,
                                            GraphPatch.builder()
                                                    .addNode(
                                                            fresh(
                                                                    "extra",
                                                                    List.of("planner", "other")))
                                                    .build())));
                    until(() -> scope(handle).revision() == 1);
                } else if (ending.startsWith("expire")) {
                    if (pending) until(() -> handle.snapshot().orElseThrow().state().terminal());
                    else until(() -> scope(handle).holds().isEmpty());
                } else if (ending.startsWith("deny")) allowed.set(false);
                if (pending) controls.get(last).acknowledgeCancellation();
                if (!pending)
                    reply.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch(
                                            "replace", await(prepared), patch)));
                other.complete(TaskOutcome.empty());
                var result = await(handle.completion());
                var after = scope(handle);
                if (ending.equals("apply")) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(1, after.revision());
                    assertEquals(2, newFactories.get());
                    for (String id : List.of("left", "right")) {
                        assertNotEquals(
                                before.active().get(id).instanceId(),
                                after.active().get(id).instanceId());
                        assertEquals(1, after.active().get(id).node().identity().generation());
                        var retired =
                                after.retired().get(before.active().get(id).instanceId()).node();
                        assertEquals(NodeState.CANCELLED, retired.state());
                        assertEquals(1, retired.attemptsStarted());
                        assertEquals(
                                AttemptState.CANCELLED,
                                retired.latestAttempt().orElseThrow().state());
                    }
                } else {
                    assertEquals(
                            ending.startsWith("cancel") || ending.startsWith("close")
                                    ? MerakJobResult.Status.CANCELLED
                                    : MerakJobResult.Status.FAILED,
                            result.status());
                    if (result.status() == MerakJobResult.Status.FAILED) {
                        var reason =
                                ending.startsWith("conflict")
                                        ? GraphEvolutionException.Reason.REVISION_CONFLICT
                                        : ending.equals("expire-pending")
                                                ? GraphEvolutionException.Reason.STOP_NOT_CONFIRMED
                                                : ending.equals("expire-confirmed")
                                                        ? GraphEvolutionException.Reason
                                                                .HOLD_EXPIRED
                                                        : GraphEvolutionException.Reason
                                                                .FORBIDDEN_CAPABILITY;
                        assertEquals(
                                reason,
                                assertInstanceOf(
                                                GraphEvolutionException.class,
                                                result.cause(),
                                                () -> String.valueOf(result.cause()))
                                        .reason());
                    }
                    assertEquals(ending.startsWith("conflict") ? 1 : 0, after.revision());
                    assertEquals(0, newFactories.get());
                    for (String id : List.of("left", "right")) {
                        assertEquals(
                                before.active().get(id).instanceId(),
                                after.active().get(id).instanceId());
                        assertEquals(0, after.active().get(id).node().identity().generation());
                    }
                    assertTrue(after.retired().isEmpty());
                }
                stages.values()
                        .forEach(
                                stage ->
                                        stage.complete(
                                                TaskOutcome.result(Values.of("answer", -1))));
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.runningCompilationCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
                assertEquals(ending.equals("apply") ? 2 : 0, newFactories.get());
                assertEquals(2, oldFactories.get());
                for (var topology : handle.topologySnapshots().values()) {
                    assertTrue(topology.holds().isEmpty());
                    assertTrue(topology.barriers().isEmpty());
                    if (!topology.path().equals(before.path()))
                        assertEquals(0, topology.revision());
                }
                assertEquals(
                        0, handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes());
            } finally {
                controls.values().forEach(AsyncTaskControl::acknowledgeCancellation);
                stages.values().forEach(stage -> stage.complete(TaskOutcome.empty()));
                begin.complete(null);
                reply.complete(TaskOutcome.empty());
                other.complete(TaskOutcome.empty());
            }
        }
    }
}
