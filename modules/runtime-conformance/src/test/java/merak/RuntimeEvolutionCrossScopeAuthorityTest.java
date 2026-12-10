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
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class RuntimeEvolutionCrossScopeAuthorityTest {
    private static final TaskReference OLD = new TaskReference("scope.old", "1"),
            NEW = new TaskReference("scope.new", "1");

    private static Stream<Arguments> cases() {
        return Stream.of("child-parent", "parent-child", "siblings")
                .flatMap(
                        relation ->
                                Stream.of(false, true)
                                        .flatMap(
                                                stop ->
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
                                                                                                                        relation,
                                                                                                                        stop,
                                                                                                                        async,
                                                                                                                        policy)))));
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

    private static GraphPatch patch() {
        return GraphPatch.builder()
                .replaceNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "target",
                                        "dependsOn",
                                        List.of("planner"),
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type",
                                                        NEW.type(),
                                                        "version",
                                                        NEW.version())))))
                .build();
    }

    private static ActorAgentGraph appendChild(
            ActorAgentGraph graph, String id, ActorAgentGraph child) {
        var extra =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                id,
                                List.of(),
                                new FanOutDefinition(
                                        "one",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "one",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "same",
                                                                                Values.empty())))))
                        .build();
        var definitions = new ArrayList<>(graph.nodes().values());
        definitions.addAll(extra.nodes().values());
        return graph.withNodes(definitions);
    }

    private static void denied(Throwable failure) {
        while (failure instanceof CompletionException || failure instanceof ExecutionException)
            failure = failure.getCause();
        assertEquals(
                GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                assertInstanceOf(GraphEvolutionException.class, failure).reason());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void foreignScopeCannotReleaseOrConsumeAnotherOwnersNormalOrConfirmedStopLease(
            String relation,
            boolean stop,
            boolean async,
            GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var ownerHold = new CompletableFuture<PreparedEvolution>();
        var ownerReply = new CompletableFuture<TaskOutcome>();
        var attackerDone = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var sdk = new CompletableFuture<TaskOutcome>();
        var ownerPath = new AtomicReference<String>();
        var attackerPath = new AtomicReference<String>();
        var oldCalls = new AtomicInteger();
        var freshCalls = new AtomicInteger();
        var attackerOldCalls = new AtomicInteger();
        var cancellations = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    oldCalls.incrementAndGet();
                                                    context.onCancellation(
                                                            () -> {
                                                                cancellations.incrementAndGet();
                                                                context.acknowledgeCancellation();
                                                            });
                                                    entered.complete(null);
                                                    return sdk;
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
                                            freshCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.scope")
                        .allowTask(NEW)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var owner =
                ActorAgentGraph.builder()
                        .node(
                                "target",
                                stop ? List.of() : List.of("planner"),
                                tasks.bind(OLD, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    ownerPath.set(
                                                            context.attemptIdentity()
                                                                    .node()
                                                                    .path());
                                                    var ready =
                                                            stop
                                                                    ? entered
                                                                    : CompletableFuture
                                                                            .<Void>completedFuture(
                                                                                    null);
                                                    return ready.thenCompose(
                                                                    ignored ->
                                                                            context.evolution()
                                                                                    .prepareEvolution(
                                                                                            stop
                                                                                                    ? PrepareEvolutionRequest
                                                                                                            .stopping(
                                                                                                                    0,
                                                                                                                    Set
                                                                                                                            .of(
                                                                                                                                    "target"),
                                                                                                                    Duration
                                                                                                                            .ofSeconds(
                                                                                                                                    20))
                                                                                                    : new PrepareEvolutionRequest(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "target"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            20),
                                                                                                            null,
                                                                                                            false)))
                                                            .thenCompose(
                                                                    prepared -> {
                                                                        ownerHold.complete(
                                                                                prepared);
                                                                        return ownerReply;
                                                                    });
                                                })
                        .build();
        Supplier<Task> attacker =
                async
                        ? () ->
                                (AsyncTask)
                                        context -> {
                                            attackerPath.set(
                                                    context.attemptIdentity().node().path());
                                            return ownerHold.thenCompose(
                                                    prepared ->
                                                            context.evolution()
                                                                    .release(prepared.leaseId())
                                                                    .handle(
                                                                            (released, failure) -> {
                                                                                assertNull(
                                                                                        released);
                                                                                denied(failure);
                                                                                return TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "steal",
                                                                                                                prepared,
                                                                                                                patch())
                                                                                                        .withFailurePolicy(
                                                                                                                failurePolicy));
                                                                            }));
                                        }
                        : () ->
                                context -> {
                                    attackerPath.set(
                                            context.attemptIdentity().orElseThrow().node().path());
                                    var prepared = await(ownerHold);
                                    denied(
                                            assertThrows(
                                                    ExecutionException.class,
                                                    () ->
                                                            await(
                                                                    context.evolution()
                                                                            .release(
                                                                                    prepared
                                                                                            .leaseId()))));
                                    context.requestGraphEvolution(
                                            GraphEvolutionRequest.patch("steal", prepared, patch())
                                                    .withFailurePolicy(failurePolicy));
                                };
        var attack =
                ActorAgentGraph.builder()
                        .evolvingNode("planner", List.of(), policy, attacker)
                        .controlledNode(
                                "target",
                                List.of("planner"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_SUCCESS, Set.of("planner")),
                                () -> context -> attackerOldCalls.incrementAndGet())
                        .controlledNode(
                                "observer",
                                List.of("planner", "target"),
                                new NodeControls(
                                        Map.of(),
                                        JoinPolicy.ALL_TERMINAL,
                                        Set.of("planner", "target")),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    NodeState.FAILED,
                                                    context.inputOutcomes().get("planner").state());
                                            assertEquals(
                                                    NodeState.FAILED,
                                                    context.inputOutcomes().get("target").state());
                                            assertEquals(
                                                    Optional.of(
                                                            GraphEvolutionException.class
                                                                    .getName()),
                                                    context.inputOutcomes()
                                                            .get("planner")
                                                            .failureType());
                                            attackerDone.complete(null);
                                        })
                        .build();
        var graph =
                switch (relation) {
                    case "child-parent" -> appendChild(owner, "attackerGroup", attack);
                    case "parent-child" -> appendChild(attack, "ownerGroup", owner);
                    case "siblings" ->
                            appendChild(
                                    appendChild(
                                            ActorAgentGraph.builder()
                                                    .node("root", List.of(), () -> context -> {})
                                                    .build(),
                                            "ownerGroup",
                                            owner),
                                    "attackerGroup",
                                    attack);
                    default -> throw new AssertionError(relation);
                };
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(3)
                                .maxMaterializedNodes(4)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("scope.authority", graph));
                var prepared = await(ownerHold);
                await(attackerDone);
                assertNotEquals(ownerPath.get(), attackerPath.get());
                assertEquals(ownerPath.get(), prepared.owner().node().path());
                assertEquals(
                        stop
                                ? PreparedEvolution.StopPhase.CONFIRMED
                                : PreparedEvolution.StopPhase.NONE,
                        prepared.stopPhase());
                assertEquals(stop ? 1 : 0, oldCalls.get());
                assertEquals(stop ? 1 : 0, cancellations.get());
                assertEquals(0, freshCalls.get());
                assertEquals(0, attackerOldCalls.get());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                var before = handle.topologySnapshots().get(ownerPath.get());
                assertEquals(0, before.revision());
                assertEquals(Set.of(prepared.leaseId()), before.holds().keySet());
                var original = before.active().get("target");
                assertEquals(
                        stop ? NodeState.CANCELLED : NodeState.PENDING, original.node().state());
                var foreign = handle.topologySnapshots().get(attackerPath.get());
                assertEquals(0, foreign.revision());
                assertTrue(foreign.retired().isEmpty());
                assertTrue(foreign.holds().isEmpty());
                var denied =
                        handle.graphEvolutions(8, 65536).operations().stream()
                                .filter(operation -> operation.operationId().equals("steal"))
                                .findFirst()
                                .orElseThrow();
                assertEquals(attackerPath.get(), denied.scope());
                assertFalse(denied.accepted());
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY),
                        denied.reason());
                ownerReply.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch("legitimate", prepared, patch())));
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(1, freshCalls.get());
                assertEquals(0, attackerOldCalls.get());
                var after = handle.topologySnapshots().get(ownerPath.get());
                assertEquals(1, after.revision());
                assertTrue(after.retired().containsKey(original.instanceId()));
                assertNotEquals(original.instanceId(), after.active().get("target").instanceId());
                assertEquals(1, after.active().get("target").node().identity().generation());
                assertEquals(
                        stop ? NodeState.CANCELLED : NodeState.PENDING,
                        after.retired().get(original.instanceId()).node().state());
                for (var topology : handle.topologySnapshots().values()) {
                    assertTrue(topology.holds().isEmpty());
                    assertTrue(topology.barriers().isEmpty());
                    if (!topology.path().equals(ownerPath.get()))
                        assertEquals(0, topology.revision());
                }
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(2, usage.proposedOperations());
                assertEquals(1, usage.appliedOperations());
                assertEquals(1, usage.generatedNodes());
                assertEquals(0, usage.reservedCandidateNodes());
                sdk.complete(TaskOutcome.result(Values.of("answer", -1)));
                assertEquals(1, freshCalls.get());
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0);
            } finally {
                ownerReply.complete(TaskOutcome.empty());
                sdk.complete(TaskOutcome.empty());
            }
        }
    }
}
