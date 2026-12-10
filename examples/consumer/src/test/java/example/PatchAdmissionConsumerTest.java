package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class PatchAdmissionConsumerTest {
    private static final TaskReference LEAF = new TaskReference("consumer.race.leaf", "1");

    private static Stream<Arguments> cases() {
        return Stream.of("cancel", "cas", "hold-expire")
                .flatMap(
                        ending ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .map(policy -> Arguments.of(ending, policy)));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static void until(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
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

    @ParameterizedTest
    @MethodSource("cases")
    void
            installedJarRechecksCancellationRevisionAndExpiredHoldAfterALateAuthorizationAllowsThePatch(
                    String ending, GraphEvolutionRequest.FailurePolicy failurePolicy)
                    throws Exception {
        assertTrue(
                GraphEvolutionPolicy.class
                        .getResource("GraphEvolutionPolicy.class")
                        .toString()
                        .startsWith("jar:"));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var oldEntered = new CountDownLatch(1);
        var otherEntered = new CountDownLatch(1);
        var other = new CompletableFuture<TaskOutcome>();
        var targetFactories = new AtomicInteger();
        var otherFactories = new AtomicInteger();
        var oldCalls = new AtomicInteger();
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
                                    int value = config.require("value", Integer.class);
                                    if (value == 42) targetFactories.incrementAndGet();
                                    else otherFactories.incrementAndGet();
                                    return context -> context.setResult("generated", value);
                                });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("consumer.race.authorize", "1"),
                        Duration.ofSeconds(12),
                        Optional.empty(),
                        request -> {
                            if (request.proposal().operationId().equals("target")
                                    && request.stage()
                                            == GraphEvolutionAuthorization.Stage.BEFORE_APPLY) {
                                entered.countDown();
                                boolean interrupted = false;
                                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                                while (release.getCount() != 0) {
                                    assertTrue(
                                            System.nanoTime() < end,
                                            "Consumer authorization gate was not released");
                                    try {
                                        release.await(100, TimeUnit.MILLISECONDS);
                                    } catch (InterruptedException ignored) {
                                        interrupted = true;
                                    }
                                }
                                if (interrupted) Thread.currentThread().interrupt();
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var patch = GraphPatch.builder().replaceNode(node("target", "planner", 42)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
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
                                                                                false))
                                                                .thenApply(
                                                                        hold ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .of(
                                                                                                                "source",
                                                                                                                7),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "target",
                                                                                                                hold,
                                                                                                                patch)
                                                                                                        .withFailurePolicy(
                                                                                                                failurePolicy))))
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
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(3)
                                .maxMaterializedNodes(1)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("consumer.patch.race", graph));
                assertTrue(entered.await(7, TimeUnit.SECONDS));
                assertTrue(otherEntered.await(7, TimeUnit.SECONDS));
                var initial = handle.topologySnapshots().get("/");
                var target = initial.active().get("target");
                assertEquals(NodeState.READY, target.node().state());
                assertEquals(0, initial.revision());
                assertEquals(0, targetFactories.get());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                MerakJobResult cancelled = null;
                if (ending.equals("cas")) {
                    other.complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch(
                                            "competitor",
                                            0,
                                            GraphPatch.builder()
                                                    .addNode(node("after.other", "other", 9))
                                                    .build())));
                    until(
                            () ->
                                    handle.topologySnapshots().get("/").revision() == 1
                                            && otherFactories.get() == 1);
                    assertEquals(0, oldCalls.get());
                } else {
                    other.complete(TaskOutcome.empty());
                    if (ending.equals("cancel")) {
                        assertTrue(handle.cancel());
                        cancelled = await(handle.completion());
                        assertEquals(MerakJobResult.Status.CANCELLED, cancelled.status());
                        assertEquals(1, release.getCount());
                    } else {
                        assertTrue(oldEntered.await(7, TimeUnit.SECONDS));
                        until(
                                () ->
                                        handle.nodeSnapshots().get("target").state()
                                                == NodeState.SUCCEEDED);
                    }
                }
                assertEquals(0, targetFactories.get());
                release.countDown();
                var result = await(handle.completion());
                if (cancelled != null) assertSame(cancelled, result);
                var reason =
                        ending.equals("cancel")
                                ? GraphEvolutionException.Reason.CANCELLED
                                : ending.equals("cas")
                                        ? GraphEvolutionException.Reason.REVISION_CONFLICT
                                        : GraphEvolutionException.Reason.HOLD_EXPIRED;
                boolean outcome =
                        !ending.equals("cancel")
                                && failurePolicy
                                        == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME;
                assertEquals(outcome, result.isSucceed(), () -> String.valueOf(result.cause()));
                if (outcome) {
                    assertEquals(11, result.result().get("old", Integer.class).get());
                    assertEquals(
                            Optional.of(reason),
                            GraphEvolutionResult.from(result.outputs().get("planner"))
                                    .failureReason());
                } else if (!ending.equals("cancel"))
                    assertEquals(
                            reason,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                var operation =
                        handle.graphEvolutions(8, 65536).operations().stream()
                                .filter(value -> value.operationId().equals("target"))
                                .findFirst()
                                .orElseThrow();
                assertFalse(operation.accepted());
                assertEquals(Optional.of(reason), operation.reason());
                var after = handle.topologySnapshots().get("/");
                assertEquals(ending.equals("cas") ? 1 : 0, after.revision());
                assertTrue(after.retired().isEmpty());
                assertTrue(after.holds().isEmpty());
                assertEquals(target.instanceId(), after.active().get("target").instanceId());
                assertEquals(0, after.active().get("target").node().identity().generation());
                assertEquals(0, targetFactories.get());
                assertEquals(ending.equals("cas") ? 1 : 0, otherFactories.get());
                assertEquals(0, initial.revision());
                assertEquals(NodeState.READY, target.node().state());
                assertTrue(graph.nodes().get("target").dependencies().isEmpty());
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.runningCompilationCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(ending.equals("cas") ? 1 : 0, usage.appliedOperations());
                assertEquals(0, usage.reservedCandidateNodes());
            } finally {
                release.countDown();
                other.complete(TaskOutcome.empty());
            }
        }
    }
}
