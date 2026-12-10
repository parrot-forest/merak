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
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class EvolutionSegmentConsumerTest {
    static Stream<Arguments> cases() {
        return Stream.of(TaskDescriptor.Effect.READ_ONLY, TaskDescriptor.Effect.WRITE)
                .flatMap(
                        effect ->
                                Stream.of(false, true)
                                        .flatMap(
                                                completed ->
                                                        Arrays.stream(
                                                                        GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .values())
                                                                .map(
                                                                        policy ->
                                                                                Arguments.of(
                                                                                        effect,
                                                                                        completed,
                                                                                        policy))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarEnforcesTailSdkSettlementWithoutRejectingCompletedWrites(
            TaskDescriptor.Effect effect,
            boolean completed,
            GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        assertTrue(
                GraphEvolutionRequest.class
                        .getResource("GraphEvolutionRequest.class")
                        .toString()
                        .startsWith("jar:"));
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var ready = new CountDownLatch(1);
        var reply = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var old = new TaskReference("public.segment.sdk", "1");
        var leaf = new TaskReference("public.segment.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    return sdk;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    calls.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "fresh",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        leaf.type(),
                                                                        "version",
                                                                        leaf.version())))))));
        var request =
                GraphEvolutionRequest.continueWith("tail", document, Values.empty())
                        .withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "old",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(200),
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                tasks.bind(old, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of("old"),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    ready.countDown();
                                                    return reply;
                                                })
                        .build();
        var nodes = new ArrayList<ActorAgentGraph.Node>();
        for (var node : graph.nodes().values())
            nodes.add(
                    !node.id().equals("planner")
                            ? node
                            : new ActorAgentGraph.Node(
                                    node.id(),
                                    node.dependencies(),
                                    node.pipeline(),
                                    node.bindings(),
                                    node.executionPolicy(),
                                    new NodeControls(
                                            Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("old")),
                                    node.fanOuts(),
                                    node.loops(),
                                    node.evolutionPolicy()));
        try (var engine = MerakEngine.createAndStart()) {
            try {
                var handle = engine.submit(MerakJob.of("public.segment", graph.withNodes(nodes)));
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.resourceStatistics().reservedNodeCells() != 1
                                    || engine.runningTaskCount() != 0) Thread.sleep(1);
                        });
                assertEquals(2, engine.asyncOperationStatistics().inFlight());
                if (completed) assertTrue(sdk.complete(TaskOutcome.empty()));
                reply.complete(TaskOutcome.evolving(Values.empty(), Values.empty(), request));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (completed) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                } else if (failurePolicy == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                    assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
                    assertEquals(
                            Optional.of(GraphEvolutionException.Reason.STOP_NOT_CONFIRMED),
                            receipt.failureReason());
                } else {
                    assertTrue(result.isFailed());
                    assertEquals(
                            GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                }
                assertEquals(completed ? 1 : 0, calls.get());
                assertEquals(
                        completed ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().continuationSegments());
                assertEquals(handle.id(), handle.graphEvolutionUsage().orElseThrow().runId());
            } finally {
                if (control.get() != null) control.get().acknowledgeCancellation();
                sdk.complete(TaskOutcome.empty());
                reply.complete(TaskOutcome.empty());
            }
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().retainedAttemptRecords() != 0
                                || engine.asyncOperationStatistics().inFlight() != 0)
                            Thread.sleep(1);
                    });
        }
    }
}
