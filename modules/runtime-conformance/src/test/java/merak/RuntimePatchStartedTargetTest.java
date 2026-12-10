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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimePatchStartedTargetTest {
    private static final TaskReference NEW = new TaskReference("patch.state.new", "1"),
            OLD = new TaskReference("patch.state.old", "1");

    private static Stream<Arguments> cases() {
        return Stream.of(
                        NodeState.RUNNING,
                        NodeState.ASYNC_WAIT,
                        NodeState.CHILD_WAIT,
                        NodeState.WAITING_EVENT,
                        NodeState.RETRY_WAIT,
                        NodeState.SUCCEEDED,
                        NodeState.FAILED,
                        NodeState.SKIPPED,
                        NodeState.CANCELLED,
                        NodeState.TIMED_OUT)
                .flatMap(
                        state ->
                                Stream.of(false, true)
                                        .flatMap(
                                                async ->
                                                        Arrays.stream(
                                                                        GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .values())
                                                                .map(
                                                                        policy ->
                                                                                Arguments.of(
                                                                                        state,
                                                                                        async,
                                                                                        policy))));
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

    private static Values definition(String id, List<String> dependencies) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(Map.of("type", NEW.type(), "version", NEW.version()))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void actualStartedWaitingRetryAndTerminalTargetsCannotBeOverwrittenOrTriggerPartOfTheCandidate(
            NodeState state, boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var factories = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var observer = new AtomicInteger();
        var planned = new CompletableFuture<GraphEvolutionRequest>();
        var pending = new CompletableFuture<TaskOutcome>();
        var release = new CountDownLatch(1);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        NEW,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context ->
                                            fail("Rejected replacement or added node ran");
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        OLD,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            if (oldCalls.incrementAndGet() == 1)
                                                throw new IllegalStateException("retry once");
                                            context.setResult("old", 11);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.states")
                        .allowTask(NEW)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        Supplier<Task> source =
                async
                        ? () ->
                                (AsyncTask)
                                        context ->
                                                planned.thenApply(
                                                        request ->
                                                                TaskOutcome.evolving(
                                                                        Values.of("source", 7),
                                                                        Values.empty(),
                                                                        request))
                        : () ->
                                context -> {
                                    var request = await(planned);
                                    context.setOutput("source", 7);
                                    context.requestGraphEvolution(request);
                                };
        var builder = ActorAgentGraph.builder().evolvingNode("planner", List.of(), policy, source);
        List<String> dependencies = state == NodeState.SKIPPED ? List.of("route") : List.of();
        if (state == NodeState.SKIPPED)
            builder.controlledNode(
                    "route",
                    List.of(),
                    NodeControls.branch(Map.of("target", "target")),
                    () -> context -> context.selectBranches(Set.of()));
        Supplier<Task> old =
                () ->
                        context -> {
                            oldCalls.incrementAndGet();
                            switch (state) {
                                case RUNNING -> {
                                    assertTrue(release.await(15, TimeUnit.SECONDS));
                                    context.setResult("old", 11);
                                }
                                case WAITING_EVENT, TIMED_OUT -> {
                                    context.setResult("old", 11);
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "patch.target",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    state == NodeState.TIMED_OUT
                                                            ? Duration.ofMillis(300)
                                                            : Duration.ofSeconds(15),
                                                    1024));
                                }
                                case FAILED -> throw new IllegalStateException("original failure");
                                case CANCELLED ->
                                        throw new CancellationException("original cancellation");
                                case SKIPPED -> fail("Unselected target factory executed");
                                default -> context.setResult("old", 11);
                            }
                        };
        if (state == NodeState.ASYNC_WAIT)
            builder.node(
                    "target",
                    dependencies,
                    () ->
                            (AsyncTask)
                                    context -> {
                                        oldCalls.incrementAndGet();
                                        return pending;
                                    });
        else if (state == NodeState.CHILD_WAIT) {
            var child =
                    ActorAgentGraph.builder()
                            .node("body", List.of(), () -> (AsyncTask) context -> pending)
                            .build();
            var fanOut =
                    new FanOutDefinition(
                            "children",
                            child,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            builder.fanOutNode(
                    "target",
                    dependencies,
                    fanOut,
                    () ->
                            context -> {
                                oldCalls.incrementAndGet();
                                context.requestFanOut(
                                        new FanOutRequest(
                                                "children",
                                                List.of(new FanOutItem("one", Values.empty()))));
                            });
        } else if (state == NodeState.RETRY_WAIT) {
            var retry =
                    new RetryPolicy(
                            2,
                            Duration.ofSeconds(3),
                            Duration.ofSeconds(3),
                            1,
                            0,
                            Duration.ofSeconds(15),
                            Set.of(RetryPolicy.FailureKind.FAILURE));
            builder.policyNode(
                    "target",
                    dependencies,
                    new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null),
                    tasks.bind(OLD, Values.empty()));
        } else builder.node("target", dependencies, old);
        builder.controlledNode(
                "observer",
                List.of("planner", "target"),
                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("planner", "target")),
                () ->
                        context -> {
                            observer.incrementAndGet();
                            var sourceInput = context.inputOutcomes().get("planner");
                            if (failurePolicy
                                    == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME) {
                                assertEquals(NodeState.SUCCEEDED, sourceInput.state());
                                assertEquals(
                                        7, sourceInput.output().require("source", Integer.class));
                                assertEquals(
                                        Optional.of(GraphEvolutionException.Reason.TARGET_STARTED),
                                        GraphEvolutionResult.from(sourceInput.output())
                                                .failureReason());
                            } else {
                                assertEquals(NodeState.FAILED, sourceInput.state());
                                assertEquals(0, sourceInput.output().size());
                                assertEquals(
                                        Optional.of(GraphEvolutionException.class.getName()),
                                        sourceInput.failureType());
                            }
                            context.setResult(
                                    "observed",
                                    context.inputOutcomes().get("target").state().name());
                        });
        var graph = builder.build();
        var replacementDependencies = new ArrayList<>(dependencies);
        replacementDependencies.add("planner");
        var patch =
                GraphPatch.builder()
                        .addNode(definition("candidate", List.of("planner")))
                        .replaceNode(definition("target", replacementDependencies))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(3)
                                .maxMaterializedNodes(4)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("patch.actual.states", graph));
                until(
                        () -> {
                            var target = handle.nodeSnapshots().get("target");
                            return target != null && target.state() == state;
                        });
                var before = handle.topologySnapshots().get("/");
                var target = before.active().get("target");
                assertFalse(handle.completion().toCompletableFuture().isDone());
                assertEquals(0, before.revision());
                planned.complete(
                        GraphEvolutionRequest.patch("reject.started", 0, patch)
                                .withFailurePolicy(failurePolicy));
                until(() -> handle.nodeSnapshots().get("planner").state().terminal());
                var during = handle.topologySnapshots().get("/");
                assertEquals(0, during.revision());
                assertTrue(during.retired().isEmpty());
                assertFalse(during.active().containsKey("candidate"));
                assertEquals(0, factories.get());
                assertEquals(target.instanceId(), during.active().get("target").instanceId());
                assertEquals(
                        target.node().identity(), during.active().get("target").node().identity());
                assertEquals(
                        target.node().latestAttempt(),
                        during.active().get("target").node().latestAttempt());
                assertEquals(state, during.active().get("target").node().state());
                var operation = handle.graphEvolutions(8, 65536).operations().get(0);
                assertFalse(operation.accepted());
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.TARGET_STARTED),
                        operation.reason());
                assertEquals(GraphEvolutionSnapshot.Phase.REJECTED, operation.phase());
                if (state == NodeState.WAITING_EVENT) {
                    var wait =
                            handle.waitSnapshots().values().stream()
                                    .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                }
                release.countDown();
                pending.complete(TaskOutcome.result(Values.of("old", 11)));
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(1, observer.get());
                var expected = state.terminal() ? state : NodeState.SUCCEEDED;
                assertEquals(expected.name(), result.result().get("observed", String.class).get());
                var after = handle.topologySnapshots().get("/");
                assertEquals(target.instanceId(), after.active().get("target").instanceId());
                assertTrue(after.retired().isEmpty());
                assertEquals(0, after.revision());
                assertEquals(state, target.node().state());
                assertEquals(
                        state == NodeState.SKIPPED ? 0 : state == NodeState.RETRY_WAIT ? 2 : 1,
                        oldCalls.get());
                assertEquals(0, factories.get());
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, usage.proposedOperations());
                assertEquals(0, usage.appliedOperations());
                assertEquals(0, usage.generatedNodes());
                assertEquals(0, usage.reservedCandidateNodes());
                assertEquals(graph.nodes().keySet(), after.active().keySet());
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0
                                        && engine.runningCompilationCount() == 0
                                        && engine.runningTaskCount() == 0);
            } finally {
                release.countDown();
                pending.complete(TaskOutcome.empty());
                planned.completeExceptionally(new CancellationException("test finished"));
            }
        }
    }
}
