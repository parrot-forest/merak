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

@Timeout(30)
class RuntimeRunningBranchPatchTest {
    private static final TaskReference BRANCH = new TaskReference("branch.original", "1"),
            FRESH = new TaskReference("branch.fresh", "1");
    private static final Set<String> PORTS = Set.of("go", "skip");

    private static Stream<Arguments> cases() {
        return Stream.of("go", "skip", "none")
                .flatMap(
                        selected ->
                                Stream.of(false, true)
                                        .flatMap(
                                                mutate ->
                                                        Stream.of(false, true)
                                                                .flatMap(
                                                                        async ->
                                                                                Stream.of(
                                                                                                false,
                                                                                                true)
                                                                                        .flatMap(
                                                                                                planner ->
                                                                                                        Stream
                                                                                                                .of(
                                                                                                                        "root",
                                                                                                                        "fanout",
                                                                                                                        "loop")
                                                                                                                .map(
                                                                                                                        scope ->
                                                                                                                                Arguments
                                                                                                                                        .of(
                                                                                                                                                selected,
                                                                                                                                                mutate,
                                                                                                                                                async,
                                                                                                                                                planner,
                                                                                                                                                scope))))));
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

    private static Values node(
            String id, List<String> dependencies, TaskReference type, Values config) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        type.type(),
                                        "version",
                                        type.version(),
                                        "config",
                                        config.asMap()))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            futureReplacementRespectsTheOriginalRunningPortsAndChangingThosePortsRejectsTheWholeCandidate(
                    String selected,
                    boolean mutateBranch,
                    boolean asyncBranch,
                    boolean asyncPlanner,
                    String nesting)
                    throws Exception {
        int expected =
                selected.equals("go") ? mutateBranch ? 11 : 42 : selected.equals("skip") ? 17 : 0;
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var proposal = new CompletableFuture<GraphEvolutionRequest>();
        var branchCalls = new AtomicInteger();
        var forbiddenFactories = new AtomicInteger();
        var fresh = new AtomicInteger();
        var old = new AtomicInteger();
        var other = new AtomicInteger();
        var frozenInput = new AtomicReference<Values>();
        var frozenPorts = new AtomicReference<Set<String>>();
        Set<String> selection = selected.equals("none") ? Set.of() : Set.of(selected);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        BRANCH,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    if (!config.require("stage", String.class).equals("original")) {
                                        forbiddenFactories.incrementAndGet();
                                        return context ->
                                                fail("Running branch replacement factory invoked");
                                    }
                                    branchCalls.incrementAndGet();
                                    return asyncBranch
                                            ? (AsyncTask)
                                                    context -> {
                                                        assertEquals(
                                                                7,
                                                                context.boundInputs()
                                                                        .require(
                                                                                "value",
                                                                                Integer.class));
                                                        assertEquals(
                                                                PORTS, context.allowedBranches());
                                                        frozenInput.set(context.boundInputs());
                                                        frozenPorts.set(context.allowedBranches());
                                                        entered.complete(null);
                                                        return release.thenApply(
                                                                ignored -> {
                                                                    assertEquals(
                                                                            PORTS,
                                                                            context
                                                                                    .allowedBranches());
                                                                    assertEquals(
                                                                            7,
                                                                            context.boundInputs()
                                                                                    .require(
                                                                                            "value",
                                                                                            Integer
                                                                                                    .class));
                                                                    return TaskOutcome.routed(
                                                                            Values.of("value", 7),
                                                                            Values.empty(),
                                                                            selection);
                                                                });
                                                    }
                                            : context -> {
                                                assertEquals(
                                                        7,
                                                        context.boundInputs()
                                                                .require("value", Integer.class));
                                                assertEquals(PORTS, context.allowedBranches());
                                                frozenInput.set(context.boundInputs());
                                                frozenPorts.set(context.allowedBranches());
                                                entered.complete(null);
                                                await(release);
                                                assertEquals(PORTS, context.allowedBranches());
                                                assertEquals(
                                                        7,
                                                        context.boundInputs()
                                                                .require("value", Integer.class));
                                                context.selectBranches(selection);
                                                context.setOutput("value", 7);
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        FRESH,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    fresh.incrementAndGet();
                                    assertEquals(42, config.require("value", Integer.class));
                                    return context -> {
                                        assertEquals(
                                                7,
                                                context.boundInputs()
                                                        .require("value", Integer.class));
                                        assertEquals(
                                                Set.of("branch", "planner"),
                                                context.inputs().keySet());
                                        context.setOutput("answer", 42);
                                    };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.branch")
                        .allowTask(BRANCH)
                        .allowTask(FRESH)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var target =
                new LinkedHashMap<>(
                        node("target", List.of("branch", "planner"), FRESH, Values.of("value", 42))
                                .asMap());
        target.put(
                "inputBindings",
                Map.of("value", Map.of("from", "output", "node", "branch", "key", "value")));
        var patch = GraphPatch.builder().replaceNode(Values.copyOf(target));
        if (mutateBranch) {
            var branch =
                    new LinkedHashMap<>(
                            node(
                                            "branch",
                                            List.of("seed"),
                                            BRANCH,
                                            Values.of("stage", "replacement"))
                                    .asMap());
            branch.put(
                    "controls",
                    Map.of("ports", Map.of("go", "target", "skip", "other", "new", "extra")));
            branch.put(
                    "inputBindings",
                    Map.of("value", Map.of("from", "output", "node", "seed", "key", "value")));
            patch.replaceNode(Values.copyOf(branch))
                    .addNode(node("extra", List.of("branch"), FRESH, Values.of("value", 99)));
        }
        var request =
                GraphEvolutionRequest.patch("ports", 0, patch.build())
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        Supplier<Task> planner =
                asyncPlanner
                        ? () ->
                                (AsyncTask)
                                        context ->
                                                proposal.thenApply(
                                                        plan ->
                                                                TaskOutcome.evolving(
                                                                        Values.empty(),
                                                                        Values.empty(),
                                                                        plan))
                        : () -> context -> context.requestGraphEvolution(await(proposal));
        var bindings =
                NodeBindings.builder()
                        .input(
                                "value",
                                ValueBinding.required(ValueReference.output("seed", "value")))
                        .build();
        var fixture =
                ActorAgentGraph.builder()
                        .node("seed", List.of(), () -> context -> context.setOutput("value", 7))
                        .controlledNode(
                                "branch",
                                List.of("seed"),
                                bindings,
                                NodeExecutionPolicy.defaults(),
                                NodeControls.branch(Map.of("go", "target", "skip", "other")),
                                tasks.bind(BRANCH, Values.of("stage", "original")))
                        .evolvingNode("planner", List.of("seed"), policy, planner)
                        .node(
                                "target",
                                List.of("branch", "planner"),
                                () -> {
                                    old.incrementAndGet();
                                    return context -> context.setOutput("answer", 11);
                                })
                        .node(
                                "other",
                                List.of("branch"),
                                () -> {
                                    other.incrementAndGet();
                                    return context -> context.setOutput("answer", 17);
                                })
                        .controlledNode(
                                "finish",
                                List.of("target", "other", "planner"),
                                new NodeControls(
                                        Map.of(),
                                        JoinPolicy.ALL_TERMINAL,
                                        Set.of("target", "other", "planner")),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    selected.equals("go")
                                                            ? NodeState.SUCCEEDED
                                                            : NodeState.SKIPPED,
                                                    context.inputOutcomes().get("target").state());
                                            assertEquals(
                                                    selected.equals("skip")
                                                            ? NodeState.SUCCEEDED
                                                            : NodeState.SKIPPED,
                                                    context.inputOutcomes().get("other").state());
                                            if (!selected.equals("none"))
                                                assertEquals(
                                                        expected,
                                                        context.input(
                                                                        selected.equals("go")
                                                                                ? "target"
                                                                                : "other")
                                                                .require("answer", Integer.class));
                                            var receipt =
                                                    GraphEvolutionResult.from(
                                                            context.input("planner"));
                                            assertEquals(
                                                    mutateBranch
                                                            ? GraphEvolutionResult.Status.REJECTED
                                                            : GraphEvolutionResult.Status.COMPLETED,
                                                    receipt.status());
                                            if (mutateBranch)
                                                assertEquals(
                                                        Optional.of(
                                                                GraphEvolutionException.Reason
                                                                        .TARGET_STARTED),
                                                        receipt.failureReason());
                                            if (nesting.equals("loop"))
                                                LoopStep.finish(
                                                                Values.empty(),
                                                                Values.of("answer", expected))
                                                        .toValues()
                                                        .asMap()
                                                        .forEach(context::setResult);
                                            else context.setResult("answer", expected);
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
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(4)
                                .maxMaterializedNodes(6)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("running.ports", graph));
                await(entered);
                until(
                        () ->
                                scope(handle).active().get("branch").node().state()
                                        == (asyncBranch
                                                ? NodeState.ASYNC_WAIT
                                                : NodeState.RUNNING));
                var before = scope(handle);
                var branch = before.active().get("branch");
                var oldTarget = before.active().get("target");
                var frozen = frozenInput.get();
                proposal.complete(request);
                until(
                        () ->
                                scope(handle).active().get("planner").node().state()
                                        == NodeState.SUCCEEDED);
                var during = scope(handle);
                assertEquals(mutateBranch ? 0 : 1, during.revision());
                assertEquals(branch, during.active().get("branch"));
                assertEquals(
                        PORTS, during.plan().nodes().get("branch").controls().ports().keySet());
                assertSame(frozen, frozenInput.get());
                assertEquals(PORTS, frozenPorts.get());
                assertEquals(7, frozen.require("value", Integer.class));
                assertFalse(during.active().containsKey("extra"));
                assertEquals(0, fresh.get());
                assertEquals(0, forbiddenFactories.get());
                assertEquals(0, old.get());
                assertEquals(0, other.get());
                assertEquals(mutateBranch ? 0 : 1, during.retired().size());
                assertEquals(0, oldTarget.node().identity().generation());
                if (mutateBranch)
                    assertEquals(
                            oldTarget.instanceId(), during.active().get("target").instanceId());
                else
                    assertNotEquals(
                            oldTarget.instanceId(), during.active().get("target").instanceId());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                release.complete(null);
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                int answer =
                        nesting.equals("root")
                                ? result.result().get("answer", Integer.class).get()
                                : nesting.equals("fanout")
                                        ? FanOutResult.from(result.outputs().get("outer"))
                                                .items()
                                                .get(0)
                                                .result()
                                                .require("answer", Integer.class)
                                        : LoopResult.from(result.outputs().get("outer"))
                                                .output()
                                                .require("answer", Integer.class);
                assertEquals(expected, answer);
                assertEquals(1, branchCalls.get());
                assertEquals(0, forbiddenFactories.get());
                assertEquals(!mutateBranch && selected.equals("go") ? 1 : 0, fresh.get());
                assertEquals(mutateBranch && selected.equals("go") ? 1 : 0, old.get());
                assertEquals(selected.equals("skip") ? 1 : 0, other.get());
                assertEquals(
                        branch.instanceId(), scope(handle).active().get("branch").instanceId());
                assertEquals(PORTS, fixture.nodes().get("branch").controls().ports().keySet());
                assertEquals(0, before.revision());
                assertEquals(
                        mutateBranch ? 0 : 1,
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        0, handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes());
                until(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.runningTaskCount() == 0
                                        && engine.runningCompilationCount() == 0
                                        && engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
            } finally {
                proposal.completeExceptionally(new CancellationException("test ended"));
                release.complete(null);
            }
        }
    }
}
