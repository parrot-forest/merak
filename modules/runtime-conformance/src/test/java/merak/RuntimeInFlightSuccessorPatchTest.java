package merak;

import com.fasterxml.jackson.databind.ObjectMapper;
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
class RuntimeInFlightSuccessorPatchTest {
    private static final TaskReference FRESH = new TaskReference("successor.fresh", "1");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static Stream<Arguments> cases() {
        return Stream.of("sync", "async", "event", "fanout", "loop", "retry")
                .flatMap(
                        kind ->
                                Arrays.stream(JoinPolicy.values())
                                        .flatMap(
                                                join ->
                                                        Stream.of(false, true)
                                                                .flatMap(
                                                                        async ->
                                                                                Stream.of(
                                                                                                "root",
                                                                                                "fanout",
                                                                                                "loop")
                                                                                        .map(
                                                                                                scope ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        kind,
                                                                                                                        join,
                                                                                                                        async,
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
                .filter(snapshot -> snapshot.active().containsKey("planner"))
                .findFirst()
                .orElseThrow();
    }

    private static Map<String, Object> schemaMap(String... names) {
        var properties = new LinkedHashMap<String, Object>();
        for (String name : names) properties.put(name, Map.of("type", "integer"));
        return Map.of(
                "type",
                "object",
                "properties",
                properties,
                "required",
                List.of(names),
                "additionalProperties",
                false);
    }

    private static ConfigurationSchema schema(String... names) {
        return ConfigurationSchema.of(JSON.valueToTree(schemaMap(names)).toString());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void futureSuccessorCanChangeWhileOriginalTaskOrControlRemainsInFlightWithFrozenInputs(
            String kind, JoinPolicy join, boolean asyncPlanner, String nesting) throws Exception {
        int expected = join == JoinPolicy.ANY_SUCCESS ? 24 : 31;
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var proposal = new CompletableFuture<GraphEvolutionRequest>();
        var bound = new AtomicReference<Values>();
        var oldCalls = new AtomicInteger();
        var freshCalls = new AtomicInteger();
        var attempts = new AtomicInteger();
        var frozenOutcomes = new AtomicReference<Map<String, InputOutcome>>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        FRESH,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            freshCalls.incrementAndGet();
                                            assertEquals(
                                                    11,
                                                    context.boundInputs()
                                                            .require("base", Integer.class));
                                            assertEquals(
                                                    13,
                                                    context.boundInputs()
                                                            .require("extra", Integer.class));
                                            assertEquals(
                                                    11,
                                                    context.input("history")
                                                            .require("value", Integer.class));
                                            frozenOutcomes.set(context.inputOutcomes());
                                            if (join == JoinPolicy.ANY_SUCCESS) {
                                                assertEquals(
                                                        Optional.of("history"),
                                                        context.joinWinner());
                                                assertEquals(
                                                        Set.of("history"),
                                                        context.inputs().keySet());
                                                assertEquals(
                                                        NodeState.PENDING,
                                                        context.inputOutcomes()
                                                                .get("active")
                                                                .state());
                                            } else {
                                                assertTrue(context.joinWinner().isEmpty());
                                                assertEquals(
                                                        Set.of("history", "active"),
                                                        context.inputs().keySet());
                                                assertEquals(
                                                        7,
                                                        context.input("active")
                                                                .require("value", Integer.class));
                                            }
                                            context.setOutput("answer", expected);
                                            context.setOutput("private", 99);
                                            context.setResult("answer", expected);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.successor")
                        .allowTask(FRESH)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var future =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                List.of("history", "active"),
                                "tasks",
                                List.of(Map.of("type", FRESH.type(), "version", FRESH.version())),
                                "controls",
                                Map.of("join", join.name())));
        future.put(
                "inputBindings",
                Map.of(
                        "base",
                        Map.of("from", "output", "node", "history", "key", "value"),
                        "extra",
                        Map.of("from", "parameter", "key", "extra")));
        future.put("inputSchema", schemaMap("base", "extra"));
        future.put(
                "outputMapping", Map.of("answer", Map.of("from", "localOutput", "key", "answer")));
        future.put("outputSchema", schemaMap("answer"));
        var request =
                GraphEvolutionRequest.patch(
                        "successor",
                        0,
                        GraphPatch.builder().replaceNode(Values.copyOf(future)).build());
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
        var builder =
                ActorAgentGraph.builder()
                        .node("seed", List.of(), () -> context -> context.setOutput("value", 7))
                        .node(
                                "history",
                                List.of("seed"),
                                () -> context -> context.setOutput("value", 11));
        if (kind.equals("fanout") || kind.equals("loop")) {
            var child =
                    ActorAgentGraph.builder()
                            .node(
                                    "work",
                                    List.of(),
                                    () ->
                                            (AsyncTask)
                                                    context -> {
                                                        assertEquals(
                                                                7,
                                                                context.parameters()
                                                                        .require(
                                                                                "original",
                                                                                Integer.class));
                                                        entered.complete(null);
                                                        return release.thenApply(
                                                                ignored ->
                                                                        TaskOutcome.result(
                                                                                kind.equals("loop")
                                                                                        ? LoopStep
                                                                                                .finish(
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        Values
                                                                                                                .of(
                                                                                                                        "value",
                                                                                                                        7))
                                                                                                .toValues()
                                                                                        : Values.of(
                                                                                                "value",
                                                                                                7)));
                                                    })
                            .build();
            Supplier<Task> controller =
                    () ->
                            context -> {
                                assertEquals(
                                        7, context.input("seed").require("value", Integer.class));
                                bound.set(context.boundInputs());
                                if (kind.equals("fanout"))
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    "inner",
                                                    List.of(
                                                            new FanOutItem(
                                                                    "one",
                                                                    Values.of("original", 7)))));
                                else
                                    context.requestLoop(
                                            new LoopRequest(
                                                    "inner",
                                                    Values.of("original", 7),
                                                    java.util.Optional.empty()));
                            };
            if (kind.equals("fanout"))
                builder.fanOutNode(
                        "active",
                        List.of("seed"),
                        new FanOutDefinition(
                                "inner",
                                child,
                                FanOutLimits.defaults(),
                                FanOutDefinition.FailurePolicy.FAIL_FAST,
                                merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                        controller);
            else
                builder.loopNode(
                        "active",
                        List.of("seed"),
                        new LoopDefinition("inner", child, LoopLimits.defaults()),
                        controller);
        } else if (kind.equals("async"))
            builder.node(
                    "active",
                    List.of("seed"),
                    () ->
                            (AsyncTask)
                                    context -> {
                                        assertEquals(
                                                7,
                                                context.input("seed")
                                                        .require("value", Integer.class));
                                        bound.set(context.boundInputs());
                                        attempts.incrementAndGet();
                                        entered.complete(null);
                                        return release.thenApply(
                                                ignored -> {
                                                    assertEquals(
                                                            7,
                                                            context.boundInputs()
                                                                    .require(
                                                                            "value",
                                                                            Integer.class));
                                                    return new TaskOutcome(
                                                            Values.of("value", 7),
                                                            Values.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty());
                                                });
                                    });
        else {
            Supplier<Task> task =
                    () ->
                            context -> {
                                assertEquals(
                                        7, context.input("seed").require("value", Integer.class));
                                bound.set(context.boundInputs());
                                int attempt = attempts.incrementAndGet();
                                entered.complete(null);
                                if (kind.equals("retry") && attempt == 1)
                                    throw new RetryableTaskException("first attempt");
                                if (kind.equals("event"))
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "successor.continue",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    Duration.ofSeconds(20),
                                                    1024));
                                else await(release);
                                assertEquals(
                                        7, context.boundInputs().require("value", Integer.class));
                                context.setOutput("value", 7);
                            };
            if (kind.equals("retry")) {
                var reference = new TaskReference("successor.active", "1");
                var registry =
                        new TaskRegistry()
                                .registerVersion(
                                        new TaskDescriptor(
                                                reference,
                                                ConfigurationSchema.anyObject(),
                                                TaskDescriptor.Effect.PURE,
                                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                                merak.graph.TaskDescriptor.StopContract.NONE),
                                        ignored -> task.get());
                builder.node("active", List.of("seed"), registry.bind(reference, Values.empty()));
            } else builder.node("active", List.of("seed"), task);
        }
        builder.evolvingNode("planner", List.of("history"), policy, planner)
                .node(
                        "future",
                        List.of("planner", "active"),
                        () -> {
                            oldCalls.incrementAndGet();
                            return context -> fail("Old future factory was invoked");
                        })
                .node(
                        "finish",
                        List.of("future"),
                        () ->
                                context -> {
                                    assertEquals(
                                            Map.of("answer", expected),
                                            context.input("future").asMap());
                                    if (nesting.equals("loop"))
                                        LoopStep.finish(
                                                        Values.empty(),
                                                        Values.of("answer", expected))
                                                .toValues()
                                                .asMap()
                                                .forEach(context::setResult);
                                    else context.setResult("answer", expected);
                                });
        var binding =
                NodeBindings.builder()
                        .input(
                                "value",
                                ValueBinding.required(ValueReference.output("seed", "value")))
                        .inputSchema(schema("value"))
                        .output(
                                "value",
                                ValueBinding.required(ValueReference.parameter("original")))
                        .outputSchema(schema("value"))
                        .build();
        var activePolicy =
                kind.equals("retry")
                        ? new NodeExecutionPolicy(
                                Duration.ZERO,
                                Duration.ZERO,
                                new RetryPolicy(
                                        2,
                                        Duration.ofSeconds(2),
                                        Duration.ofSeconds(2),
                                        1,
                                        0,
                                        Duration.ofSeconds(20),
                                        Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                                null)
                        : NodeExecutionPolicy.defaults();
        var original = builder.build();
        var definitions =
                original.nodes().values().stream()
                        .map(
                                node ->
                                        !node.id().equals("active")
                                                ? node
                                                : new ActorAgentGraph.Node(
                                                        node.id(),
                                                        node.dependencies(),
                                                        node.pipeline(),
                                                        binding,
                                                        activePolicy,
                                                        node.controls(),
                                                        node.fanOuts(),
                                                        node.loops(),
                                                        node.evolutionPolicy()))
                        .toList();
        var fixture = original.withNodes(definitions);
        var parameters = Values.copyOf(Map.of("original", 7, "extra", 13));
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
                                                                                            parameters)))))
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
                                                                            parameters,
                                                                            java.util.Optional
                                                                                    .empty())))
                                    .build();
                    default -> throw new AssertionError(nesting);
                };
        var desired =
                switch (kind) {
                    case "sync" -> NodeState.RUNNING;
                    case "async" -> NodeState.ASYNC_WAIT;
                    case "event" -> NodeState.WAITING_EVENT;
                    case "fanout", "loop" -> NodeState.CHILD_WAIT;
                    case "retry" -> NodeState.RETRY_WAIT;
                    default -> throw new AssertionError(kind);
                };
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(4)
                                .maxMaterializedNodes(6)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                new MerakJob("successor.patch", graph, parameters, Duration.ZERO));
                await(entered);
                until(() -> scope(handle).active().get("active").node().state() == desired);
                var before = scope(handle);
                var active = before.active().get("active");
                var old = before.active().get("future");
                var frozen = bound.get();
                assertEquals(7, frozen.require("value", Integer.class));
                assertEquals(0, before.revision());
                assertEquals(NodeState.PENDING, old.node().state());
                assertEquals(0, freshCalls.get());
                long admitted = engine.resourceStatistics().admittedNodes();
                proposal.complete(request);
                until(() -> scope(handle).revision() == 1);
                var changed = scope(handle);
                assertEquals(active, changed.active().get("active"));
                assertSame(frozen, bound.get());
                assertEquals(7, frozen.require("value", Integer.class));
                assertEquals(0, oldCalls.get());
                assertNotEquals(old.instanceId(), changed.active().get("future").instanceId());
                assertEquals(1, changed.active().get("future").node().identity().generation());
                assertEquals(
                        NodeState.PENDING, changed.retired().get(old.instanceId()).node().state());
                assertEquals(
                        admitted + 1, handle.graphEvolutionUsage().orElseThrow().admittedNodes());
                if (join == JoinPolicy.ANY_SUCCESS) until(() -> freshCalls.get() == 1);
                else {
                    assertEquals(0, freshCalls.get());
                    assertEquals(NodeState.PENDING, changed.active().get("future").node().state());
                }
                assertFalse(handle.completion().toCompletableFuture().isDone());
                if (kind.equals("event")) {
                    var wait =
                            handle.waitSnapshots().values().stream()
                                    .filter(
                                            value ->
                                                    value.phase() == WaitSnapshot.Phase.WAITING
                                                            && value.attempt()
                                                                    .node()
                                                                    .path()
                                                                    .equals(before.path())
                                                            && value.attempt()
                                                                    .node()
                                                                    .nodeId()
                                                                    .equals("active"))
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                } else release.complete(null);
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
                assertEquals(1, freshCalls.get());
                assertEquals(0, oldCalls.get());
                assertEquals(7, frozen.require("value", Integer.class));
                var after = scope(handle);
                assertEquals(active.instanceId(), after.active().get("active").instanceId());
                assertEquals(0, after.active().get("active").node().identity().generation());
                assertEquals(
                        kind.equals("retry") ? 2 : 1,
                        after.active().get("active").node().attemptsStarted());
                if (join == JoinPolicy.ANY_SUCCESS)
                    assertEquals(NodeState.PENDING, frozenOutcomes.get().get("active").state());
                assertEquals(
                        Set.of("planner", "active"), fixture.nodes().get("future").dependencies());
                assertEquals(0, before.revision());
                assertEquals(desired, active.node().state());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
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
