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
import java.util.function.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimePatchJoinContractTest {
    private static final TaskReference JOIN = new TaskReference("patch.join", "1");

    private static Stream<Arguments> joins() {
        return Arrays.stream(JoinPolicy.values())
                .flatMap(
                        join ->
                                Stream.of("past", "pending", "failed")
                                        .flatMap(
                                                right ->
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
                                                                                                                        join,
                                                                                                                        right,
                                                                                                                        async,
                                                                                                                        policy)))));
    }

    private static Stream<Arguments> invalid() {
        return cases("port", "join", "handled", "local-input", "schema");
    }

    private static Stream<Arguments> dataFailures() {
        return cases("required", "input-schema", "output-schema");
    }

    private static Stream<Arguments> cases(String... kinds) {
        return Arrays.stream(kinds)
                .flatMap(
                        kind ->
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
                                                                                        kind, async,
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

    private static Map<String, Object> schema(String property, String type) {
        return Map.of(
                "type",
                "object",
                "properties",
                Map.of(property, Map.of("type", type)),
                "required",
                List.of(property),
                "additionalProperties",
                false);
    }

    private static Map<String, Object> output(String node, String key) {
        return Map.of("from", "output", "node", node, "key", key);
    }

    private static Map<String, Object> definition(String id, List<String> dependencies) {
        return new LinkedHashMap<>(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(Map.of("type", JOIN.type(), "version", JOIN.version()))));
    }

    private static TaskRegistry tasks(AtomicInteger factories, Consumer<MerakTaskContext> body) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                JOIN,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            factories.incrementAndGet();
                            return body::accept;
                        });
    }

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "handlers.join")
                .allowTask(JOIN)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static Supplier<Task> planner(
            boolean async, CompletionStage<GraphEvolutionRequest> plan) {
        return async
                ? () ->
                        (AsyncTask)
                                context ->
                                        plan.thenApply(
                                                request ->
                                                        TaskOutcome.evolving(
                                                                Values.of("source", 7),
                                                                Values.empty(),
                                                                request))
                : () ->
                        context -> {
                            context.setOutput("source", 7);
                            context.requestGraphEvolution(await(plan));
                        };
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(3)
                .maxMaterializedNodes(4)
                .build();
    }

    private static void released(MerakEngine engine) {
        until(
                () ->
                        engine.activeJobCount() == 0
                                && engine.runningTaskCount() == 0
                                && engine.runningCompilationCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0);
    }

    @ParameterizedTest
    @MethodSource("joins")
    void changedJoinConsumesHistoricalAndInFlightOutcomesWithStableWinnerAndTypedProjection(
            JoinPolicy join,
            String rightMode,
            boolean async,
            GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var joined = new CountDownLatch(1);
        var left = new CompletableFuture<TaskOutcome>();
        var right = new CompletableFuture<TaskOutcome>();
        var proposed = new CompletableFuture<GraphEvolutionRequest>();
        var registry =
                tasks(
                        factories,
                        context -> {
                            calls.incrementAndGet();
                            assertEquals(
                                    11, context.boundInputs().require("answer", Integer.class));
                            assertEquals(Set.of("answer"), context.boundInputs().asMap().keySet());
                            if (join == JoinPolicy.ANY_SUCCESS) {
                                assertEquals(Optional.of("left"), context.joinWinner());
                                assertEquals(Set.of("left"), context.inputs().keySet());
                                assertEquals(
                                        rightMode.equals("pending")
                                                ? NodeState.PENDING
                                                : rightMode.equals("failed")
                                                        ? NodeState.FAILED
                                                        : NodeState.SUCCEEDED,
                                        context.inputOutcomes().get("right").state());
                            } else {
                                assertTrue(context.joinWinner().isEmpty());
                                assertEquals(
                                        rightMode.equals("failed")
                                                ? Set.of("left")
                                                : Set.of("left", "right"),
                                        context.inputs().keySet());
                                if (rightMode.equals("failed")) {
                                    assertEquals(
                                            NodeState.FAILED,
                                            context.inputOutcomes().get("right").state());
                                    assertEquals(
                                            0,
                                            context.inputOutcomes().get("right").output().size());
                                }
                            }
                            context.setOutput("x", 11);
                            context.setOutput("private", 99);
                            context.setResult("answer", 11);
                            joined.countDown();
                        });
        var future = definition("sink", List.of("left", "right"));
        future.put(
                "controls", Map.of("join", join.name(), "handledFailureInputs", List.of("right")));
        future.put("inputBindings", Map.of("answer", output("left", "x")));
        future.put("inputSchema", schema("answer", "integer"));
        future.put("outputMapping", Map.of("answer", Map.of("from", "localOutput", "key", "x")));
        future.put("outputSchema", schema("answer", "integer"));
        var request =
                GraphEvolutionRequest.patch(
                                "join",
                                0,
                                GraphPatch.builder().replaceNode(Values.copyOf(future)).build())
                        .withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .node("left", List.of(), () -> (AsyncTask) context -> left)
                        .node("right", List.of(), () -> (AsyncTask) context -> right)
                        .evolvingNode(
                                "planner", List.of(), policy(registry), planner(async, proposed))
                        .node(
                                "sink",
                                List.of("planner"),
                                () -> context -> oldCalls.incrementAndGet())
                        .controlledNode(
                                "right.observer",
                                List.of("right"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("right")),
                                () -> context -> {})
                        .controlledNode(
                                "observer",
                                List.of("sink"),
                                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("sink")),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "sink.state",
                                                        context.inputOutcomes()
                                                                .get("sink")
                                                                .state()
                                                                .name()))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            try {
                var handle = engine.submit(MerakJob.of("patch.join", graph));
                if (rightMode.equals("past"))
                    right.complete(
                            new TaskOutcome(
                                    Values.of("x", 17),
                                    Values.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty()));
                else if (rightMode.equals("failed"))
                    right.completeExceptionally(new IllegalStateException("historical failure"));
                if (!rightMode.equals("pending"))
                    until(
                            () -> {
                                var node = handle.nodeSnapshots().get("right");
                                return node != null && node.state().terminal();
                            });
                left.complete(
                        new TaskOutcome(
                                Values.of("x", 11),
                                Values.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty(),
                                java.util.Optional.empty()));
                until(
                        () -> {
                            var node = handle.nodeSnapshots().get("left");
                            return node != null && node.state() == NodeState.SUCCEEDED;
                        });
                if (rightMode.equals("pending"))
                    until(
                            () ->
                                    handle.nodeSnapshots().get("right").state()
                                            == NodeState.ASYNC_WAIT);
                var initial = handle.topologySnapshots().get("/");
                var old = initial.active().get("sink");
                proposed.complete(request);
                until(() -> handle.topologySnapshots().get("/").revision() == 1);
                if (rightMode.equals("pending")) {
                    if (join == JoinPolicy.ANY_SUCCESS) {
                        assertTrue(joined.await(7, TimeUnit.SECONDS));
                        until(
                                () ->
                                        handle.nodeSnapshots().get("sink").state()
                                                == NodeState.SUCCEEDED);
                    } else {
                        assertEquals(NodeState.PENDING, handle.nodeSnapshots().get("sink").state());
                        assertEquals(0, factories.get());
                    }
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                    right.complete(
                            new TaskOutcome(
                                    Values.of("x", 17),
                                    Values.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty()));
                }
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                boolean runs = join != JoinPolicy.ALL_SUCCESS || !rightMode.equals("failed");
                assertEquals(runs ? 1 : 0, factories.get());
                assertEquals(factories.get(), calls.get());
                assertEquals(0, oldCalls.get());
                assertEquals(
                        runs ? "SUCCEEDED" : "FAILED",
                        result.result().get("sink.state", String.class).get());
                if (runs) {
                    assertEquals(11, result.result().get("answer", Integer.class).get());
                    assertEquals(Map.of("answer", 11), result.outputs().get("sink").asMap());
                } else assertFalse(result.outputs().containsKey("sink"));
                var topology = handle.topologySnapshots().get("/");
                assertEquals(1, topology.revision());
                assertEquals(1, topology.retired().size());
                assertTrue(topology.retired().containsKey(old.instanceId()));
                assertEquals(NodeState.PENDING, old.node().state());
                assertEquals(1, topology.active().get("sink").node().identity().generation());
                assertNotEquals(old.instanceId(), topology.active().get("sink").instanceId());
                assertEquals(
                        List.of("left", "right"),
                        topology.plan().nodes().get("sink").dependencies());
                assertEquals(join, topology.plan().nodes().get("sink").controls().join());
                assertEquals(Set.of("planner"), graph.nodes().get("sink").dependencies());
                assertEquals(0, initial.revision());
                assertTrue(GraphEvolutionResult.from(result.outputs().get("planner")).succeeded());
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, usage.appliedOperations());
                assertEquals(1, usage.generatedNodes());
                assertEquals(2, usage.generatedEdges());
                assertEquals(7, usage.admittedNodes());
                released(engine);
            } finally {
                proposed.completeExceptionally(new CancellationException("test finished"));
                left.complete(TaskOutcome.empty());
                right.complete(TaskOutcome.empty());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("invalid")
    void invalidPortsJoinsBindingsAndSchemasRejectTheWholePatchBeforeAnyGeneratedFactory(
            String kind, boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var factories = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var registry = tasks(factories, context -> fail("Invalid candidate ran"));
        var future = definition("future", List.of("planner"));
        switch (kind) {
            case "port" -> future.put("controls", Map.of("ports", Map.of("ghost", "absent")));
            case "join" -> future.put("controls", Map.of("join", "UNSUPPORTED"));
            case "handled" ->
                    future.put(
                            "controls",
                            Map.of(
                                    "join",
                                    "ALL_TERMINAL",
                                    "handledFailureInputs",
                                    List.of("absent")));
            case "local-input" ->
                    future.put(
                            "inputBindings",
                            Map.of("answer", Map.of("from", "localOutput", "key", "x")));
            case "schema" -> future.put("inputSchema", Map.of("type", "mystery"));
            default -> throw new AssertionError(kind);
        }
        var patch =
                GraphPatch.builder()
                        .addNode(Values.copyOf(definition("candidate", List.of("planner"))))
                        .replaceNode(Values.copyOf(future))
                        .build();
        var request =
                GraphEvolutionRequest.patch("invalid", 0, patch).withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(registry),
                                planner(async, CompletableFuture.completedFuture(request)))
                        .node(
                                "future",
                                List.of("planner"),
                                () ->
                                        context -> {
                                            oldCalls.incrementAndGet();
                                            context.setResult("answer", 11);
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("patch.join.invalid", graph));
            var result = await(handle.completion());
            assertEquals(
                    failurePolicy == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME,
                    result.isSucceed());
            assertEquals(0, factories.get());
            assertEquals(result.isSucceed() ? 1 : 0, oldCalls.get());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(0, topology.revision());
            assertTrue(topology.retired().isEmpty());
            assertEquals(graph.nodes().keySet(), topology.active().keySet());
            var operation = handle.graphEvolutions(8, 65536).operations().get(0);
            assertFalse(operation.accepted());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.INVALID_DOCUMENT),
                    operation.reason());
            if (result.isSucceed())
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.INVALID_DOCUMENT),
                        GraphEvolutionResult.from(result.outputs().get("planner")).failureReason());
            else
                assertEquals(
                        GraphEvolutionException.Reason.INVALID_DOCUMENT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            released(engine);
        }
    }

    @ParameterizedTest
    @MethodSource("dataFailures")
    void admittedFutureDataContractsFailAtExecutionWithoutNullInputsOrPublishingFailedContributions(
            String kind, boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var factories = new AtomicInteger();
        var executions = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var registry =
                tasks(
                        factories,
                        context -> {
                            executions.incrementAndGet();
                            context.setOutput(
                                    "answer",
                                    context.boundInputs().require("answer", Integer.class));
                            context.setResult("failed.contribution", 99);
                        });
        var future = definition("future", List.of("planner"));
        future.put(
                "inputBindings",
                Map.of("answer", output("planner", kind.equals("required") ? "absent" : "source")));
        future.put(
                "inputSchema",
                schema("answer", kind.equals("input-schema") ? "string" : "integer"));
        if (kind.equals("output-schema")) future.put("outputSchema", schema("answer", "string"));
        var request =
                GraphEvolutionRequest.patch(
                                "data",
                                0,
                                GraphPatch.builder().replaceNode(Values.copyOf(future)).build())
                        .withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(registry),
                                planner(async, CompletableFuture.completedFuture(request)))
                        .node(
                                "future",
                                List.of("planner"),
                                () -> context -> oldCalls.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("patch.join.data", graph));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertInstanceOf(IllegalArgumentException.class, result.cause());
            assertEquals(kind.equals("output-schema") ? 1 : 0, factories.get());
            assertEquals(factories.get(), executions.get());
            assertEquals(0, oldCalls.get());
            assertTrue(result.result().get("failed.contribution").isEmpty());
            assertFalse(result.outputs().containsKey("future"));
            assertTrue(GraphEvolutionResult.from(result.outputs().get("planner")).succeeded());
            assertEquals(NodeState.SUCCEEDED, handle.nodeSnapshots().get("planner").state());
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("future").state());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(1, topology.revision());
            assertEquals(1, topology.retired().size());
            assertEquals(1, topology.active().get("future").node().identity().generation());
            var operation = handle.graphEvolutions(8, 65536).operations().get(0);
            assertTrue(operation.accepted());
            assertEquals(GraphEvolutionSnapshot.Phase.COMPLETED, operation.phase());
            assertTrue(operation.reason().isEmpty());
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            released(engine);
        }
    }
}
