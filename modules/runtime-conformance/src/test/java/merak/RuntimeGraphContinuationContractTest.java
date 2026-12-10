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
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimeGraphContinuationContractTest {
    private static final TaskReference UNIT = new TaskReference("continuation.unit", "1");
    private static final TaskReference STEP = new TaskReference("continuation.step", "1");
    private static final Set<GraphEvolutionMode> MODES =
            Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH, GraphEvolutionMode.REWRITE_SELF);

    private static MerakConfigurator single() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .maxMaterializedNodes(1)
                .build();
    }

    private static void eventually(BooleanSupplier test) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!test.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static GraphEvolutionUsage sealed(JobHandle handle) {
        eventually(
                () -> handle.graphEvolutionUsage().filter(GraphEvolutionUsage::sealed).isPresent());
        return handle.graphEvolutionUsage().orElseThrow();
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.asyncOperationStatistics().inFlight() == 0);
    }

    private static Stream<Arguments> sizes() {
        return MODES.stream()
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(0, 1, 7)
                                                                .map(
                                                                        size ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        policy,
                                                                                        size))));
    }

    private static GraphDocument document(int size) {
        var nodes = new ArrayList<Object>();
        for (int n = 0; n < size; n++)
            nodes.add(
                    Map.of(
                            "id",
                            "new." + n,
                            "dependsOn",
                            n < 2 ? List.of() : List.of("new." + (n - 1), "new.0"),
                            "tasks",
                            List.of(
                                    Map.of(
                                            "type",
                                            UNIT.type(),
                                            "version",
                                            UNIT.version(),
                                            "config",
                                            Map.of("ordinal", n)))));
        var root = new LinkedHashMap<String, Object>();
        root.put("schemaVersion", 1);
        root.put("nodes", nodes);
        if (size > 0)
            root.put(
                    "outputMapping",
                    Map.of(
                            "visible",
                            Map.of(
                                    "from",
                                    "output",
                                    "node",
                                    "new." + (size - 1),
                                    "key",
                                    "answer")));
        return GraphDocument.of(Values.copyOf(root));
    }

    @ParameterizedTest
    @MethodSource("sizes")
    void zeroOneAndManyNodePlansPreserveProjectionLifecycleAndOriginalRun(
            GraphEvolutionMode mode, GraphEvolutionRequest.FailurePolicy failurePolicy, int size)
            throws Exception {
        var calls = new AtomicInteger();
        var after = new AtomicInteger();
        var post = new AtomicBoolean();
        var run = new AtomicReference<UUID>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration -> {
                                    assertTrue(
                                            post.get(),
                                            "The original lifecycle must exit before generated factories run");
                                    return context -> {
                                        calls.incrementAndGet();
                                        assertEquals(
                                                run.get(),
                                                context.attemptIdentity()
                                                        .orElseThrow()
                                                        .node()
                                                        .runId());
                                        assertEquals(Values.of("seed", 42), context.parameters());
                                        assertFalse(
                                                context.inheritedResult()
                                                        .get("private.parent")
                                                        .isPresent());
                                        context.setOutput(
                                                "answer",
                                                context.parameters().require("seed", Integer.class)
                                                        + configuration.require(
                                                                "ordinal", Integer.class));
                                        context.setResult("private.child", 99);
                                    };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var request =
                new GraphEvolutionRequest(
                                "shape",
                                mode,
                                0,
                                document(size),
                                Values.of("seed", 42),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(failurePolicy);
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                run.set(
                                                        context.attemptIdentity()
                                                                .orElseThrow()
                                                                .node()
                                                                .runId());
                                                context.setResult("private.parent", 7);
                                                context.requestGraphEvolution(request);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                post.set(true);
                                            }
                                        });
        if (mode == GraphEvolutionMode.REWRITE_SELF)
            builder.node(
                    "after",
                    List.of("planner"),
                    () ->
                            context -> {
                                var receipt = GraphEvolutionResult.from(context.input("planner"));
                                assertEquals(
                                        size == 0
                                                ? GraphEvolutionResult.Status.REJECTED
                                                : GraphEvolutionResult.Status.COMPLETED,
                                        receipt.status());
                                if (size > 0)
                                    assertEquals(Values.of("visible", 41 + size), receipt.result());
                                after.incrementAndGet();
                            });
        var graph = builder.build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle =
                    engine.submit(
                            MerakJob.of("continuation.shape", graph)
                                    .withParameters(Values.of("private.parameter", true)));
            var result = handle.await();
            var usage = sealed(handle);
            assertEquals(handle.id(), run.get());
            assertTrue(post.get());
            assertEquals(size, calls.get());
            if (size == 0 && failurePolicy == GraphEvolutionRequest.FailurePolicy.FAIL_NODE) {
                assertTrue(result.isFailed());
                assertEquals(
                        GraphEvolutionException.Reason.INVALID_DOCUMENT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            } else {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                assertEquals(
                        size == 0
                                ? GraphEvolutionResult.Status.REJECTED
                                : GraphEvolutionResult.Status.COMPLETED,
                        receipt.status());
                if (size > 0) {
                    assertEquals(Values.of("visible", 41 + size), receipt.result());
                    assertEquals(size, receipt.outputs().size());
                }
            }
            assertFalse(result.result().get("private.child").isPresent());
            assertEquals(
                    mode == GraphEvolutionMode.REWRITE_SELF && result.isSucceed() ? 1 : 0,
                    after.get());
            assertEquals(size == 0 ? 0 : 1, usage.appliedOperations());
            assertEquals(size, usage.generatedNodes());
            assertEquals(
                    size == 0 ? 0 : mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 1 : 0,
                    usage.continuationSegments());
            assertEquals(
                    size == 0 ? 0 : mode == GraphEvolutionMode.REWRITE_SELF ? 1 : 0,
                    usage.selfRewrites());
            assertEquals(mode == GraphEvolutionMode.REWRITE_SELF ? 2 : 1, graph.nodes().size());
            released(engine);
        }
    }

    private static Stream<Arguments> siblings() {
        return MODES.stream()
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .map(policy -> Arguments.of(mode, policy)));
    }

    @ParameterizedTest
    @MethodSource("siblings")
    void anActiveSiblingBlocksTailContinuationButNotLocalSelfRewrite(
            GraphEvolutionMode mode, GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var sibling = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setOutput("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .build();
        var request =
                new GraphEvolutionRequest(
                                "sibling",
                                mode,
                                0,
                                document(1),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(failurePolicy);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "sibling",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            context::acknowledgeCancellation);
                                                    entered.countDown();
                                                    return sibling;
                                                })
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            assertTrue(entered.await(5, TimeUnit.SECONDS));
                                            context.requestGraphEvolution(request);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(2)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("continuation.sibling", graph));
                eventually(
                        () ->
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity().path().equals("/")
                                                                && node.identity()
                                                                        .nodeId()
                                                                        .equals("planner")
                                                                && node.state().terminal()));
                if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH
                        && failurePolicy == GraphEvolutionRequest.FailurePolicy.FAIL_NODE) {
                    var result = handle.await();
                    assertTrue(result.isFailed());
                    assertEquals(
                            GraphEvolutionException.Reason.INVALID_BOUNDARY,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                } else {
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                    sibling.complete(TaskOutcome.empty());
                    var result = handle.await();
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                    assertEquals(
                            mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH
                                    ? GraphEvolutionResult.Status.REJECTED
                                    : GraphEvolutionResult.Status.COMPLETED,
                            receipt.status());
                    if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                        assertEquals(
                                Optional.of(GraphEvolutionException.Reason.INVALID_BOUNDARY),
                                receipt.failureReason());
                }
                assertEquals(mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 0 : 1, calls.get());
            } finally {
                sibling.complete(TaskOutcome.empty());
            }
            released(engine);
        }
    }

    private static GraphDocument step(int remaining) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "self",
                                                "inheritEvolution",
                                                true,
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                STEP.type(),
                                                                "version",
                                                                STEP.version(),
                                                                "config",
                                                                Map.of(
                                                                        "remaining",
                                                                        remaining,
                                                                        "padding",
                                                                        "x".repeat(4096)))))))));
    }

    private static Stream<Arguments> limits() {
        return MODES.stream()
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(
                                                                        "mode",
                                                                        "operations",
                                                                        "nodes",
                                                                        "bytes")
                                                                .flatMap(
                                                                        kind ->
                                                                                Stream.of(
                                                                                                false,
                                                                                                true)
                                                                                        .map(
                                                                                                over ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        mode,
                                                                                                                        policy,
                                                                                                                        kind,
                                                                                                                        over)))));
    }

    @ParameterizedTest
    @MethodSource("limits")
    void recursivePlansUseOneCumulativeBudgetWithExactLimitAndOneOver(
            GraphEvolutionMode mode,
            GraphEvolutionRequest.FailurePolicy failurePolicy,
            String kind,
            boolean over)
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = new TaskRegistry();
        tasks.registerVersion(
                new TaskDescriptor(
                        STEP,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                configuration ->
                        context -> {
                            int remaining = configuration.require("remaining", Integer.class);
                            calls.incrementAndGet();
                            if (remaining == 0) {
                                context.setResult("answer", 42);
                                return;
                            }
                            context.requestGraphEvolution(
                                    new GraphEvolutionRequest(
                                                    "step." + remaining,
                                                    mode,
                                                    0,
                                                    step(remaining - 1),
                                                    Values.empty(),
                                                    null,
                                                    null,
                                                    merak.api.GraphEvolutionRequest.FailurePolicy
                                                            .FAIL_NODE,
                                                    null)
                                            .withFailurePolicy(failurePolicy));
                        });
        var limits = GraphEvolutionLimits.defaults().toBuilder();
        switch (kind) {
            case "mode" -> {
                if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                    limits.maxSegments(2).maxDepth(1);
                else limits.maxDepth(2);
            }
            case "operations" -> limits.maxOperationsPerRun(2);
            case "nodes" -> limits.maxNodesPerProposal(1).maxTotalNodes(2);
            case "bytes" ->
                    limits.maxDocumentBytes(step(0).documentBytes())
                            .maxTotalDocumentBytes(2 * step(0).documentBytes());
            default -> throw new AssertionError(kind);
        }
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(STEP)
                        .modes(Set.of(mode))
                        .allowNestedEvolution(true)
                        .limits(limits.build())
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "start",
                                List.of(),
                                policy,
                                tasks.bind(STEP, Values.of("remaining", over ? 3 : 2)))
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("continuation.limit", graph));
            var result = handle.await();
            var usage = sealed(handle);
            if (over) {
                assertTrue(result.isFailed());
                assertEquals(
                        GraphEvolutionException.Reason.LIMIT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            } else {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                    assertEquals(42, result.result().get("answer", Integer.class).get());
            }
            assertEquals(3, calls.get());
            assertEquals(2, usage.appliedOperations());
            assertEquals(2, usage.generatedNodes());
            assertEquals(
                    mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 2 : 0,
                    usage.continuationSegments());
            assertEquals(mode == GraphEvolutionMode.REWRITE_SELF ? 2 : 0, usage.selfRewrites());
            assertEquals(mode == GraphEvolutionMode.REWRITE_SELF ? 2 : 0, usage.deepestScope());
            assertEquals(3, usage.admittedNodes());
            assertEquals(3, usage.attemptRecords());
            released(engine);
        }
    }
}
