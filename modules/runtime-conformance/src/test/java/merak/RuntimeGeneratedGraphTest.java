package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeGeneratedGraphTest {
    private static final TaskReference CONSTANT = new TaskReference("generated.constant", "1");

    private static GraphDocument document(int count) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                java.util.stream.IntStream.range(0, count)
                                        .mapToObj(
                                                i ->
                                                        Map.of(
                                                                "id",
                                                                "runtime." + i,
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                CONSTANT.type(),
                                                                                "version",
                                                                                CONSTANT.version(),
                                                                                "config",
                                                                                Map.of(
                                                                                        "value",
                                                                                        i)))))
                                        .toList())));
    }

    private static GraphEvolutionPolicy policy(AtomicInteger childCalls) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        CONSTANT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            assertTrue(
                                                    Thread.currentThread()
                                                            .getName()
                                                            .startsWith(
                                                                    merak.RuntimeTestConfiguration
                                                                            .workerPrefix()));
                                            childCalls.incrementAndGet();
                                            context.setResult(
                                                    "answer",
                                                    config.require("value", Integer.class));
                                        });
        return GraphEvolutionPolicy.builder(tasks, "runtime.1")
                .allowTask(CONSTANT)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                .build();
    }

    private static MerakConfigurator single() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .queueCapacity(16)
                .maxMaterializedNodes(1)
                .build();
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.queuedCompilationCount() != 0
                || engine.runningCompilationCount() != 0) {
            assertTrue(System.nanoTime() < until, "Runtime resources did not return to zero");
            Thread.sleep(1);
        }
    }

    @Test
    void synchronousNodeProducesNewTopologyAndOriginalRunExecutesItBeforeTheSuccessor()
            throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls);
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            context.setResult("plannerResult", 7);
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.subgraph(
                                                            "generated",
                                                            document(
                                                                    context.parameters()
                                                                            .require(
                                                                                    "count",
                                                                                    Integer.class)),
                                                            Values.empty()));
                                        })
                        .node(
                                "after",
                                List.of("planner"),
                                () ->
                                        context -> {
                                            var result =
                                                    GraphEvolutionResult.from(
                                                            context.input("planner"));
                                            assertEquals("generated", result.operationId());
                                            assertEquals(
                                                    context.parameters()
                                                            .require("count", Integer.class),
                                                    result.outputs().size());
                                            context.setResult(
                                                    "answer",
                                                    result.result()
                                                            .require("answer", Integer.class));
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            for (int count : List.of(1, 3, 9)) {
                var handle =
                        engine.submit(
                                MerakJob.of("runtime.generated", graph)
                                        .withParameters(Values.of("count", count)));
                var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(count - 1, result.result().get("answer", Integer.class).get());
                assertEquals(7, result.result().get("plannerResult", Integer.class).get());
                assertEquals(count + 2, handle.nodeSnapshots().size());
                assertEquals(2, handle.plan().orElseThrow().nodes().size());
                assertTrue(
                        handle.nodeSnapshots().values().stream()
                                .allMatch(node -> node.state() == NodeState.SUCCEEDED));
                released(engine);
            }
            assertEquals(13, calls.get());
        }
    }

    @Test
    void asyncOutcomeAndStrategyUseTheSameGeneratedScopeProtocol() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls);
        for (boolean strategy : List.of(false, true)) {
            var graph =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy,
                                    strategy
                                            ? () ->
                                                    new MerakStrategyTask() {
                                                        @Override
                                                        public boolean preExecute(
                                                                MerakTaskContext context) {
                                                            return true;
                                                        }

                                                        @Override
                                                        public void postExecute(
                                                                MerakTaskContext context) {}

                                                        @Override
                                                        public void execute(
                                                                MerakTaskContext context) {
                                                            context.requestGraphEvolution(
                                                                    GraphEvolutionRequest.subgraph(
                                                                            "strategy",
                                                                            document(2),
                                                                            Values.empty()));
                                                        }
                                                    }
                                            : () ->
                                                    (AsyncTask)
                                                            context ->
                                                                    CompletableFuture
                                                                            .completedStage(
                                                                                    TaskOutcome
                                                                                            .evolving(
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    GraphEvolutionRequest
                                                                                                            .subgraph(
                                                                                                                    "async",
                                                                                                                    document(
                                                                                                                            2),
                                                                                                                    Values
                                                                                                                            .empty()))))
                            .node(
                                    "after",
                                    List.of("planner"),
                                    () ->
                                            context ->
                                                    context.setResult(
                                                            "answer",
                                                            GraphEvolutionResult.from(
                                                                            context.input(
                                                                                    "planner"))
                                                                    .result()
                                                                    .require(
                                                                            "answer",
                                                                            Integer.class)))
                            .build();
            try (var engine = MerakEngine.createAndStart(single())) {
                var result = engine.submit(MerakJob.of("entry", graph)).await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(1, result.result().get("answer", Integer.class).get());
                released(engine);
            }
        }
        assertEquals(4, calls.get());
    }

    @Test
    void postFailureAndForbiddenTaskNeverStartGeneratedFactoriesOrTheSuccessor() throws Exception {
        for (boolean postFailure : List.of(false, true)) {
            var calls = new AtomicInteger();
            var successor = new AtomicInteger();
            var policy = policy(calls);
            var graph =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy,
                                    () ->
                                            new Task() {
                                                @Override
                                                public void execute(MerakTaskContext context) {
                                                    var generated =
                                                            postFailure
                                                                    ? document(2)
                                                                    : GraphDocument.of(
                                                                            Values.copyOf(
                                                                                    Map.of(
                                                                                            "schemaVersion",
                                                                                            1,
                                                                                            "nodes",
                                                                                            List.of(
                                                                                                    Map
                                                                                                            .of(
                                                                                                                    "id",
                                                                                                                    "forbidden",
                                                                                                                    "tasks",
                                                                                                                    List
                                                                                                                            .of(
                                                                                                                                    Map
                                                                                                                                            .of(
                                                                                                                                                    "type",
                                                                                                                                                    "unknown",
                                                                                                                                                    "version",
                                                                                                                                                    "1")))))));
                                                    context.requestGraphEvolution(
                                                            GraphEvolutionRequest.subgraph(
                                                                    "refused",
                                                                    generated,
                                                                    Values.empty()));
                                                }

                                                @Override
                                                public void postExecute(MerakTaskContext context) {
                                                    if (postFailure)
                                                        throw new IllegalStateException(
                                                                "post failure");
                                                }
                                            })
                            .node(
                                    "after",
                                    List.of("planner"),
                                    () -> context -> successor.incrementAndGet())
                            .build();
            try (var engine = MerakEngine.createAndStart(single())) {
                var result = engine.submit(MerakJob.of("refused", graph)).await();
                assertTrue(result.isFailed());
                assertEquals(0, calls.get());
                assertEquals(0, successor.get());
                released(engine);
            }
        }
    }

    @Test
    void cancellationDoesNotPublishLateGeneratedResult() throws Exception {
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        CONSTANT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                context.onCancellation(
                                                        context::acknowledgeCancellation);
                                                entered.countDown();
                                                return pending;
                                            }
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "runtime.1")
                        .allowTask(CONSTANT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "cancel",
                                                                document(1),
                                                                Values.empty())))
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle =
                    engine.submit(
                            MerakJob.of("cancel.generated", graph)
                                    .withTimeout(Duration.ofSeconds(10)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(
                    MerakJobResult.Status.CANCELLED,
                    handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            pending.complete(TaskOutcome.result(Values.of("late", 42)));
            assertEquals(RunState.CANCELLED, handle.snapshot().orElseThrow().state());
            released(engine);
        }
    }

    @Test
    void generatedPlansCanRewriteThemselvesRecursivelyWithoutPredeclaredGraphTemplates()
            throws Exception {
        var planner = new TaskReference("generated.planner", "1");
        var tasks = new TaskRegistry();
        var calls = new AtomicInteger();
        tasks.registerVersion(
                new TaskDescriptor(
                        planner,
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
                            var doc =
                                    GraphDocument.of(
                                            Values.copyOf(
                                                    Map.of(
                                                            "schemaVersion",
                                                            1,
                                                            "nodes",
                                                            List.of(
                                                                    Map.of(
                                                                            "id",
                                                                            "self." + remaining,
                                                                            "inheritEvolution",
                                                                            true,
                                                                            "tasks",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "type",
                                                                                            planner
                                                                                                    .type(),
                                                                                            "version",
                                                                                            planner
                                                                                                    .version(),
                                                                                            "config",
                                                                                            Map.of(
                                                                                                    "remaining",
                                                                                                    remaining
                                                                                                            - 1))))))));
                            context.requestGraphEvolution(
                                    GraphEvolutionRequest.rewriteSelf(
                                            "rewrite." + remaining, doc, Values.empty()));
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "runtime.1")
                        .allowTask(planner)
                        .modes(Set.of(GraphEvolutionMode.REWRITE_SELF))
                        .allowNestedEvolution(true)
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "self",
                                List.of(),
                                policy,
                                tasks.bind(planner, Values.of("remaining", 3)))
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("rewrite", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(4, calls.get());
            assertEquals(4, handle.nodeSnapshots().size());
            var level = GraphEvolutionResult.from(result.outputs().get("self"));
            for (int remaining = 3; remaining > 1; remaining--)
                level =
                        GraphEvolutionResult.from(
                                merak.internal.ExpansionValues.fromDocument(
                                        level.outputs().get("self." + remaining).orElseThrow()));
            assertEquals(42, level.result().require("answer", Integer.class));
            released(engine);
        }
    }

    @Test
    void newGraphSegmentsTailContinueWithinTheOriginalRunAndBudget() throws Exception {
        var next = new TaskReference("segment", "1");
        var tasks = new TaskRegistry();
        var count = new AtomicInteger();
        tasks.registerVersion(
                new TaskDescriptor(
                        next,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                configuration ->
                        context -> {
                            int n = configuration.require("remaining", Integer.class);
                            count.incrementAndGet();
                            if (n == 0) {
                                context.setResult("answer", 42);
                                return;
                            }
                            var doc =
                                    GraphDocument.of(
                                            Values.copyOf(
                                                    Map.of(
                                                            "schemaVersion",
                                                            1,
                                                            "nodes",
                                                            List.of(
                                                                    Map.of(
                                                                            "id",
                                                                            "segment." + n,
                                                                            "inheritEvolution",
                                                                            true,
                                                                            "tasks",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "type",
                                                                                            next
                                                                                                    .type(),
                                                                                            "version",
                                                                                            next
                                                                                                    .version(),
                                                                                            "config",
                                                                                            Map.of(
                                                                                                    "remaining",
                                                                                                    n
                                                                                                            - 1))))))));
                            context.requestGraphEvolution(
                                    GraphEvolutionRequest.continueWith(
                                            "next." + n, doc, Values.empty()));
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "runtime.1")
                        .allowTask(next)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .allowNestedEvolution(true)
                        .limits(GraphEvolutionLimits.defaults().toBuilder().maxDepth(1).build())
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "start",
                                List.of(),
                                policy,
                                tasks.bind(next, Values.of("remaining", 32)))
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("segments", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(33, count.get());
            assertEquals(33, handle.nodeSnapshots().size());
            assertEquals(42, result.result().get("answer", Integer.class).get());
            released(engine);
        }
    }

    @Test
    void actualGeneratedChildFailurePropagatesWithoutRunningTheOriginalSuccessor()
            throws Exception {
        var ref = CONSTANT;
        var entered = new AtomicInteger();
        var after = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            entered.incrementAndGet();
                                            throw new IllegalStateException("child failed");
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "runtime.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "failure",
                                                                document(1),
                                                                Values.empty())))
                        .node("after", List.of("planner"), () -> context -> after.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var result = engine.submit(MerakJob.of("failure", graph)).await();
            assertTrue(result.isFailed());
            assertEquals("child failed", result.cause().getMessage());
            assertEquals(1, entered.get());
            assertEquals(0, after.get());
            released(engine);
        }
    }

    @Test
    void continuationCannotDiscardAnOriginalSuccessor() throws Exception {
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        CONSTANT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> calls.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "runtime.1")
                        .allowTask(CONSTANT)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.continueWith(
                                                                "bad",
                                                                document(1),
                                                                Values.empty())))
                        .node("after", List.of("planner"), () -> context -> calls.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var result = engine.submit(MerakJob.of("boundary", graph)).await();
            assertTrue(result.isFailed());
            assertInstanceOf(GraphEvolutionException.class, result.cause());
            assertEquals(0, calls.get());
            released(engine);
        }
    }
}
