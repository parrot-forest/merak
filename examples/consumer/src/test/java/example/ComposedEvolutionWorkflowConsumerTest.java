package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 运行时正文可以组合允许的流水线和宿主私有FanOut/Loop能力。 */
@Timeout(30)
class ComposedEvolutionWorkflowConsumerTest {
    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(mode -> Stream.of(2, 3).map(items -> Arguments.of(mode, items)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarRunsMixedTaskPipelinesAndPrivateNestedControlsFromEachRuntimeGraphMode(
            GraphEvolutionMode mode, int items) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var order = new CopyOnWriteArrayList<String>();
        var rounds = new AtomicInteger();
        var loops = new AtomicInteger();
        var collections = new AtomicInteger();
        var old = new AtomicInteger();
        var sync = new TaskReference("consumer.compose.sync", "1");
        var async = new TaskReference("consumer.compose.async", "1");
        var strategy = new TaskReference("consumer.compose.strategy", "1");
        var round = new TaskReference("consumer.compose.private.round", "1");
        var start = new TaskReference("consumer.compose.private.start", "1");
        var finish = new TaskReference("consumer.compose.private.finish", "1");
        var scatter = new TaskReference("consumer.compose.private.scatter", "1");
        var sum = new TaskReference("consumer.compose.private.sum", "1");
        var bundle = new TaskReference("consumer.compose.bundle", "1");
        var collect = new TaskReference("consumer.compose.collect", "1");
        var tasks = new TaskRegistry();
        tasks.registerVersion(
                pure(sync),
                ignored ->
                        context -> {
                            order.add("sync");
                            context.setOutput("base", 20);
                        });
        tasks.registerVersion(
                pure(async),
                ignored ->
                        (AsyncTask)
                                context -> {
                                    order.add("async");
                                    assertEquals(
                                            20, context.output().require("base", Integer.class));
                                    return CompletableFuture.completedStage(
                                            new TaskOutcome(
                                                    Values.of("base", 30),
                                                    Values.empty(),
                                                    java.util.Optional.empty(),
                                                    java.util.Optional.empty(),
                                                    java.util.Optional.empty(),
                                                    java.util.Optional.empty(),
                                                    java.util.Optional.empty()));
                                });
        tasks.registerVersion(
                pure(strategy),
                ignored ->
                        new MerakStrategyTask() {
                            @Override
                            public boolean preExecute(MerakTaskContext context) {
                                return true;
                            }

                            @Override
                            public void execute(MerakTaskContext context) {
                                order.add("strategy");
                                assertEquals(30, context.output().require("base", Integer.class));
                                context.setOutput("base", 40);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) {}
                        });
        tasks.registerVersion(
                pure(round),
                ignored ->
                        (AsyncTask)
                                context -> {
                                    rounds.incrementAndGet();
                                    int n = context.parameters().require("n", Integer.class) + 1;
                                    int base = context.parameters().require("base", Integer.class);
                                    assertEquals(n, context.attemptIdentity().node().iteration());
                                    var carry = Values.copyOf(Map.of("n", n, "base", base));
                                    return CompletableFuture.completedStage(
                                            TaskOutcome.result(
                                                    (n == 2
                                                                    ? LoopStep.finish(
                                                                            carry,
                                                                            Values.of(
                                                                                    "answer",
                                                                                    base + n))
                                                                    : LoopStep.next(carry))
                                                            .toValues()));
                                });
        tasks.registerVersion(
                pure(start),
                ignored ->
                        context -> {
                            loops.incrementAndGet();
                            context.requestLoop(
                                    new LoopRequest(
                                            "rounds",
                                            Values.copyOf(
                                                    Map.of(
                                                            "n",
                                                            0,
                                                            "base",
                                                            context.parameters()
                                                                    .require(
                                                                            "base",
                                                                            Integer.class))),
                                            java.util.Optional.empty()));
                        });
        tasks.registerVersion(
                pure(finish),
                ignored ->
                        context -> {
                            var result = LoopResult.from(context.input("loop"));
                            assertEquals(2, result.iterations());
                            collections.incrementAndGet();
                            context.setResult(
                                    "answer", result.output().require("answer", Integer.class));
                        });
        var loopBody =
                ActorAgentGraph.builder()
                        .node("round", List.of(), tasks.bind(round, Values.empty()))
                        .build();
        var privateBody =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", loopBody, LoopLimits.defaults()),
                                tasks.bind(start, Values.empty()))
                        .node("finish", List.of("loop"), tasks.bind(finish, Values.empty()))
                        .build();
        var children =
                new FanOutDefinition(
                        "private.items",
                        privateBody,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        tasks.registerVersion(
                pure(scatter),
                ignored ->
                        context -> {
                            var requested = new ArrayList<FanOutItem>();
                            for (int index = 0;
                                    index < context.parameters().require("items", Integer.class);
                                    index++)
                                requested.add(
                                        new FanOutItem(
                                                "item." + index,
                                                Values.of(
                                                        "base",
                                                        context.parameters()
                                                                .require("base", Integer.class))));
                            context.requestFanOut(new FanOutRequest(children.name(), requested));
                        });
        tasks.registerVersion(
                pure(sum),
                ignored ->
                        context -> {
                            var result = FanOutResult.from(context.input("scatter"));
                            assertEquals(items, result.items().size());
                            assertEquals(0, result.failedChildren());
                            context.setResult(
                                    "answer",
                                    result.items().stream()
                                            .mapToInt(
                                                    item ->
                                                            item.result()
                                                                    .require(
                                                                            "answer",
                                                                            Integer.class))
                                            .sum());
                        });
        var capabilityBody =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter", List.of(), children, tasks.bind(scatter, Values.empty()))
                        .node("sum", List.of("scatter"), tasks.bind(sum, Values.empty()))
                        .output(
                                "answer",
                                ValueBinding.required(ValueReference.result("sum", "answer")))
                        .build();
        var composition =
                new FanOutDefinition(
                        "private.bundle",
                        capabilityBody,
                        new FanOutLimits(1, 100, 8, 1, 1048576, 1048576),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        tasks.registerComposedVersion(
                pure(bundle),
                composition,
                ignored ->
                        context -> {
                            order.add("bundle");
                            assertEquals(40, context.output().require("base", Integer.class));
                            context.requestFanOut(
                                    new FanOutRequest(
                                            composition.name(),
                                            List.of(
                                                    new FanOutItem(
                                                            "bundle",
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "base",
                                                                            context.output()
                                                                                    .require(
                                                                                            "base",
                                                                                            Integer
                                                                                                    .class),
                                                                            "items",
                                                                            context.parameters()
                                                                                    .require(
                                                                                            "items",
                                                                                            Integer
                                                                                                    .class)))))));
                        });
        String mixed = mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "mixed";
        tasks.registerVersion(
                pure(collect),
                ignored ->
                        context -> {
                            context.setResult(
                                    "answer",
                                    context.input(mixed).require("answer", Integer.class));
                        });
        var pipeline =
                List.of(sync, async, strategy, bundle).stream()
                        .map(
                                reference ->
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))
                        .toList();
        var mixedNode =
                Values.copyOf(
                        Map.of(
                                "id",
                                mixed,
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                pipeline));
        var collectNode =
                Values.copyOf(
                        Map.of(
                                "id",
                                "collect",
                                "dependsOn",
                                List.of(mixed),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                collect.type(),
                                                "version",
                                                collect.version()))));
        GraphEvolutionRequest request;
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            request =
                    GraphEvolutionRequest.patch(
                            "compose",
                            0,
                            GraphPatch.builder()
                                    .replaceNode(mixedNode)
                                    .addNode(collectNode)
                                    .addEdge("collect", "done")
                                    .build());
        else
            request =
                    new GraphEvolutionRequest(
                            "compose",
                            mode,
                            0,
                            GraphDocument.of(
                                    Values.copyOf(
                                            Map.of(
                                                    "schemaVersion",
                                                    1,
                                                    "nodes",
                                                    List.of(
                                                            mixedNode.asMap(),
                                                            collectNode.asMap())))),
                            Values.of("items", items),
                            null,
                            null,
                            merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                            null);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.compose.handlers")
                        .allowTask(sync)
                        .allowTask(async)
                        .allowTask(strategy)
                        .allowTask(bundle)
                        .allowTask(collect)
                        .modes(Set.of(mode))
                        .build();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node("future", List.of("planner"), () -> context -> old.incrementAndGet());
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "done",
                    List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                    () ->
                            context ->
                                    context.setResult(
                                            "answer",
                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                    ? context.inheritedResult()
                                                            .require("answer", Integer.class)
                                                    : GraphEvolutionResult.from(
                                                                    context.input("planner"))
                                                            .result()
                                                            .require("answer", Integer.class)));
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("runtime.composed", builder.build())
                                    .withParameters(Values.of("items", items)));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(items * 42, result.result().get("answer", Integer.class).get());
            assertEquals(List.of("sync", "async", "strategy", "bundle"), order);
            assertEquals(items * 2, rounds.get());
            assertEquals(items, loops.get());
            assertEquals(items, collections.get());
            assertEquals(0, old.get());
            var scope =
                    handle.topologySnapshots().entrySet().stream()
                            .filter(entry -> entry.getValue().active().containsKey(mixed))
                            .findFirst()
                            .orElseThrow()
                            .getKey();
            var node = handle.effectivePlan(scope).orElseThrow().nodes().get(mixed);
            assertNotNull(node);
            assertEquals(4, node.pipelineSize());
            assertEquals(
                    List.of(sync.type(), async.type(), strategy.type(), bundle.type()),
                    node.taskBindings().stream().map(GraphPlan.TaskPlan::type).toList());
            assertTrue(node.fanOuts().containsKey(composition.name()));
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.activeJobCount() != 0
                                || engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().retainedAttemptRecords() != 0)
                            Thread.sleep(2);
                    });
        }
    }
}
