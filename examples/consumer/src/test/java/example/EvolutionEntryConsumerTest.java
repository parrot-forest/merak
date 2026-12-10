package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class EvolutionEntryConsumerTest {
    private static final TaskReference UNIT = new TaskReference("consumer.entry.unit", "1");

    private static Stream<Arguments> cases() {
        return Stream.of("sync", "async", "strategy")
                .flatMap(
                        entry ->
                                Arrays.stream(GraphEvolutionMode.values())
                                        .map(mode -> Arguments.of(entry, mode)));
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, int count) {
        var nodes = new ArrayList<Object>();
        var patch = GraphPatch.builder();
        for (int index = 0; index < count; index++) {
            String id =
                    mode == GraphEvolutionMode.PATCH_SCOPE && index == 0
                            ? "future"
                            : "fresh." + index;
            List<String> dependencies =
                    index == 0
                            ? mode == GraphEvolutionMode.PATCH_SCOPE
                                    ? List.of("planner")
                                    : List.of()
                            : List.of(
                                    mode == GraphEvolutionMode.PATCH_SCOPE && index == 1
                                            ? "future"
                                            : "fresh." + (index - 1));
            var node =
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    id,
                                    "dependsOn",
                                    dependencies,
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    UNIT.type(),
                                                    "version",
                                                    UNIT.version(),
                                                    "config",
                                                    Map.of("answer", index + 1)))));
            nodes.add(node.asMap());
            if (index == 0) patch.replaceNode(node);
            else patch.addNode(node);
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            if (count > 1) patch.addEdge("fresh." + (count - 1), "done");
            return GraphEvolutionRequest.patch("entry.plan", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "entry.plan",
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarExecutesEveryGraphModeFromEachOriginalControlEntry(
            String entry, GraphEvolutionMode mode) throws Exception {
        assertTrue(
                GraphEvolutionRequest.class
                        .getResource("GraphEvolutionRequest.class")
                        .toString()
                        .startsWith("jar:"));
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        for (int count : List.of(1, 3, 9)) {
            var children = new AtomicInteger();
            var posts = new AtomicInteger();
            var old = new AtomicInteger();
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
                                        assertEquals(
                                                1,
                                                posts.get(),
                                                "Generated factories cannot precede the source lifecycle completion");
                                        children.incrementAndGet();
                                        return context ->
                                                context.setResult(
                                                        "answer",
                                                        configuration.require(
                                                                "answer", Integer.class));
                                    });
            var policy =
                    GraphEvolutionPolicy.builder(tasks, "handlers.1")
                            .allowTask(UNIT)
                            .modes(Set.of(mode))
                            .build();
            var proposal = plan(mode, count);
            var graph = ActorAgentGraph.builder();
            switch (entry) {
                case "sync" ->
                        graph.evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestGraphEvolution(proposal);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
                case "async" ->
                        graph.evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                return CompletableFuture.completedStage(
                                                        TaskOutcome.evolving(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                proposal));
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
                case "strategy" ->
                        graph.evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestGraphEvolution(proposal);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                posts.incrementAndGet();
                                            }
                                        });
                default -> throw new IllegalArgumentException(entry);
            }
            if (mode == GraphEvolutionMode.PATCH_SCOPE)
                graph.node("future", List.of("planner"), () -> context -> old.incrementAndGet());
            if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                graph.node(
                        "done",
                        List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                        () ->
                                context -> {
                                    int answer =
                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                    ? context.inheritedResult()
                                                            .require("answer", Integer.class)
                                                    : GraphEvolutionResult.from(
                                                                    context.input("planner"))
                                                            .result()
                                                            .require("answer", Integer.class);
                                    context.setResult("answer", answer);
                                });
            try (var engine =
                    MerakEngine.createAndStart(
                            MerakConfigurator.builder()
                                    .workerThreads(1)
                                    .maxMaterializedNodes(1)
                                    .queueCapacity(16)
                                    .build())) {
                var handle = engine.submit(MerakJob.of("consumer.entry", graph.build()));
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(count, result.result().get("answer", Integer.class).get());
                assertEquals(count, children.get());
                assertEquals(1, posts.get());
                assertEquals(0, old.get());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertTimeoutPreemptively(
                        java.time.Duration.ofSeconds(5),
                        () -> {
                            while (engine.activeJobCount() != 0
                                    || engine.resourceStatistics().admittedNodes() != 0
                                    || engine.resourceStatistics().reservedNodeCells() != 0)
                                Thread.sleep(1);
                        });
            }
        }
    }
}
