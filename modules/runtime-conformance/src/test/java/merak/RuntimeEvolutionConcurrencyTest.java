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
class RuntimeEvolutionConcurrencyTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    @Test
    void disjointHeldPatchesWithTheSameExpectedRevisionHaveExactlyOneWinner() throws Exception {
        for (int repetition = 0; repetition < 6; repetition++) {
            var ready = new AtomicInteger();
            var start = new CompletableFuture<Void>();
            var generated = new AtomicInteger();
            var original = new AtomicInteger();
            var tasks =
                    new TaskRegistry()
                            .registerVersion(
                                    new TaskDescriptor(
                                            UNIT,
                                            ConfigurationSchema.anyObject(),
                                            TaskDescriptor.Effect.PURE,
                                            TaskDescriptor.Recovery.REPLAY_SAFE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    ignored -> context -> generated.incrementAndGet());
            var policy =
                    GraphEvolutionPolicy.builder(tasks, "host.1")
                            .allowTask(UNIT)
                            .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                            .build();
            var builder = ActorAgentGraph.builder();
            var after = List.of("first.observer", "second.observer");
            for (String name : List.of("first", "second")) {
                var target = name + ".future";
                builder.node(target, after, () -> context -> original.incrementAndGet())
                        .evolvingNode(
                                name,
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        context.evolution()
                                                                .prepareEvolution(
                                                                        PrepareEvolutionRequest
                                                                                .region(0, name))
                                                                .thenCompose(
                                                                        prepared -> {
                                                                            if (ready
                                                                                            .incrementAndGet()
                                                                                    == 2)
                                                                                start.complete(
                                                                                        null);
                                                                            return start.thenApply(
                                                                                    ignored ->
                                                                                            TaskOutcome
                                                                                                    .evolving(
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            GraphEvolutionRequest
                                                                                                                    .patch(
                                                                                                                            name,
                                                                                                                            prepared,
                                                                                                                            GraphPatch
                                                                                                                                    .builder()
                                                                                                                                    .replaceNode(
                                                                                                                                            Values
                                                                                                                                                    .copyOf(
                                                                                                                                                            Map
                                                                                                                                                                    .of(
                                                                                                                                                                            "id",
                                                                                                                                                                            target,
                                                                                                                                                                            "dependsOn",
                                                                                                                                                                            after,
                                                                                                                                                                            "tasks",
                                                                                                                                                                            List
                                                                                                                                                                                    .of(
                                                                                                                                                                                            Map
                                                                                                                                                                                                    .of(
                                                                                                                                                                                                            "type",
                                                                                                                                                                                                            "unit",
                                                                                                                                                                                                            "version",
                                                                                                                                                                                                            "1")))))
                                                                                                                                    .build())));
                                                                        }))
                        .controlledNode(
                                name + ".observer",
                                List.of(name),
                                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of(name)),
                                () ->
                                        context ->
                                                context.setResult(
                                                        name,
                                                        context.inputOutcomes()
                                                                .get(name)
                                                                .state()
                                                                .name()))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        name, name, Set.of(target), Duration.ofSeconds(10)));
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(2)
                                    .maxMaterializedNodes(4)
                                    .build())) {
                var handle = engine.submit(MerakJob.of("held.cas", builder.build()));
                var result = await(handle.completion());
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        Set.of("SUCCEEDED", "FAILED"),
                        Set.of(
                                result.result().get("first", String.class).get(),
                                result.result().get("second", String.class).get()));
                assertEquals(1, generated.get());
                assertEquals(1, original.get());
                var topology = handle.topologySnapshots().get("/");
                assertEquals(1, topology.revision());
                assertEquals(1, topology.retired().size());
                assertTrue(topology.holds().isEmpty());
                assertTrue(topology.barriers().isEmpty());
                assertEquals(
                        1,
                        topology.active().get("first.future").node().identity().generation()
                                + topology.active()
                                        .get("second.future")
                                        .node()
                                        .identity()
                                        .generation());
            }
        }
    }

    private record Child(ActorAgentGraph graph, AtomicInteger oldCalls, AtomicInteger newCalls) {}

    private static Child child(boolean loop) {
        return child(loop, 64);
    }

    private static Child child(boolean loop, int holdTotal) {
        var old = new AtomicInteger();
        var fresh = new AtomicInteger();
        var planner = new TaskReference("planner", "1");
        var after = new TaskReference("after", "1");
        var patch =
                GraphPatch.builder()
                        .replaceRegion(
                                Set.of("draft"),
                                List.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "generated",
                                                        "dependsOn",
                                                        List.of("planner"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        "unit",
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of("value", 42)))))),
                                Map.of("after", Values.of("dependsOn", List.of("generated"))))
                        .build();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration ->
                                        context -> {
                                            int value =
                                                    configuration.require("value", Integer.class);
                                            if (value == 7) old.incrementAndGet();
                                            else fresh.incrementAndGet();
                                            context.setOutput("value", value);
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        planner,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context ->
                                                        context.evolution()
                                                                .prepareEvolution(
                                                                        PrepareEvolutionRequest
                                                                                .region(
                                                                                        0,
                                                                                        "future"))
                                                                .thenApply(
                                                                        prepared ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "plan",
                                                                                                                prepared,
                                                                                                                patch))))
                        .registerVersion(
                                new TaskDescriptor(
                                        after,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            int answer =
                                                    context.input("generated")
                                                            .require("value", Integer.class);
                                            if (!loop) context.setResult("answer", answer);
                                            else {
                                                int iteration =
                                                        context.parameters()
                                                                .require("round", Integer.class);
                                                var next = Values.of("round", iteration + 1);
                                                var step =
                                                        iteration == 2
                                                                ? LoopStep.finish(
                                                                        next,
                                                                        Values.of("answer", answer))
                                                                : LoopStep.next(next);
                                                step.toValues().asMap().forEach(context::setResult);
                                            }
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .holdLimits(
                                new GraphEvolutionHoldLimits(
                                        Math.min(8, holdTotal),
                                        holdTotal,
                                        1000,
                                        Duration.ofMinutes(1)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("draft", List.of(), tasks.bind(UNIT, Values.of("value", 7)))
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()))
                        .node("after", List.of("draft"), tasks.bind(after, Values.empty()))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "future",
                                        "planner",
                                        Set.of("draft", "after"),
                                        Duration.ofSeconds(10)))
                        .build();
        return new Child(graph, old, fresh);
    }

    @Test
    void parallelFanOutChildrenUseSeparateSameNamedRegionsAndOperationKeys() throws Exception {
        var child = child(false);
        var definition =
                new FanOutDefinition(
                        "children",
                        child.graph(),
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition,
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty()),
                                                                        new FanOutItem(
                                                                                "two",
                                                                                Values.empty())))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            var handle = engine.submit(MerakJob.of("held.fanout", graph));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var rows = FanOutResult.from(result.outputs().get("scatter")).items();
            assertEquals(2, rows.size());
            for (var row : rows) assertEquals(42, row.result().require("answer", Integer.class));
            assertEquals(0, child.oldCalls().get());
            assertEquals(2, child.newCalls().get());
            assertRevisions(handle, 2);
        }
    }

    @Test
    void loopIterationsInstallNewEntryBarriersAndApplyOnePatchPerIteration() throws Exception {
        var child = child(true);
        var definition = new LoopDefinition("rounds", child.graph(), LoopLimits.defaults());
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                definition,
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("round", 0),
                                                                java.util.Optional.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("held.loop", graph));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    LoopResult.from(result.outputs().get("loop"))
                            .output()
                            .require("answer", Integer.class));
            assertEquals(0, child.oldCalls().get());
            assertEquals(3, child.newCalls().get());
            assertRevisions(handle, 3);
        }
    }

    @Test
    void cumulativeBarrierLimitInALaterLoopIterationReturnsTheAdmissionFailure() throws Exception {
        var child = child(true, 2);
        var definition = new LoopDefinition("rounds", child.graph(), LoopLimits.defaults());
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                definition,
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("round", 0),
                                                                java.util.Optional.empty())))
                        .build();
        assertQuotaFailure(graph, child, 2);
    }

    @Test
    void cumulativeBarrierLimitInALaterSequentialFanOutChildReturnsTheAdmissionFailure()
            throws Exception {
        var child = child(false, 1);
        var definition =
                new FanOutDefinition(
                        "children",
                        child.graph(),
                        new FanOutLimits(4, 100, 8, 1, 1048576, 1048576),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                definition,
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "children",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty()),
                                                                        new FanOutItem(
                                                                                "two",
                                                                                Values.empty())))))
                        .build();
        assertQuotaFailure(graph, child, 1);
    }

    private static void assertQuotaFailure(ActorAgentGraph graph, Child child, int completed)
            throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("held.child.quota", graph));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.LIMIT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, child.oldCalls().get());
            assertEquals(completed, child.newCalls().get());
            for (var topology : handle.topologySnapshots().values()) {
                assertTrue(topology.holds().isEmpty());
                assertTrue(topology.barriers().isEmpty());
            }
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (engine.activeJobCount() != 0
                    || engine.resourceStatistics().reservedNodeCells() != 0
                    || engine.resourceStatistics().admittedNodes() != 0) {
                assertTrue(System.nanoTime() < until);
                Thread.sleep(1);
            }
        }
    }

    private static void assertRevisions(JobHandle handle, long children) {
        var topologies = handle.topologySnapshots();
        assertEquals(children + 1, topologies.size());
        assertEquals(0, topologies.get("/").revision());
        assertEquals(
                children,
                topologies.values().stream().filter(scope -> scope.revision() == 1).count());
        for (var topology : topologies.values()) {
            assertTrue(topology.holds().isEmpty());
            assertTrue(topology.barriers().isEmpty());
        }
    }
}
