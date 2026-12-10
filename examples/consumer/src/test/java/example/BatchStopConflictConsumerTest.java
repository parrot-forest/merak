package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class BatchStopConflictConsumerTest {
    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void installedJarPreservesRevisionConflictWhenTheLastSdkStopProofArrives(
            boolean write, boolean nested) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var old = new TaskReference("consumer.batch.old", "1");
        var fresh = new TaskReference("consumer.batch.fresh", "1");
        var entered = new CountDownLatch(2);
        var cancelled = new CountDownLatch(2);
        var controls = new ConcurrentHashMap<String, AsyncTaskControl>();
        var stages = new CopyOnWriteArrayList<CompletableFuture<TaskOutcome>>();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var begin = new CompletableFuture<Void>();
        var other = new CompletableFuture<TaskOutcome>();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    oldCalls.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                var stage = new CompletableFuture<TaskOutcome>();
                                                stages.add(stage);
                                                controls.put(context.nodeId(), context.control());
                                                context.onCancellation(cancelled::countDown);
                                                entered.countDown();
                                                return stage;
                                            };
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        fresh,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    newCalls.incrementAndGet();
                                    return context -> fail("Rejected patch created a replacement");
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.batch.handlers")
                        .allowTask(fresh)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var replacement = GraphPatch.builder();
        for (String id : List.of("left", "right"))
            replacement.replaceNode(
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    id,
                                    "dependsOn",
                                    List.of("planner"),
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    fresh.type(),
                                                    "version",
                                                    fresh.version())))));
        var fixture =
                ActorAgentGraph.builder()
                        .node("left", List.of(), tasks.bind(old, Values.empty()))
                        .node("right", List.of(), tasks.bind(old, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return begin.thenCompose(
                                                                    ignored ->
                                                                            context.evolution()
                                                                                    .prepareEvolution(
                                                                                            PrepareEvolutionRequest
                                                                                                    .stopping(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "left",
                                                                                                                            "right"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            10))))
                                                            .thenApply(
                                                                    hold ->
                                                                            TaskOutcome.evolving(
                                                                                    Values.empty(),
                                                                                    Values.empty(),
                                                                                    GraphEvolutionRequest
                                                                                            .patch(
                                                                                                    "replace",
                                                                                                    hold,
                                                                                                    replacement
                                                                                                            .build())));
                                                })
                        .evolvingNode(
                                "other", List.of(), policy, () -> (AsyncTask) context -> other)
                        .build();
        var graph =
                nested
                        ? ActorAgentGraph.builder()
                                .fanOutNode(
                                        "outer",
                                        List.of(),
                                        new FanOutDefinition(
                                                "scope",
                                                fixture,
                                                FanOutLimits.defaults(),
                                                FanOutDefinition.FailurePolicy.FAIL_FAST,
                                                merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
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
                                .build()
                        : fixture;
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(4)
                                .maxMaterializedNodes(5)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("consumer.batch.conflict", graph));
                assertTrue(entered.await(6, TimeUnit.SECONDS));
                var channel = access.get(6, TimeUnit.SECONDS);
                var before = channel.snapshot().toCompletableFuture().get(6, TimeUnit.SECONDS);
                begin.complete(null);
                assertTrue(cancelled.await(6, TimeUnit.SECONDS));
                assertTrue(controls.get("left").acknowledgeCancellation());
                var stopping = channel.snapshot().toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertEquals(
                        PreparedEvolution.StopPhase.STOPPING,
                        stopping.holds().values().iterator().next().stopPhase());
                assertEquals(0, newCalls.get());
                var added =
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "extra",
                                        "dependsOn",
                                        List.of("planner", "other"),
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type",
                                                        fresh.type(),
                                                        "version",
                                                        fresh.version()))));
                other.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch(
                                        "other", 0, GraphPatch.builder().addNode(added).build())));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            while (handle.topologySnapshots().get(before.path()).revision() != 1)
                                Thread.sleep(1);
                        });
                assertTrue(controls.get("right").acknowledgeCancellation());
                var result = handle.completion().toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals(
                        GraphEvolutionException.Reason.REVISION_CONFLICT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                var after = handle.topologySnapshots().get(before.path());
                assertEquals(1, after.revision());
                assertTrue(after.active().containsKey("extra"));
                assertTrue(after.retired().isEmpty());
                for (String id : List.of("left", "right")) {
                    assertEquals(
                            before.active().get(id).instanceId(),
                            after.active().get(id).instanceId());
                    assertEquals(0, after.active().get(id).node().identity().generation());
                }
                stages.forEach(stage -> stage.complete(TaskOutcome.result(Values.of("late", -1))));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(6),
                        () -> {
                            while (engine.activeJobCount() != 0
                                    || engine.runningTaskCount() != 0
                                    || engine.resourceStatistics().admittedNodes() != 0
                                    || engine.resourceStatistics().reservedNodeCells() != 0)
                                Thread.sleep(1);
                        });
                assertEquals(2, oldCalls.get());
                assertEquals(0, newCalls.get());
                assertTrue(after.holds().isEmpty());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        0, handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes());
            } finally {
                controls.values().forEach(AsyncTaskControl::acknowledgeCancellation);
                stages.forEach(stage -> stage.complete(TaskOutcome.empty()));
                begin.complete(null);
                other.complete(TaskOutcome.empty());
            }
        }
    }
}
