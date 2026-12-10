package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeGraphPatchTest {
    private static final TaskReference UNIT = new TaskReference("patch.task", "1");

    private static GraphEvolutionPolicy policy(AtomicInteger calls) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setOutput(
                                                    "x", config.require("value", Integer.class));
                                            context.setResult(
                                                    "value",
                                                    config.require("value", Integer.class));
                                        });
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static Values node(String id, List<String> deps, int value) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        deps,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        UNIT.type(),
                                        "version",
                                        "1",
                                        "config",
                                        Map.of("value", value)))));
    }

    private static MerakConfigurator single() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .maxMaterializedNodes(1)
                .queueCapacity(16)
                .build();
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.runningCompilationCount() != 0) {
            assertTrue(System.nanoTime() < until, "Patch resources were not released");
            Thread.sleep(1);
        }
    }

    @Test
    void plannerReplacesFutureRegionAndOriginalAnonymousDeliverConsumesNewBinding()
            throws Exception {
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var patch =
                GraphPatch.builder()
                        .replaceRegion(
                                Set.of("draft"),
                                List.of(
                                        node("verify", List.of("planner"), 11),
                                        node("compose", List.of("verify"), 42)),
                                Map.of(
                                        "deliver",
                                        Values.copyOf(
                                                Map.of(
                                                        "dependsOn",
                                                        List.of("compose"),
                                                        "inputBindings",
                                                        Map.of(
                                                                "answer",
                                                                Map.of(
                                                                        "from", "output", "node",
                                                                        "compose", "key", "x"))))))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(calls),
                                () ->
                                        context -> {
                                            context.setResult("planned", 7);
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            "replace", 0, patch));
                                        })
                        .node(
                                "draft",
                                List.of("planner"),
                                () -> context -> oldCalls.incrementAndGet())
                        .node(
                                "deliver",
                                List.of("draft"),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    Set.of("compose"), context.inputs().keySet());
                                            context.setResult(
                                                    "answer",
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("patch.region", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(7, result.result().get("planned", Integer.class).get());
            assertEquals(2, calls.get());
            assertEquals(0, oldCalls.get());
            assertEquals(
                    Set.of("planner", "verify", "compose", "deliver"), result.outputs().keySet());
            assertEquals(1, handle.topologySnapshots().get("/").revision());
            assertEquals(2, handle.topologySnapshots().get("/").retired().size());
            assertEquals(4, handle.effectivePlan("/").orElseThrow().nodes().size());
            assertSame(graph.plan(), handle.plan().orElseThrow());
            assertEquals(3, graph.nodes().size());
            released(engine);
        }
    }

    @Test
    void asyncPlannerUsesTheSameAtomicPatchProtocolAndOnlyRunsReplacement() throws Exception {
        var calls = new AtomicInteger();
        var old = new AtomicInteger();
        var patch =
                GraphPatch.builder().replaceNode(node("future", List.of("planner"), 42)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(calls),
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.completedStage(
                                                                TaskOutcome.evolving(
                                                                        Values.empty(),
                                                                        Values.empty(),
                                                                        GraphEvolutionRequest.patch(
                                                                                "async", 0,
                                                                                patch))))
                        .node("future", List.of("planner"), () -> context -> old.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var result = engine.submit(MerakJob.of("async.patch", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertEquals(0, old.get());
            assertEquals(42, result.result().get("value", Integer.class).get());
            released(engine);
        }
    }

    @Test
    void invalidCycleUnknownTaskAndStaleRevisionNeverInstallPartialTopology() throws Exception {
        for (int mode = 0; mode < 3; mode++) {
            var calls = new AtomicInteger();
            var old = new AtomicInteger();
            var patch =
                    mode == 0
                            ? GraphPatch.builder().addEdge("future", "planner").build()
                            : mode == 1
                                    ? GraphPatch.builder()
                                            .replaceNode(
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "id",
                                                                    "future",
                                                                    "tasks",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "type",
                                                                                    "forbidden",
                                                                                    "version",
                                                                                    "1")))))
                                            .build()
                                    : GraphPatch.builder()
                                            .replaceNode(node("future", List.of("planner"), 42))
                                            .build();
            long expected = mode == 2 ? 1 : 0;
            var graph =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy(calls),
                                    () ->
                                            context ->
                                                    context.requestGraphEvolution(
                                                            GraphEvolutionRequest.patch(
                                                                    "invalid", expected, patch)))
                            .node(
                                    "future",
                                    List.of("planner"),
                                    () -> context -> old.incrementAndGet())
                            .build();
            try (var engine = MerakEngine.createAndStart(single())) {
                var handle = engine.submit(MerakJob.of("invalid.patch", graph));
                var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                assertInstanceOf(GraphEvolutionException.class, result.cause());
                assertEquals(0, calls.get());
                assertEquals(0, old.get());
                assertEquals(0, handle.topologySnapshots().get("/").revision());
                assertTrue(handle.topologySnapshots().get("/").retired().isEmpty());
                assertEquals(2, handle.plan().orElseThrow().nodes().size());
                released(engine);
            }
        }
    }

    @Test
    void postFailureDoesNotAdmitThePatch() throws Exception {
        var calls = new AtomicInteger();
        var patch =
                GraphPatch.builder().replaceNode(node("future", List.of("planner"), 42)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(calls),
                                () ->
                                        new Task() {
                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "post", 0, patch));
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                throw new IllegalStateException("post");
                                            }
                                        })
                        .node(
                                "future",
                                List.of("planner"),
                                () -> context -> calls.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("post.patch", graph));
            assertTrue(
                    handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS).isFailed());
            assertEquals(0, calls.get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            released(engine);
        }
    }

    @Test
    void activeIndependentSiblingKeepsItsAttemptAndCompletionAfterThePatch() throws Exception {
        var entered = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var planner = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var patch =
                GraphPatch.builder()
                        .replaceNode(node("future", List.of("planner", "other"), 42))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(calls),
                                () -> (AsyncTask) context -> planner)
                        .node(
                                "other",
                                List.of(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return pending;
                                                })
                        .node(
                                "future",
                                List.of("planner", "other"),
                                () -> context -> fail("Old future executed"))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .queueCapacity(16)
                                .build())) {
            var handle = engine.submit(MerakJob.of("sibling.patch", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var identity =
                    handle.nodeSnapshots().get("other").latestAttempt().orElseThrow().identity();
            planner.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("sibling", 0, patch)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.topologySnapshots().get("/").revision() != 1) {
                assertTrue(System.nanoTime() < until);
                Thread.sleep(1);
            }
            pending.complete(TaskOutcome.result(Values.of("other", 7)));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    identity,
                    handle.nodeSnapshots().get("other").latestAttempt().orElseThrow().identity());
            assertEquals(1, calls.get());
            assertEquals(7, result.result().get("other", Integer.class).get());
            released(engine);
        }
    }

    @Test
    void sequentialPlannersAdvanceTopologyAndTheReplacedNodeGenerationTwice() throws Exception {
        var calls = new AtomicInteger();
        var policy = policy(calls);
        var first = GraphPatch.builder().replaceNode(node("future", List.of("second"), 11)).build();
        var second =
                GraphPatch.builder().replaceNode(node("future", List.of("second"), 42)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "first", 0, first)))
                        .evolvingNode(
                                "second",
                                List.of("first"),
                                policy,
                                () ->
                                        context -> {
                                            assertEquals(
                                                    1L,
                                                    GraphEvolutionResult.from(
                                                                    context.input("first"))
                                                            .result()
                                                            .require(
                                                                    "topologyRevision",
                                                                    Long.class));
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            "second", 1, second));
                                        })
                        .node(
                                "future",
                                List.of("second"),
                                () -> context -> fail("Original future executed"))
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("sequential.patch", graph));
            var result = handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("value", Integer.class).get());
            assertEquals(1, calls.get());
            var topology = handle.topologySnapshots().get("/");
            assertEquals(2, topology.revision());
            assertEquals(2, topology.active().get("future").node().identity().generation());
            assertEquals(
                    Set.of(0L, 1L),
                    topology.retired().values().stream()
                            .map(value -> value.node().identity().generation())
                            .collect(java.util.stream.Collectors.toSet()));
            released(engine);
        }
    }

    @Test
    void missingRequiredParameterIsRejectedBeforeInstallingThePatch() throws Exception {
        var calls = new AtomicInteger();
        var definition = new LinkedHashMap<>(node("future", List.of("source"), 42).asMap());
        definition.put(
                "inputBindings", Map.of("required", Map.of("from", "parameter", "key", "absent")));
        var patch = GraphPatch.builder().replaceNode(Values.copyOf(definition)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy(calls),
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "missing", 0, patch)))
                        .node("future", List.of("source"), () -> context -> fail())
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("missing.patch", graph));
            assertTrue(
                    handle.completion().toCompletableFuture().get(10, TimeUnit.SECONDS).isFailed());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            assertEquals(0, calls.get());
            released(engine);
        }
    }

    private record RetentionProbe(
            JobHandle handle, ScopeTopologySnapshot snapshot, WeakReference<Object> payload) {}

    @Test
    void completedTopologyAndRetiredInstancesKeepDataWithoutRetainingOriginalOrGeneratedFactories()
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        var probe = completedPatch(queue);
        for (int i = 0; i < 35 && probe.payload().get() != null; i++) {
            System.gc();
            queue.remove(100);
        }
        assertNull(
                probe.payload().get(),
                "Completed topology retained an executable factory or policy registry");
        assertEquals(1, probe.snapshot().revision());
        assertEquals(1, probe.snapshot().retired().size());
        assertEquals(
                NodeState.PENDING,
                probe.snapshot().retired().values().iterator().next().node().state());
        assertEquals(42, probe.handle().await().result().get("answer", Integer.class).get());
        assertEquals(1, probe.handle().topologySnapshots().get("/").revision());
    }

    private static RetentionProbe completedPatch(ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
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
                                            assertNotNull(payload);
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "retention.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch = GraphPatch.builder().replaceNode(node("future", List.of("source"), 42)).build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "retention", 0, patch)))
                        .node(
                                "future",
                                List.of("source"),
                                () ->
                                        context -> {
                                            assertNotNull(payload);
                                            fail("Original future executed");
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(single())) {
            var handle = engine.submit(MerakJob.of("retention.patch", graph));
            assertTrue(
                    handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).isSucceed());
            return new RetentionProbe(
                    handle,
                    handle.topologySnapshots().get("/"),
                    new WeakReference<>(payload, queue));
        }
    }
}
