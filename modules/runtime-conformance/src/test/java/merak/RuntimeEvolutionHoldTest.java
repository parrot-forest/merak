package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.lang.ref.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionHoldTest {
    private record Fixture(
            ActorAgentGraph graph,
            CompletableFuture<PreparedEvolution> prepared,
            CompletableFuture<TaskOutcome> blocker,
            CompletableFuture<TaskOutcome> model,
            CountDownLatch free,
            CountDownLatch target,
            AtomicInteger oldCalls,
            AtomicInteger newCalls,
            AtomicReference<GraphEvolutionAccess> access) {}

    private static Fixture fixture(Duration ttl) {
        var prepared = new CompletableFuture<PreparedEvolution>();
        var blocker = new CompletableFuture<TaskOutcome>();
        var model = new CompletableFuture<TaskOutcome>();
        var free = new CountDownLatch(1);
        var target = new CountDownLatch(1);
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var access = new AtomicReference<GraphEvolutionAccess>();
        var reference = new TaskReference("new.task", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            newCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.set(context.evolution());
                                                    return context.evolution()
                                                            .snapshot()
                                                            .thenCompose(
                                                                    snapshot ->
                                                                            context.evolution()
                                                                                    .prepareEvolution(
                                                                                            new PrepareEvolutionRequest(
                                                                                                    snapshot
                                                                                                            .revision(),
                                                                                                    Set
                                                                                                            .of(
                                                                                                                    "target"),
                                                                                                    ttl,
                                                                                                    null,
                                                                                                    false)))
                                                            .thenCompose(
                                                                    hold -> {
                                                                        assertFalse(
                                                                                Thread
                                                                                        .currentThread()
                                                                                        .getName()
                                                                                        .contains(
                                                                                                "akka"),
                                                                                "Host continuation ran on an owner thread");
                                                                        prepared.complete(hold);
                                                                        return model;
                                                                    });
                                                })
                        .node("blocker", List.of(), () -> (AsyncTask) context -> blocker)
                        .node(
                                "target",
                                List.of(),
                                () -> {
                                    oldCalls.incrementAndGet();
                                    return context -> {
                                        context.setResult("answer", 7);
                                        target.countDown();
                                    };
                                })
                        .node(
                                "free",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("free", 9);
                                            free.countDown();
                                        })
                        .build();
        return new Fixture(
                graph, prepared, blocker, model, free, target, oldCalls, newCalls, access);
    }

    private static GraphPatch patch() {
        return GraphPatch.builder()
                .replaceNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "target",
                                        "dependsOn",
                                        List.of("planner"),
                                        "tasks",
                                        List.of(Map.of("type", "new.task", "version", "1")))))
                .build();
    }

    private static MerakConfigurator configuration() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .maxMaterializedNodes(2)
                .maxActiveJobs(1)
                .queueCapacity(16)
                .build();
    }

    private static void released(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().reservedNodeCells() != 0
                || engine.queuedTaskCount() != 0) {
            assertTrue(System.nanoTime() < until);
            Thread.sleep(1);
        }
    }

    @Test
    void asyncPlannerHoldsAnIndependentReadyRegionWhileOtherWorkContinuesThenAppliesItsNewPlan()
            throws Exception {
        var fixture = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("hold.patch", fixture.graph()));
            var prepared = fixture.prepared().get(5, TimeUnit.SECONDS);
            fixture.blocker().complete(TaskOutcome.result(Values.of("blocker", 1)));
            assertTrue(fixture.free().await(5, TimeUnit.SECONDS));
            var during = handle.topologySnapshots().get("/");
            assertEquals(0, during.revision());
            assertEquals(Set.of(prepared.leaseId()), during.holds().keySet());
            assertEquals(NodeState.READY, handle.nodeSnapshots().get("target").state());
            assertEquals(0, fixture.oldCalls().get());
            fixture.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.of("planned", 1),
                                    GraphEvolutionRequest.patch("new.plan", prepared, patch())));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(9, result.result().get("free", Integer.class).get());
            assertEquals(1, fixture.newCalls().get());
            assertEquals(0, fixture.oldCalls().get());
            var after = handle.topologySnapshots().get("/");
            assertEquals(1, after.revision());
            assertTrue(after.holds().isEmpty());
            assertEquals(1, after.active().get("target").node().identity().generation());
            assertEquals(
                    NodeState.READY, after.retired().values().iterator().next().node().state());
            assertEquals(1, during.holds().size());
            released(engine);
            assertTrue(
                    fixture.access()
                            .get()
                            .snapshot()
                            .toCompletableFuture()
                            .isCompletedExceptionally());
        }
    }

    @Test
    void ttlReleasesOriginalWorkAndAnExpiredTokenCannotInstallTheLateModelPlan() throws Exception {
        var fixture = fixture(Duration.ofSeconds(1));
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("hold.expired", fixture.graph()));
            var prepared = fixture.prepared().get(5, TimeUnit.SECONDS);
            fixture.blocker().complete(TaskOutcome.result(Values.empty()));
            assertTrue(fixture.target().await(5, TimeUnit.SECONDS));
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            fixture.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("late.plan", prepared, patch())));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.HOLD_EXPIRED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(1, fixture.oldCalls().get());
            assertEquals(0, fixture.newCalls().get());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            released(engine);
        }
    }

    @Test
    void ordinarySourceCompletionReleasesItsHoldAndRunsTheOriginalRegion() throws Exception {
        var fixture = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("hold.complete", fixture.graph()));
            fixture.prepared().get(5, TimeUnit.SECONDS);
            fixture.blocker().complete(TaskOutcome.result(Values.empty()));
            fixture.model().complete(TaskOutcome.result(Values.of("planned", 1)));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, fixture.oldCalls().get());
            assertEquals(0, fixture.newCalls().get());
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            released(engine);
        }
    }

    @Test
    void cancellationClearsHeldRegionsAndAClosedChannelCannotAdmitLateRequests() throws Exception {
        var fixture = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(configuration())) {
            var handle = engine.submit(MerakJob.of("hold.cancel", fixture.graph()));
            var prepared = fixture.prepared().get(5, TimeUnit.SECONDS);
            assertTrue(handle.cancel());
            assertEquals(
                    MerakJobResult.Status.CANCELLED,
                    handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            fixture.blocker().complete(TaskOutcome.result(Values.empty()));
            fixture.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("late", prepared, patch())));
            released(engine);
            assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
            assertEquals(0, fixture.oldCalls().get());
            assertEquals(0, fixture.newCalls().get());
            assertTrue(
                    fixture.access()
                            .get()
                            .prepareEvolution(
                                    new PrepareEvolutionRequest(
                                            0,
                                            Set.of("target"),
                                            Duration.ofSeconds(1),
                                            null,
                                            false))
                            .toCompletableFuture()
                            .isCompletedExceptionally());
        }
    }

    @Test
    void anOrdinaryTaskCannotAcquireEvolutionAuthorityThroughTheSharedEventChannel()
            throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "plain",
                                List.of(),
                                () ->
                                        context -> {
                                            var failure =
                                                    assertThrows(
                                                            ExecutionException.class,
                                                            () ->
                                                                    context.evolution()
                                                                            .snapshot()
                                                                            .toCompletableFuture()
                                                                            .get(
                                                                                    5,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                            assertEquals(
                                                    GraphEvolutionException.Reason.DISABLED,
                                                    assertInstanceOf(
                                                                    GraphEvolutionException.class,
                                                                    failure.getCause())
                                                            .reason());
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            assertEquals(
                    42,
                    engine.submit(MerakJob.of("hold.disabled", graph))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
        }
    }

    private record Probe(
            JobHandle handle, GraphEvolutionAccess access, WeakReference<Object> payload) {}

    @Test
    void retainingTheClosedHoldAccessDoesNotRetainFactoriesOrTheOldRuntime() throws Exception {
        var queue = new ReferenceQueue<Object>();
        var probe = completedHold(queue);
        for (int i = 0; i < 35 && probe.payload().get() != null; i++) {
            System.gc();
            queue.remove(100);
        }
        assertNull(probe.payload().get(), "Detached evolution access retained a factory payload");
        assertTrue(probe.access().snapshot().toCompletableFuture().isCompletedExceptionally());
        assertTrue(probe.handle().topologySnapshots().get("/").holds().isEmpty());
    }

    private static Probe completedHold(ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
        var access = new AtomicReference<GraphEvolutionAccess>();
        var ref = new TaskReference("unit", "1");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> assertNotNull(payload));
        var policy =
                GraphEvolutionPolicy.builder(registry, "host.1")
                        .allowTask(ref)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    assertNotNull(payload);
                                                    access.set(context.evolution());
                                                    return context.evolution()
                                                            .prepareEvolution(
                                                                    new PrepareEvolutionRequest(
                                                                            0,
                                                                            Set.of("future"),
                                                                            Duration.ofSeconds(10),
                                                                            null,
                                                                            false))
                                                            .thenApply(
                                                                    prepared ->
                                                                            TaskOutcome.result(
                                                                                    Values
                                                                                            .empty()));
                                                })
                        .node(
                                "future",
                                List.of(),
                                () ->
                                        context -> {
                                            assertNotNull(payload);
                                            context.setResult("answer", 42);
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("hold.retention", graph));
            assertTrue(
                    handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).isSucceed());
            released(engine);
            return new Probe(handle, access.get(), new WeakReference<>(payload, queue));
        }
    }
}
