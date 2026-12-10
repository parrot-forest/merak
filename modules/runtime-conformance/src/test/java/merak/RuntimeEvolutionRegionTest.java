package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RuntimeEvolutionRegionTest {
    private record Fixture(
            ActorAgentGraph graph,
            CompletableFuture<TaskOutcome> model,
            CompletableFuture<GraphEvolutionAccess> access,
            CountDownLatch free,
            CountDownLatch target,
            AtomicInteger calls) {}

    private static GraphEvolutionPolicy policy() {
        var ref = new TaskReference("answer", "1");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> context.setResult("answer", 42));
        return GraphEvolutionPolicy.builder(registry, "host.1")
                .allowTask(ref)
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .build();
    }

    private static Fixture fixture(Duration ttl) {
        var model = new CompletableFuture<TaskOutcome>();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var free = new CountDownLatch(1);
        var target = new CountDownLatch(1);
        var calls = new AtomicInteger();
        // The target is declared first, so declaration order cannot accidentally protect it.
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "draft",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {
                                        target.countDown();
                                        context.setResult("answer", 7);
                                    };
                                })
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(),
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return model;
                                                })
                        .node(
                                "free",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("free", 9);
                                            free.countDown();
                                        })
                        .evolutionRegion(
                                new EvolutionRegion("future", "planner", Set.of("draft"), ttl))
                        .build();
        return new Fixture(graph, model, access, free, target, calls);
    }

    private static MerakConfigurator config() {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .maxMaterializedNodes(2)
                .build();
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static GraphPatch patch() {
        return GraphPatch.builder()
                .removeNode("draft")
                .addNode(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "generated",
                                        "dependsOn",
                                        List.of("planner"),
                                        "tasks",
                                        List.of(Map.of("type", "answer", "version", "1")))))
                .build();
    }

    @Test
    void declaredEntryBarrierPrecedesDispatchAndItsControllerClaimsItThenReplacesTheWholeRegion()
            throws Exception {
        var f = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.plan", f.graph()));
            var access = await(f.access());
            assertTrue(f.free().await(5, TimeUnit.SECONDS));
            assertEquals(0, f.calls().get());
            var before = await(access.snapshot());
            assertEquals(Set.of("future"), before.barriers().keySet());
            assertTrue(before.holds().isEmpty());
            assertEquals(0, before.active().get("draft").node().attemptsStarted());
            var prepared =
                    await(access.prepareEvolution(PrepareEvolutionRequest.region(0, "future")));
            assertEquals(Optional.of("future"), prepared.region());
            assertEquals(before.barriers().get("future").leaseId(), prepared.leaseId());
            assertEquals(before.barriers().get("future").expiresAt(), prepared.expiresAt());
            assertEquals(
                    prepared,
                    await(access.prepareEvolution(PrepareEvolutionRequest.region(0, "future"))));
            var claimed = await(access.snapshot());
            assertTrue(claimed.barriers().isEmpty());
            assertEquals(Set.of(prepared.leaseId()), claimed.holds().keySet());
            f.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.of("planned", 1),
                                    GraphEvolutionRequest.patch("plan", prepared, patch())));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(9, result.result().get("free", Integer.class).get());
            var after = handle.topologySnapshots().get("/");
            assertEquals(1, after.revision());
            assertFalse(after.active().containsKey("draft"));
            assertEquals(1, after.retired().size());
            assertEquals(0, f.calls().get());
            assertTrue(after.holds().isEmpty());
            assertTrue(after.barriers().isEmpty());
            assertTrue(after.plan().evolutionRegions().isEmpty());
            assertEquals(1, before.barriers().size());
        }
    }

    @Test
    void unclaimedBarrierExpiresWithoutAPlannerRequestAndCannotBeReacquired() throws Exception {
        var f = fixture(Duration.ofSeconds(1));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.expire", f.graph()));
            var access = await(f.access());
            assertTrue(f.target().await(5, TimeUnit.SECONDS));
            assertEquals(1, f.calls().get());
            assertTrue(await(access.snapshot()).barriers().isEmpty());
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            access.prepareEvolution(
                                                    PrepareEvolutionRequest.region(0, "future"))));
            assertEquals(
                    GraphEvolutionException.Reason.HOLD_EXPIRED,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            f.model().complete(TaskOutcome.result(Values.empty()));
            assertTrue(await(handle.completion()).isSucceed());
        }
    }

    @Test
    void completingWithoutClaimReleasesTheOriginalRegion() throws Exception {
        var f = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.original", f.graph()));
            await(f.access());
            assertTrue(f.free().await(5, TimeUnit.SECONDS));
            assertEquals(0, f.calls().get());
            f.model().complete(TaskOutcome.result(Values.empty()));
            assertTrue(await(handle.completion()).isSucceed());
            assertEquals(1, f.calls().get());
            assertTrue(handle.topologySnapshots().get("/").barriers().isEmpty());
        }
    }

    @Test
    void cancellingBeforeClaimClearsTheBarrierWithoutInvokingTheHeldFactory() throws Exception {
        var f = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.cancel", f.graph()));
            await(f.access());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, await(handle.completion()).status());
            assertEquals(0, f.calls().get());
            assertTrue(handle.topologySnapshots().get("/").barriers().isEmpty());
        }
    }

    @Test
    void anUnclaimedBarrierCannotBeBypassedByAnOrdinaryPatch() throws Exception {
        var f = fixture(Duration.ofSeconds(20));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.bypass", f.graph()));
            await(f.access());
            var replacement =
                    GraphPatch.builder()
                            .replaceNode(
                                    Values.copyOf(
                                            Map.of(
                                                    "id",
                                                    "draft",
                                                    "dependsOn",
                                                    List.of("planner"),
                                                    "tasks",
                                                    List.of(
                                                            Map.of(
                                                                    "type", "answer", "version",
                                                                    "1")))))
                            .build();
            f.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("plan", 0, replacement)));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.HOLD_CONFLICT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
            assertEquals(0, f.calls().get());
        }
    }

    @Test
    void anotherControllerCannotClaimOrReleaseTheDeclaredBarrier() throws Exception {
        var owner = new CompletableFuture<GraphEvolutionAccess>();
        var stranger = new CompletableFuture<GraphEvolutionAccess>();
        var model = new CompletableFuture<TaskOutcome>();
        var other = new CompletableFuture<TaskOutcome>();
        var p = policy();
        var graph =
                ActorAgentGraph.builder()
                        .node("future", List.of(), () -> context -> {})
                        .evolvingNode(
                                "owner",
                                List.of(),
                                p,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    owner.complete(context.evolution());
                                                    return model;
                                                })
                        .evolvingNode(
                                "other",
                                List.of(),
                                p,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    stranger.complete(context.evolution());
                                                    return other;
                                                })
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "r", "owner", Set.of("future"), Duration.ofSeconds(20)))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.authority", graph));
            var a = await(owner);
            var b = await(stranger);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            b.prepareEvolution(
                                                    PrepareEvolutionRequest.region(0, "r"))));
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            var barrier = await(a.snapshot()).barriers().get("r");
            failure =
                    assertThrows(
                            ExecutionException.class, () -> await(b.release(barrier.leaseId())));
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            assertEquals(Set.of("r"), await(a.snapshot()).barriers().keySet());
            var prepared = await(a.prepareEvolution(PrepareEvolutionRequest.region(0, "r")));
            failure =
                    assertThrows(
                            ExecutionException.class, () -> await(b.release(prepared.leaseId())));
            assertEquals(
                    GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                    assertInstanceOf(GraphEvolutionException.class, failure.getCause()).reason());
            assertTrue(await(a.release(prepared.leaseId())));
            model.complete(TaskOutcome.result(Values.empty()));
            other.complete(TaskOutcome.result(Values.empty()));
            assertTrue(await(handle.completion()).isSucceed());
        }
    }

    @Test
    void graphDefinitionRejectsDeadlocksOverlapUnknownMembersAndMissingAuthority() {
        var p = policy();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> {})
                                .evolvingNode("b", List.of("a"), p, () -> context -> {})
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "b", Set.of("a"), Duration.ofSeconds(1)))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> {})
                                .node("b", List.of(), () -> context -> {})
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "b", Set.of("a"), Duration.ofSeconds(1)))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> {})
                                .evolvingNode("b", List.of(), p, () -> context -> {})
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "b", Set.of("missing"), Duration.ofSeconds(1)))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> {})
                                .evolvingNode("b", List.of(), p, () -> context -> {})
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "b", Set.of("a"), Duration.ofSeconds(1)))
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "s", "b", Set.of("a"), Duration.ofSeconds(1)))
                                .build());
    }

    @Test
    void barrierDeclarationsParticipateInDefinitionIdentityAndCannotExceedHostTtl() {
        var f = fixture(Duration.ofSeconds(20));
        var plain = f.graph().withoutEvolutionRegions(Set.of("future"));
        assertNotEquals(plain.plan().toJson(), f.graph().plan().toJson());
        assertTrue(f.graph().plan().toJson().contains("\"formatVersion\":17"));
        assertThrows(
                UnsupportedOperationException.class, () -> f.graph().evolutionRegions().clear());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> {})
                                .evolvingNode("b", List.of(), policy(), () -> context -> {})
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "r", "b", Set.of("a"), Duration.ofMinutes(2)))
                                .build());
    }

    @Test
    void aSkippedControllerReleasesItsUnclaimedBarrierImmediately() throws Exception {
        var calls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "draft",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .controlledNode(
                                "branch",
                                List.of(),
                                NodeControls.branch(Map.of("plan", "planner")),
                                () -> context -> context.selectBranches(Set.of()))
                        .evolvingNode(
                                "planner",
                                List.of("branch"),
                                policy(),
                                () -> context -> fail("Skipped planner must not run"))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "r", "planner", Set.of("draft"), Duration.ofSeconds(20)))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.skip", graph));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, calls.get());
            assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("planner").state());
            assertTrue(handle.topologySnapshots().get("/").barriers().isEmpty());
        }
    }

    @Test
    void claimedBarrierKeepsItsOriginalTtlAndRejectsTheLatePlan() throws Exception {
        var f = fixture(Duration.ofSeconds(1));
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.claim.expire", f.graph()));
            var access = await(f.access());
            var prepared =
                    await(access.prepareEvolution(PrepareEvolutionRequest.region(0, "future")));
            assertTrue(f.target().await(5, TimeUnit.SECONDS));
            assertTrue(await(access.snapshot()).holds().isEmpty());
            f.model()
                    .complete(
                            TaskOutcome.evolving(
                                    Values.empty(),
                                    Values.empty(),
                                    GraphEvolutionRequest.patch("late", prepared, patch())));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.HOLD_EXPIRED,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
        }
    }

    @Test
    void barrierAdmissionRejectsTheWholeBatchBeforeAnyFactoryRuns() throws Exception {
        var calls = new AtomicInteger();
        var p =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .holdLimits(new GraphEvolutionHoldLimits(1, 1, 1, Duration.ofSeconds(20)))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .node(
                                "b",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .evolvingNode(
                                "planner",
                                List.of(),
                                p,
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "r", "planner", Set.of("a"), Duration.ofSeconds(10)))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "s", "planner", Set.of("b"), Duration.ofSeconds(10)))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.limit", graph));
            var result = await(handle.completion());
            assertTrue(result.isFailed());
            assertEquals(
                    GraphEvolutionException.Reason.LIMIT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            assertEquals(0, calls.get());
            assertTrue(handle.topologySnapshots().get("/").barriers().isEmpty());
        }
    }

    @Test
    void newlyGeneratedSubgraphsInstallTheirEntryBarriersInTheOriginalRuntime() throws Exception {
        var calls = new AtomicInteger();
        var access = new CompletableFuture<GraphEvolutionAccess>();
        var model = new CompletableFuture<TaskOutcome>();
        var planner = new TaskReference("planner", "1");
        var leaf = new TaskReference("answer", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        planner,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    access.complete(context.evolution());
                                                    return model;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration ->
                                        context -> {
                                            int value =
                                                    (Integer) configuration.get("value").orElse(42);
                                            if (value == 7) calls.incrementAndGet();
                                            context.setResult("answer", value);
                                        });
        var p =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(planner)
                        .allowTask(leaf)
                        .allowNestedEvolution(true)
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "draft",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        "answer",
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of("value", 7)))),
                                                Map.of(
                                                        "id",
                                                        "planner",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type", "planner",
                                                                        "version", "1")))),
                                        "evolutionRegions",
                                        List.of(
                                                Map.of(
                                                        "name",
                                                        "future",
                                                        "controller",
                                                        "planner",
                                                        "members",
                                                        List.of("draft"),
                                                        "ttlMillis",
                                                        20000)))));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "root",
                                List.of(),
                                p,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "child", document, Values.empty())))
                        .build();
        try (var engine = MerakEngine.createAndStart(config())) {
            var handle = engine.submit(MerakJob.of("region.generated", graph));
            var a = await(access);
            var snapshot = await(a.snapshot());
            assertNotEquals("/", snapshot.path());
            assertEquals(0, calls.get());
            var prepared = await(a.prepareEvolution(PrepareEvolutionRequest.region(0, "future")));
            assertEquals(snapshot.path(), prepared.owner().node().path());
            model.complete(
                    TaskOutcome.evolving(
                            Values.empty(),
                            Values.empty(),
                            GraphEvolutionRequest.patch("patch", prepared, patch())));
            var result = await(handle.completion());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(0, calls.get());
            var child = handle.topologySnapshots().get(snapshot.path());
            assertEquals(1, child.revision());
            assertTrue(child.barriers().isEmpty());
            assertTrue(child.holds().isEmpty());
            assertEquals(0, handle.topologySnapshots().get("/").revision());
        }
    }
}
