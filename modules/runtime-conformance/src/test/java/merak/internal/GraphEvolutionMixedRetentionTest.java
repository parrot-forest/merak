package merak.internal;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 生成及结束嵌套结构与活动租约并存，使用公开持久入口跨三个owner。 */
@Timeout(60)
class GraphEvolutionMixedRetentionTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(32).build();
    private static final TaskReference NESTED = new TaskReference("mixed.nested", "1"),
            CONTROLLER = new TaskReference("mixed.controller", "1"),
            KEEPER = new TaskReference("mixed.keeper", "1"),
            OLD = new TaskReference("mixed.old", "1"),
            FRESH = new TaskReference("mixed.fresh", "1");

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Map<String, Object> node(
            String id,
            TaskReference task,
            List<String> dependencies,
            boolean evolution,
            Values configuration) {
        var node = new LinkedHashMap<String, Object>();
        node.put("id", id);
        node.put("dependsOn", dependencies);
        node.put(
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                task.type(),
                                "version",
                                task.version(),
                                "config",
                                configuration.asMap())));
        if (evolution) node.put("inheritEvolution", true);
        return node;
    }

    private static void waitForEvent(MerakTaskContext context, String kind) {
        context.requestEventWait(
                new WaitRequest(
                        kind,
                        Values.empty(),
                        ConfigurationSchema.anyObject(),
                        Duration.ofSeconds(45),
                        1024));
    }

    private static void eventually(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(10),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(2);
                });
    }

    private static WaitSnapshot wait(JobHandle handle, String node) {
        var completion = handle.completion().toCompletableFuture();
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                        .anyMatch(
                                                wait ->
                                                        wait.phase() == WaitSnapshot.Phase.WAITING
                                                                && wait.attempt()
                                                                        .node()
                                                                        .nodeId()
                                                                        .equals(node))
                                || completion.isDone());
        assertFalse(completion.isDone(), () -> String.valueOf(completion.join().cause()));
        return handle.waitSnapshots().values().stream()
                .filter(
                        wait ->
                                wait.phase() == WaitSnapshot.Phase.WAITING
                                        && wait.attempt().node().nodeId().equals(node))
                .findFirst()
                .orElseThrow();
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0);
    }

    private static Values owner(StoredRun stored) {
        return CheckpointValues.object(CheckpointValues.get(stored.checkpoint(), "owner"));
    }

    private static List<?> scopes(StoredRun stored) {
        return CheckpointValues.list(owner(stored), "scopes");
    }

    private static List<?> history(StoredRun stored) {
        return CheckpointValues.list(
                CheckpointValues.object(CheckpointValues.get(owner(stored), "scopeHistory")),
                "scopes");
    }

    private record Controller(GraphEvolutionAccess access, CompletableFuture<TaskOutcome> reply) {}

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        agent ->
                                Stream.of(false, true)
                                        .flatMap(
                                                region ->
                                                        Stream.of(false, true)
                                                                .map(
                                                                        release ->
                                                                                Arguments.of(
                                                                                        agent,
                                                                                        region,
                                                                                        release))));
    }

    @RepeatedTest(12)
    void releasedRegionCompletionRemainsLiveAcrossRepeatedOwnerHandovers() throws Exception {
        retiredSelfRewriteTreeAndLiveHoldSurviveTwoPublicTakeoversThenArchive(false, true, true);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void retiredSelfRewriteTreeAndLiveHoldSurviveTwoPublicTakeoversThenArchive(
            boolean agent, boolean region, boolean release) throws Exception {
        var nestedCalls = new AtomicInteger();
        var controllers = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var freshCalls = new AtomicInteger();
        var models = new AtomicInteger();
        var plans = new AtomicInteger();
        var access = new AtomicReference<Controller>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(NESTED),
                                (ResumableTaskFactory)
                                        configuration ->
                                                context -> {
                                                    nestedCalls.incrementAndGet();
                                                    int remaining =
                                                            configuration.require(
                                                                    "remaining", Integer.class);
                                                    if (remaining == 0) {
                                                        context.setResult("nestedAnswer", 42);
                                                        waitForEvent(context, "mixed.nested.done");
                                                    } else {
                                                        var document =
                                                                GraphDocument.of(
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "schemaVersion",
                                                                                        1,
                                                                                        "nodes",
                                                                                        List.of(
                                                                                                node(
                                                                                                        "generation."
                                                                                                                + (remaining
                                                                                                                        - 1),
                                                                                                        NESTED,
                                                                                                        List
                                                                                                                .of(),
                                                                                                        true,
                                                                                                        Values
                                                                                                                .of(
                                                                                                                        "remaining",
                                                                                                                        remaining
                                                                                                                                - 1))))));
                                                        context.requestGraphEvolution(
                                                                new GraphEvolutionRequest(
                                                                        "rewrite." + remaining,
                                                                        GraphEvolutionMode
                                                                                .REWRITE_SELF,
                                                                        0,
                                                                        document,
                                                                        Values.empty(),
                                                                        null,
                                                                        null,
                                                                        merak.api
                                                                                .GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .FAIL_NODE,
                                                                        null));
                                                    }
                                                })
                        .registerVersion(
                                pure(CONTROLLER),
                                (ResumableTaskFactory)
                                        ignored ->
                                                (AsyncTask)
                                                        context -> {
                                                            controllers.incrementAndGet();
                                                            var reply =
                                                                    new CompletableFuture<
                                                                            TaskOutcome>();
                                                            context.control()
                                                                    .onCancellation(
                                                                            () -> {
                                                                                context.control()
                                                                                        .acknowledgeCancellation();
                                                                                reply.complete(
                                                                                        TaskOutcome
                                                                                                .empty());
                                                                            });
                                                            access.set(
                                                                    new Controller(
                                                                            context.evolution(),
                                                                            reply));
                                                            return reply;
                                                        })
                        .registerVersion(
                                pure(KEEPER),
                                (ResumableTaskFactory)
                                        ignored -> context -> waitForEvent(context, "mixed.keeper"))
                        .registerVersion(
                                pure(OLD),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    oldCalls.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    waitForEvent(context, "mixed.target");
                                                })
                        .registerVersion(
                                pure(FRESH),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    freshCalls.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    waitForEvent(context, "mixed.target");
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(NESTED)
                        .allowTask(CONTROLLER)
                        .allowTask(KEEPER)
                        .allowTask(OLD)
                        .allowTask(FRESH)
                        .allowNestedEvolution(true)
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        GraphEvolutionMode.REWRITE_SELF,
                                        GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var body = new LinkedHashMap<String, Object>();
        body.put("schemaVersion", 1);
        body.put(
                "nodes",
                List.of(
                        node("nested", NESTED, List.of(), true, Values.of("remaining", 3)),
                        node("keeper", KEEPER, List.of(), false, Values.empty()),
                        node("controller", CONTROLLER, List.of(), true, Values.empty()),
                        node(
                                "target",
                                OLD,
                                region ? List.of() : List.of("controller"),
                                false,
                                Values.empty())));
        if (region)
            body.put(
                    "evolutionRegions",
                    List.of(
                            Map.of(
                                    "name",
                                    "future",
                                    "controller",
                                    "controller",
                                    "members",
                                    List.of("target"),
                                    "ttlMillis",
                                    45000)));
        var proposal =
                GraphEvolutionRequest.subgraph(
                        "outer.plan", GraphDocument.of(Values.copyOf(body)), Values.empty());
        ActorAgentGraph graph;
        if (agent) {
            ReconcilingModelClient model =
                    new ReconcilingModelClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("mixed.model.query", "1");
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                                ModelRequest request, AgentCallContext context) {
                            throw new AssertionError(
                                    "Committed model response cannot be queried again");
                        }

                        @Override
                        public CompletionStage<ModelResponse> complete(
                                ModelRequest request, AgentCallContext context) {
                            AgentAction action;
                            if (models.incrementAndGet() == 1) {
                                plans.incrementAndGet();
                                action = new AgentAction.EvolveGraph(proposal);
                            } else {
                                var feedback =
                                        request.context().stream()
                                                .filter(
                                                        message ->
                                                                message.source()
                                                                                == AgentMessage
                                                                                        .Source
                                                                                        .RUNTIME
                                                                        && message.content()
                                                                                .get("kind")
                                                                                .filter(
                                                                                        "graphPlan"
                                                                                                ::equals)
                                                                                .isPresent())
                                                .findFirst()
                                                .orElseThrow()
                                                .content();
                                assertEquals("COMPLETED", feedback.require("status", String.class));
                                action = new AgentAction.Finish(Values.of("answer", 42));
                            }
                            return CompletableFuture.completedStage(
                                    new ModelResponse(action, new ModelResponse.Usage(2, 3, 0)));
                        }
                    };
            var definition =
                    new AgentDefinition(
                                    new TaskReference("mixed.model", "1"),
                                    model,
                                    Values.empty(),
                                    "rules",
                                    new ToolRegistry(),
                                    Set.of(),
                                    Set.of(),
                                    ConfigurationSchema.anyObject(),
                                    AgentLimits.defaults(),
                                    merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                    java.util.Optional.empty())
                            .withGraphPolicy(AgentGraphPolicy.of(policy));
            graph = AgentJobs.graph(definition);
        } else {
            var planner = new TaskReference("mixed.planner", "1");
            var after = new TaskReference("mixed.after", "1");
            tasks.registerVersion(
                    pure(planner),
                    (ResumableTaskFactory)
                            ignored ->
                                    context -> {
                                        plans.incrementAndGet();
                                        context.requestGraphEvolution(proposal);
                                    });
            tasks.registerVersion(
                    pure(after),
                    (ResumableTaskFactory)
                            ignored ->
                                    context ->
                                            context.setResult(
                                                    "answer",
                                                    GraphEvolutionResult.from(
                                                                    context.input("planner"))
                                                            .result()
                                                            .require("answer", Integer.class)));
            graph =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy,
                                    tasks.bind(planner, Values.empty()))
                            .node("after", List.of("planner"), tasks.bind(after, Values.empty()))
                            .build();
        }
        var graphs = new GraphRegistry();
        var published = graphs.publish("mixed.retention", "1", "handlers.1", graph, null);
        var job =
                (agent
                                ? AgentJobs.job(
                                        "mixed", published, AgentInput.goal("generate nested plan"))
                                : MerakJob.of("mixed", published.graph()))
                        .withTimeout(Duration.ofSeconds(55));
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        try (var database = data.getConnection();
                var store = new JdbcRunStore(data)) {
            store.initialize();
            UUID id;
            PreparedEvolution original;
            int historical;
            GraphEvolutionUsage first;
            WaitSnapshot previousWait;
            Set<AttemptIdentity> endedEffects;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                var nested = wait(handle, "generation.0");
                wait(handle, "keeper");
                eventually(() -> access.get() != null);
                original =
                        access.get()
                                .access()
                                .prepareEvolution(
                                        region
                                                ? PrepareEvolutionRequest.region(0, "future")
                                                : new PrepareEvolutionRequest(
                                                        0,
                                                        Set.of("target"),
                                                        Duration.ofSeconds(45),
                                                        null,
                                                        false))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                assertEquals(0, oldCalls.get());
                assertEquals(4, nestedCalls.get());
                assertEquals(1, plans.get());
                int before = scopes(store.load(id).orElseThrow()).size();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(nested.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                eventually(() -> scopes(store.load(id).orElseThrow()).size() == before - 3);
                var saved = store.load(id).orElseThrow();
                historical = history(saved).size();
                assertTrue(historical > scopes(saved).size());
                endedEffects =
                        Set.copyOf(
                                AttemptEffectCheckpoint.decode(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                owner(saved), "effectHistory")),
                                                CONFIG.maxRetainedAttemptRecords())
                                        .entries()
                                        .keySet());
                assertTrue(
                        endedEffects.stream()
                                .anyMatch(
                                        attempt -> attempt.node().nodeId().equals("generation.0")));
                first = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(4, first.appliedOperations());
                assertEquals(3, first.selfRewrites());
                previousWait = wait(handle, "keeper");
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                released(engine);
            }
            access.set(null);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                eventually(() -> access.get() != null);
                var snapshot =
                        access.get()
                                .access()
                                .snapshot()
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                var hold = snapshot.holds().values().iterator().next();
                assertNotEquals(original.leaseId(), hold.leaseId());
                assertEquals(original.expiresAt(), hold.expiresAt());
                assertEquals(2, hold.owner().ownerEpoch());
                assertFalse(
                        access.get()
                                .access()
                                .release(original.leaseId())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS));
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(previousWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(
                        first.appliedOperations(),
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        first.documentBytes(),
                        handle.graphEvolutionUsage().orElseThrow().documentBytes());
                assertEquals(historical, history(store.load(id).orElseThrow()).size());
                assertEquals(4, nestedCalls.get());
                assertEquals(1, plans.get());
                assertEquals(agent ? 1 : 0, models.get());
                if (release) {
                    assertTrue(
                            access.get()
                                    .access()
                                    .release(hold.leaseId())
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS));
                    access.get().reply().complete(TaskOutcome.empty());
                } else {
                    var patch =
                            GraphPatch.builder()
                                    .replaceNode(
                                            Values.copyOf(
                                                    node(
                                                            "target",
                                                            FRESH,
                                                            List.of("controller"),
                                                            false,
                                                            Values.empty())))
                                    .build();
                    access.get()
                            .reply()
                            .complete(
                                    TaskOutcome.evolving(
                                            Values.empty(),
                                            Values.empty(),
                                            GraphEvolutionRequest.patch(
                                                    "replace.target", hold, patch)));
                }
                previousWait = wait(handle, "target");
                assertEquals(release ? 1 : 0, oldCalls.get());
                assertEquals(release ? 0 : 1, freshCalls.get());
                eventually(
                        () ->
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity().equals(hold.owner().node())
                                                                && node.state()
                                                                        == NodeState.SUCCEEDED));
                var updated = handle.topologySnapshot(hold.owner().node().path(), -1).orElseThrow();
                assertTrue(updated.holds().isEmpty());
                assertEquals(release ? 0 : 1, updated.revision());
                assertEquals(
                        release ? 4 : 5,
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                released(engine);
            }
            access.set(null);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var target = wait(handle, "target");
                var keeper = wait(handle, "keeper");
                assertEquals(3, target.attempt().ownerEpoch());
                assertEquals(previousWait.waitId(), target.waitId());
                assertEquals(previousWait.attempt().id(), target.attempt().id());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(previousWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(2, controllers.get());
                assertNull(access.get());
                assertEquals(4, nestedCalls.get());
                assertEquals(1, plans.get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(target.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(keeper.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                MerakJobResult result;
                try {
                    result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                } catch (TimeoutException failure) {
                    var saved = store.load(id).orElseThrow();
                    System.err.println(
                            "MIXED_RETENTION_TIMEOUT agent="
                                    + agent
                                    + " region="
                                    + region
                                    + " release="
                                    + release
                                    + " run="
                                    + id
                                    + " state="
                                    + saved.state()
                                    + " nodes="
                                    + handle.nodeSnapshots()
                                    + " scopes="
                                    + scopes(saved)
                                    + " controls="
                                    + CheckpointValues.list(owner(saved), "controls")
                                    + " waits="
                                    + CheckpointValues.list(owner(saved), "waits"));
                    throw failure;
                }
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                if (agent) {
                    var output = AgentResult.from(result.result());
                    assertEquals(42, output.output().require("answer", Integer.class));
                    assertEquals(2, models.get());
                    assertEquals(BigInteger.TEN, output.usage().spentTokens());
                    assertEquals(BigInteger.ZERO, output.usage().reservedTokens());
                } else assertEquals(42, result.result().get("answer", Integer.class).get());
                released(engine);
                var terminal = store.load(id).orElseThrow();
                assertEquals(3, terminal.ownerEpoch());
                assertEquals(1, scopes(terminal).size());
                assertEquals(
                        "/",
                        CheckpointValues.text(
                                CheckpointValues.object(scopes(terminal).get(0)), "path"));
                for (String key : List.of("controls", "waits", "active", "pending"))
                    assertTrue(CheckpointValues.list(owner(terminal), key).isEmpty(), key);
                assertEquals(historical + (agent ? 1 : 0), history(terminal).size());
                var effects =
                        AttemptEffectCheckpoint.decode(
                                CheckpointValues.object(
                                        CheckpointValues.get(owner(terminal), "effectHistory")),
                                CONFIG.maxRetainedAttemptRecords());
                assertTrue(effects.entries().keySet().containsAll(endedEffects));
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(release ? 4 : 5, usage.appliedOperations());
                assertTrue(usage.documentBytes() >= first.documentBytes());
                long sequence = 0;
                List<StoredEvent> events;
                do {
                    events = store.pendingEvents(id, sequence, 16);
                    for (var event : events) {
                        sequence = event.sequence();
                        assertTrue(store.acknowledge(id, terminal.ownerEpoch(), event.eventId()));
                    }
                } while (events.size() == 16);
                var archive =
                        store.prepareArchive(id, terminal.revision(), terminal.ownerEpoch())
                                .orElseThrow();
                assertEquals(
                        terminal,
                        RunArchive.read(
                                        archive.encoded(),
                                        archive.receipt().archiveSha256(),
                                        StoreLimits.defaults().maxCheckpointBytes())
                                .run());
                assertTimeoutPreemptively(
                        Duration.ofSeconds(8),
                        () -> {
                            RunRetirement step;
                            do {
                                step =
                                        store.retire(
                                                archive.receipt(), Instant.now().plusSeconds(1), 3);
                                assertTrue(step.removedEntries() <= 3);
                                assertTrue(
                                        Set.of(
                                                        RunRetirement.Status.IN_PROGRESS,
                                                        RunRetirement.Status.PURGED)
                                                .contains(step.status()));
                            } while (step.status() != RunRetirement.Status.PURGED);
                        });
                assertTrue(store.isRetired(id));
                assertTrue(store.load(id).isEmpty());
                assertEquals(1, plans.get());
                assertEquals(4, nestedCalls.get());
                assertEquals(2, controllers.get());
            }
        }
    }
}
