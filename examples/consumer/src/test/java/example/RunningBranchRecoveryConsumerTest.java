package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(50)
class RunningBranchRecoveryConsumerTest {
    private static final TaskReference SEED = new TaskReference("consumer.branch.seed", "1"),
            BRANCH = new TaskReference("consumer.branch.wait", "1"),
            PLAN = new TaskReference("consumer.branch.plan", "1"),
            OLD = new TaskReference("consumer.branch.old", "1"),
            FRESH = new TaskReference("consumer.branch.fresh", "1"),
            OTHER = new TaskReference("consumer.branch.other", "1"),
            FINISH = new TaskReference("consumer.branch.finish", "1"),
            OUTER = new TaskReference("consumer.branch.outer", "1");

    private static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        async ->
                                Stream.of(false, true)
                                        .flatMap(
                                                selected ->
                                                        Stream.of(false, true)
                                                                .map(
                                                                        nested ->
                                                                                Arguments.of(
                                                                                        async,
                                                                                        selected,
                                                                                        nested))));
    }

    private static TaskDescriptor pure(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static ScopeTopologySnapshot scope(JobHandle handle) {
        return handle.topologySnapshots().values().stream()
                .filter(value -> value.active().containsKey("planner"))
                .findFirst()
                .orElseThrow();
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING
                                                                && value.attempt()
                                                                        .node()
                                                                        .nodeId()
                                                                        .equals("branch"))
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    var result = completion.getNow(null);
                    fail(
                            "Expected original branch wait: " + result,
                            result == null ? null : result.cause());
                    return null;
                });
    }

    private static void unchanged(
            JobHandle handle, ScopeTopologySnapshot original, GraphEvolutionUsage usage) {
        var current = scope(handle);
        assertEquals(1, current.revision());
        assertEquals(original.retired().keySet(), current.retired().keySet());
        original.active()
                .forEach(
                        (id, node) -> {
                            assertEquals(node.instanceId(), current.active().get(id).instanceId());
                            assertEquals(
                                    node.node().identity(),
                                    current.active().get(id).node().identity());
                        });
        assertEquals(NodeState.WAITING_EVENT, current.active().get("branch").node().state());
        assertEquals(NodeState.PENDING, current.active().get("target").node().state());
        assertEquals(
                Map.of("go", "target", "skip", "other"),
                current.plan().nodes().get("branch").controls().ports());
        var currentUsage = handle.graphEvolutionUsage().orElseThrow();
        assertEquals(1, currentUsage.proposedOperations());
        assertEquals(1, currentUsage.appliedOperations());
        assertEquals(usage.documentBytes(), currentUsage.documentBytes());
        assertEquals(usage.generatedNodes(), currentUsage.generatedNodes());
        assertEquals(usage.admittedNodes(), currentUsage.admittedNodes());
        assertEquals(usage.attemptRecords(), currentUsage.attemptRecords());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarKeepsRunningBranchSelectionAndReplacedFutureAcrossTwoPublicTakeovers(
            boolean async, boolean selected, boolean nested) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        int answer = selected ? 42 : 17;
        var branches = new AtomicInteger();
        var planners = new AtomicInteger();
        var fresh = new AtomicInteger();
        var old = new AtomicInteger();
        var others = new AtomicInteger();
        var outer = new AtomicInteger();
        var proposal = new CompletableFuture<GraphEvolutionRequest>();
        Set<String> selection = Set.of(selected ? "go" : "skip");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(SEED),
                                (ResumableTaskFactory)
                                        ignored -> context -> context.setOutput("value", 7))
                        .registerVersion(
                                pure(OLD),
                                (ResumableTaskFactory)
                                        ignored -> {
                                            old.incrementAndGet();
                                            return context -> fail("Old future factory created");
                                        })
                        .registerVersion(
                                pure(FRESH),
                                (ResumableTaskFactory)
                                        ignored -> {
                                            fresh.incrementAndGet();
                                            return context -> {
                                                assertEquals(
                                                        7,
                                                        context.boundInputs()
                                                                .require("value", Integer.class));
                                                context.setOutput("answer", 42);
                                            };
                                        })
                        .registerVersion(
                                pure(OTHER),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    others.incrementAndGet();
                                                    context.setOutput("answer", 17);
                                                })
                        .registerVersion(
                                pure(FINISH),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    assertEquals(
                                                            selected
                                                                    ? NodeState.SUCCEEDED
                                                                    : NodeState.SKIPPED,
                                                            context.inputOutcomes()
                                                                    .get("target")
                                                                    .state());
                                                    assertEquals(
                                                            selected
                                                                    ? NodeState.SKIPPED
                                                                    : NodeState.SUCCEEDED,
                                                            context.inputOutcomes()
                                                                    .get("other")
                                                                    .state());
                                                    assertEquals(
                                                            answer,
                                                            context.input(
                                                                            selected
                                                                                    ? "target"
                                                                                    : "other")
                                                                    .require(
                                                                            "answer",
                                                                            Integer.class));
                                                    context.setResult("answer", answer);
                                                })
                        .registerVersion(
                                pure(OUTER),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    outer.incrementAndGet();
                                                    context.requestFanOut(
                                                            new FanOutRequest(
                                                                    "scope",
                                                                    List.of(
                                                                            new FanOutItem(
                                                                                    "one",
                                                                                    Values
                                                                                            .empty()))));
                                                });
        tasks.registerVersion(
                pure(BRANCH),
                (ResumableTaskFactory)
                        ignored ->
                                async
                                        ? (AsyncTask)
                                                context -> {
                                                    branches.incrementAndGet();
                                                    assertEquals(
                                                            7,
                                                            context.boundInputs()
                                                                    .require(
                                                                            "value",
                                                                            Integer.class));
                                                    assertEquals(
                                                            Set.of("go", "skip"),
                                                            context.allowedBranches());
                                                    return CompletableFuture.completedStage(
                                                            new TaskOutcome(
                                                                    Values.of("value", 7),
                                                                    Values.empty(),
                                                                    Optional.of(selection),
                                                                    Optional.empty(),
                                                                    Optional.empty(),
                                                                    Optional.of(
                                                                            new WaitRequest(
                                                                                    "consumer.branch.continue",
                                                                                    Values.empty(),
                                                                                    ConfigurationSchema
                                                                                            .anyObject(),
                                                                                    Duration
                                                                                            .ofSeconds(
                                                                                                    40),
                                                                                    1024)),
                                                                    java.util.Optional.empty()));
                                                }
                                        : context -> {
                                            branches.incrementAndGet();
                                            assertEquals(
                                                    7,
                                                    context.boundInputs()
                                                            .require("value", Integer.class));
                                            context.selectBranches(selection);
                                            context.setOutput("value", 7);
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "consumer.branch.continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(40),
                                                            1024));
                                        });
        tasks.registerVersion(
                pure(PLAN),
                (ResumableTaskFactory)
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            planners.incrementAndGet();
                                            return proposal.thenApply(
                                                    request ->
                                                            TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    request));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.handlers.branch")
                        .allowTask(FRESH)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var fixture =
                ActorAgentGraph.builder()
                        .node("seed", List.of(), tasks.bind(SEED, Values.empty()))
                        .controlledNode(
                                "branch",
                                List.of("seed"),
                                NodeBindings.builder()
                                        .input(
                                                "value",
                                                ValueBinding.required(
                                                        ValueReference.output("seed", "value")))
                                        .build(),
                                NodeExecutionPolicy.defaults(),
                                NodeControls.branch(Map.of("go", "target", "skip", "other")),
                                tasks.bind(BRANCH, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of("seed"),
                                policy,
                                tasks.bind(PLAN, Values.empty()))
                        .node(
                                "target",
                                List.of("branch", "planner"),
                                tasks.bind(OLD, Values.empty()))
                        .node("other", List.of("branch"), tasks.bind(OTHER, Values.empty()))
                        .controlledNode(
                                "finish",
                                List.of("target", "other"),
                                new NodeControls(
                                        Map.of(),
                                        JoinPolicy.ALL_TERMINAL,
                                        Set.of("target", "other")),
                                tasks.bind(FINISH, Values.empty()))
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
                                        tasks.bind(OUTER, Values.empty()))
                                .build()
                        : fixture;
        var graphs = new GraphRegistry();
        graph =
                graphs.publish("consumer.branch", "1", "consumer.handlers.branch", graph, null)
                        .graph();
        var target =
                Values.copyOf(
                        Map.of(
                                "id",
                                "target",
                                "dependsOn",
                                List.of("branch", "planner"),
                                "tasks",
                                List.of(Map.of("type", FRESH.type(), "version", FRESH.version())),
                                "inputBindings",
                                Map.of(
                                        "value",
                                        Map.of(
                                                "from", "output", "node", "branch", "key",
                                                "value"))));
        var patch =
                GraphEvolutionRequest.patch(
                        "future", 0, GraphPatch.builder().replaceNode(target).build());
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = MerakConfigurator.builder().workerThreads(2).maxMaterializedNodes(3).build();
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot originalWait;
            ScopeTopologySnapshot topology;
            GraphEvolutionUsage usage;
            Optional<java.time.Instant> deadline;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.of("consumer.branch", graph)
                                                .withTimeout(Duration.ofSeconds(45))));
                id = handle.id();
                originalWait = waiting(handle);
                var before = scope(handle);
                proposal.complete(patch);
                assertTimeoutPreemptively(
                        Duration.ofSeconds(8),
                        () -> {
                            while (scope(handle).active().get("planner").node().state()
                                    != NodeState.SUCCEEDED) Thread.sleep(1);
                        });
                topology = scope(handle);
                usage = handle.graphEvolutionUsage().orElseThrow();
                deadline = store.load(id).orElseThrow().deadline();
                assertNotEquals(
                        before.active().get("target").instanceId(),
                        topology.active().get("target").instanceId());
                assertEquals(
                        before.active().get("branch").instanceId(),
                        topology.active().get("branch").instanceId());
                unchanged(handle, topology, usage);
                assertEquals(0, fresh.get());
                assertEquals(0, old.get());
                await(engine.suspend(id));
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    unchanged(handle, topology, usage);
                    assertEquals(originalWait.waitId(), wait.waitId());
                    assertEquals(originalWait.expiresAt(), wait.expiresAt());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    assertEquals(1, branches.get());
                    assertEquals(1, planners.get());
                    assertEquals(nested ? 1 : 0, outer.get());
                    assertEquals(0, fresh.get());
                    assertEquals(0, old.get());
                    assertEquals(0, others.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(
                                            handle.signal(
                                                    originalWait.event(
                                                            UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (turn == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(
                                answer,
                                nested
                                        ? FanOutResult.from(result.outputs().get("outer"))
                                                .items()
                                                .get(0)
                                                .result()
                                                .require("answer", Integer.class)
                                        : result.result().get("answer", Integer.class).get());
                        assertEquals(selected ? 1 : 0, fresh.get());
                        assertEquals(0, old.get());
                        assertEquals(selected ? 0 : 1, others.get());
                        assertEquals(1, branches.get());
                        assertEquals(1, planners.get());
                        var current = scope(handle);
                        assertEquals(1, current.revision());
                        assertEquals(
                                topology.active().get("target").instanceId(),
                                current.active().get("target").instanceId());
                        assertEquals(topology.retired(), current.retired());
                        assertEquals(
                                selected ? NodeState.SUCCEEDED : NodeState.SKIPPED,
                                current.active().get("target").node().state());
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                    }
                }
        } finally {
            proposal.completeExceptionally(new CancellationException("test ended"));
        }
    }
}
