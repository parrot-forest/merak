package merak;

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

@Timeout(45)
class DurablePatchRejectionTest {
    private static final TaskReference LEAF = new TaskReference("patch.reject.leaf", "1"),
            PLAN = new TaskReference("patch.reject.plan", "1"),
            OLD = new TaskReference("patch.reject.old", "1"),
            WAIT = new TaskReference("patch.reject.wait", "1");
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .maxMaterializedNodes(2)
                    .build();

    private static Stream<Arguments> cases() {
        return Stream.of("parameter", "source-output", "cycle", "permission", "port")
                .flatMap(
                        kind ->
                                Stream.of(false, true)
                                        .flatMap(
                                                async ->
                                                        Arrays.stream(
                                                                        GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .values())
                                                                .map(
                                                                        policy ->
                                                                                Arguments.of(
                                                                                        kind, async,
                                                                                        policy))));
    }

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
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
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    fail(
                            "Run ended before the rejection was persisted at its observer wait: "
                                    + completion.getNow(null));
                    return null;
                });
    }

    private static void rejected(
            JobHandle handle,
            GraphEvolutionException.Reason reason,
            ScopeTopologySnapshot original,
            GraphEvolutionUsage prior) {
        var operation = handle.graphEvolutions(8, 65536).operations().get(0);
        assertFalse(operation.accepted());
        assertEquals(GraphEvolutionSnapshot.Phase.REJECTED, operation.phase());
        assertEquals(Optional.of(reason), operation.reason());
        assertEquals(0, operation.topologyRevision());
        var topology = handle.topologySnapshots().get("/");
        assertEquals(0, topology.revision());
        assertTrue(topology.retired().isEmpty());
        assertEquals(original.active().keySet(), topology.active().keySet());
        original.active()
                .forEach(
                        (id, node) -> {
                            var current = topology.active().get(id);
                            assertEquals(node.instanceId(), current.instanceId());
                            assertEquals(node.node().identity(), current.node().identity());
                            assertEquals(node.node().state(), current.node().state());
                            assertEquals(0, current.node().identity().generation());
                        });
        var usage = handle.graphEvolutionUsage().orElseThrow();
        assertEquals(1, usage.proposedOperations());
        assertEquals(0, usage.appliedOperations());
        assertEquals(0, usage.generatedNodes());
        assertEquals(0, usage.generatedEdges());
        assertEquals(prior.documentBytes(), usage.documentBytes());
        assertEquals(prior.admittedNodes(), usage.admittedNodes());
        assertEquals(prior.attemptRecords(), usage.attemptRecords());
        assertEquals(0, usage.reservedCandidateNodes());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void rejectedPatchReasonReceiptAndUnchangedTopologySurviveTwoPublicTakeoversWithoutReplanning(
            String kind, boolean async, GraphEvolutionRequest.FailurePolicy failurePolicy)
            throws Exception {
        var planners = new AtomicInteger();
        var factories = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var observers = new AtomicInteger();
        var reason =
                switch (kind) {
                    case "parameter", "source-output" ->
                            GraphEvolutionException.Reason.INPUT_CONTRACT;
                    case "cycle" -> GraphEvolutionException.Reason.CYCLE;
                    case "permission" -> GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY;
                    case "port" -> GraphEvolutionException.Reason.INVALID_DOCUMENT;
                    default -> throw new AssertionError(kind);
                };
        boolean outcome =
                failurePolicy == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME
                        && !kind.equals("source-output")
                        && !kind.equals("permission");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(LEAF),
                                (ResumableTaskFactory)
                                        ignored -> {
                                            factories.incrementAndGet();
                                            return context -> fail("Rejected factory created");
                                        })
                        .registerVersion(
                                pure(OLD),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    oldCalls.incrementAndGet();
                                                    context.setResult("answer", 11);
                                                });
        var policyBuilder =
                GraphEvolutionPolicy.builder(tasks, "handlers.reject")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (kind.equals("permission"))
            policyBuilder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("patch.reject.auth", "1"),
                            Duration.ofSeconds(5),
                            Optional.empty(),
                            request ->
                                    request.stage()
                                            != GraphEvolutionAuthorization.Stage.BEFORE_APPLY));
        var policy = policyBuilder.build();
        var future =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                List.of("planner"),
                                "tasks",
                                List.of(Map.of("type", LEAF.type(), "version", LEAF.version()))));
        if (kind.equals("parameter"))
            future.put(
                    "inputBindings",
                    Map.of(
                            "answer",
                            Map.of("from", "parameter", "key", "absent", "required", true)));
        if (kind.equals("port")) future.put("controls", Map.of("ports", Map.of("ghost", "absent")));
        var patch =
                kind.equals("cycle")
                        ? GraphPatch.builder().addEdge("future", "planner").build()
                        : GraphPatch.builder().replaceNode(Values.copyOf(future)).build();
        var request =
                GraphEvolutionRequest.patch("reject", 0, patch).withFailurePolicy(failurePolicy);
        var output =
                kind.equals("source-output") ? Values.of("value", "bad") : Values.of("value", 7);
        tasks.registerVersion(
                pure(PLAN),
                (ResumableTaskFactory)
                        ignored ->
                                async
                                        ? (AsyncTask)
                                                context -> {
                                                    planners.incrementAndGet();
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.evolving(
                                                                    output,
                                                                    Values.empty(),
                                                                    request));
                                                }
                                        : context -> {
                                            planners.incrementAndGet();
                                            output.asMap().forEach(context::setOutput);
                                            context.requestGraphEvolution(request);
                                        });
        tasks.registerVersion(
                pure(WAIT),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    observers.incrementAndGet();
                                    var source = context.inputOutcomes().get("planner");
                                    var old = context.inputOutcomes().get("future");
                                    assertEquals(
                                            outcome ? NodeState.SUCCEEDED : NodeState.FAILED,
                                            source.state());
                                    assertEquals(
                                            outcome ? NodeState.SUCCEEDED : NodeState.FAILED,
                                            old.state());
                                    if (outcome) {
                                        var receipt = GraphEvolutionResult.from(source.output());
                                        assertEquals(
                                                GraphEvolutionResult.Status.REJECTED,
                                                receipt.status());
                                        assertEquals(Optional.of(reason), receipt.failureReason());
                                        assertEquals(
                                                11, old.result().require("answer", Integer.class));
                                    } else {
                                        assertEquals(0, source.output().size());
                                        assertEquals(
                                                Optional.of(
                                                        GraphEvolutionException.class.getName()),
                                                source.failureType());
                                    }
                                    context.setResult("source.state", source.state().name());
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "patch.reject.finish",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    Duration.ofSeconds(35),
                                                    1024));
                                });
        var bindings =
                kind.equals("source-output")
                        ? NodeBindings.builder()
                                .outputSchema(
                                        ConfigurationSchema.of(
                                                "{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"integer\"}},\"required\":[\"value\"]}"))
                                .build()
                        : NodeBindings.none();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                bindings,
                                NodeExecutionPolicy.defaults(),
                                policy,
                                tasks.bind(PLAN, Values.empty()))
                        .controlledNode(
                                "future",
                                List.of("planner"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_SUCCESS, Set.of("planner")),
                                tasks.bind(OLD, Values.empty()))
                        .controlledNode(
                                "observer",
                                List.of("planner", "future"),
                                new NodeControls(
                                        Map.of(),
                                        JoinPolicy.ALL_TERMINAL,
                                        Set.of("planner", "future")),
                                tasks.bind(WAIT, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("patch.reject", "1", "handlers.reject", graph, null).graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot savedWait;
            ScopeTopologySnapshot original;
            GraphEvolutionUsage prior;
            Optional<java.time.Instant> deadline;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.of("patch.rejection", published)
                                                .withTimeout(Duration.ofSeconds(40))));
                id = handle.id();
                savedWait = waiting(handle);
                original = handle.topologySnapshots().get("/");
                prior = handle.graphEvolutionUsage().orElseThrow();
                deadline = store.load(id).orElseThrow().deadline();
                assertTrue(deadline.isPresent());
                rejected(handle, reason, original, prior);
                await(engine.suspend(id));
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    rejected(handle, reason, original, prior);
                    assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    assertEquals(savedWait.waitId(), wait.waitId());
                    assertEquals(savedWait.expiresAt(), wait.expiresAt());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(savedWait.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    assertEquals(1, planners.get());
                    assertEquals(0, factories.get());
                    assertEquals(outcome ? 1 : 0, oldCalls.get());
                    assertEquals(1, observers.get());
                    if (turn == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(
                                outcome ? "SUCCEEDED" : "FAILED",
                                result.result().get("source.state", String.class).get());
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                        assertEquals(
                                0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                    }
                }
        }
    }
}
