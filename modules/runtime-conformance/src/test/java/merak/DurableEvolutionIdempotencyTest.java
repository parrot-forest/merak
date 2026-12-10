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
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
class DurableEvolutionIdempotencyTest {
    private static final TaskReference UNIT = new TaskReference("dedupe.unit", "1"),
            PLAN = new TaskReference("dedupe.plan", "1"),
            WAIT = new TaskReference("dedupe.wait", "1"),
            FINAL = new TaskReference("dedupe.final", "1"),
            OLD = new TaskReference("dedupe.old", "1");
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .maxMaterializedNodes(2)
                    .build();

    private static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.PATCH_SCOPE)
                .flatMap(
                        mode ->
                                Stream.of(false, true)
                                        .flatMap(
                                                async ->
                                                        Stream.of(
                                                                        "same-success",
                                                                        "same-rejected",
                                                                        "typed-conflict",
                                                                        "policy-conflict")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        mode, async,
                                                                                        kind))));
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

    private static WaitSnapshot waiting(JobHandle handle, String node) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()) {
                        var found =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                wait ->
                                                        wait.phase() == WaitSnapshot.Phase.WAITING
                                                                && wait.attempt()
                                                                        .node()
                                                                        .nodeId()
                                                                        .equals(node))
                                        .findFirst();
                        if (found.isPresent()) return found.orElseThrow();
                        Thread.sleep(1);
                    }
                    var ended = completion.getNow(null);
                    fail(
                            "Expected durable wait " + node + ": " + ended,
                            ended == null ? null : ended.cause());
                    return null;
                });
    }

    private static Map<String, Object> node(String id, List<String> dependencies, Object seed) {
        return Map.of(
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
                                Map.of("seed", seed))));
    }

    private static GraphEvolutionRequest request(
            GraphEvolutionMode mode, String kind, boolean replay) {
        Object seed = 1;
        if (kind.equals("typed-conflict") && replay) seed = 1L;
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            return GraphEvolutionRequest.patch(
                            "shared",
                            kind.equals("same-rejected") ? 7 : 0,
                            GraphPatch.builder()
                                    .replaceNode(
                                            Values.copyOf(node("future", List.of("first"), seed)))
                                    .build())
                    .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var nodes =
                kind.equals("same-rejected")
                        ? List.of(node("a", List.of("b"), seed), node("b", List.of("a"), seed))
                        : List.of(node("unit", List.of(), seed));
        var document = GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes)));
        return new GraphEvolutionRequest(
                        "shared",
                        mode,
                        0,
                        document,
                        Values.empty(),
                        null,
                        null,
                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                        null)
                .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
    }

    private static GraphEvolutionException.Reason rejection(GraphEvolutionMode mode) {
        return mode == GraphEvolutionMode.PATCH_SCOPE
                ? GraphEvolutionException.Reason.REVISION_CONFLICT
                : GraphEvolutionException.Reason.CYCLE;
    }

    private static void ledger(
            JobHandle handle,
            GraphEvolutionMode mode,
            String kind,
            GraphEvolutionUsage original,
            ScopeTopologySnapshot topology) {
        boolean rejected = kind.equals("same-rejected");
        var usage = handle.graphEvolutionUsage().orElseThrow();
        assertEquals(1, usage.proposedOperations());
        assertEquals(1, usage.validationAttempts());
        assertEquals(rejected ? 0 : 1, usage.appliedOperations());
        assertEquals(original.documentBytes(), usage.documentBytes());
        assertEquals(original.generatedNodes(), usage.generatedNodes());
        assertEquals(original.generatedEdges(), usage.generatedEdges());
        assertEquals(original.admittedNodes(), usage.admittedNodes());
        assertEquals(0, usage.reservedCandidateNodes());
        var operations = handle.graphEvolutions(8, 65536).operations();
        assertEquals(1, operations.size());
        var operation = operations.get(0);
        assertEquals("shared", operation.operationId());
        assertEquals(!rejected, operation.accepted());
        assertEquals(
                rejected
                        ? GraphEvolutionSnapshot.Phase.REJECTED
                        : GraphEvolutionSnapshot.Phase.COMPLETED,
                operation.phase());
        assertEquals(
                rejected ? Optional.of(rejection(mode)) : Optional.empty(), operation.reason());
        var current = handle.topologySnapshots().get("/");
        assertEquals(topology.revision(), current.revision());
        assertEquals(topology.retired().keySet(), current.retired().keySet());
        topology.active()
                .forEach(
                        (id, node) -> {
                            var now = current.active().get(id);
                            assertEquals(node.instanceId(), now.instanceId());
                            assertEquals(node.node().identity(), now.node().identity());
                        });
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            publicRepeatedTakeoversReplayOriginalReceiptOrRejectConflictingContentWithoutAnotherAdmission(
                    GraphEvolutionMode mode, boolean async, String kind) throws Exception {
        var plans = new AtomicInteger();
        var waits = new AtomicInteger();
        var factories = new AtomicInteger();
        var executions = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var firstReceipt = new AtomicReference<Values>();
        boolean conflict = kind.endsWith("conflict"), rejected = kind.equals("same-rejected");
        var originalRequest = request(mode, kind, false);
        var replayRequest = request(mode, kind, true);
        if (kind.equals("typed-conflict"))
            assertNotEquals(originalRequest.proposalHash(), replayRequest.proposalHash());
        else assertEquals(originalRequest.proposalHash(), replayRequest.proposalHash());
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                (ResumableTaskFactory)
                                        config -> {
                                            factories.incrementAndGet();
                                            assertEquals(1, config.require("seed", Integer.class));
                                            return context -> {
                                                executions.incrementAndGet();
                                                context.setResult("answer", 42);
                                            };
                                        })
                        .registerVersion(
                                pure(OLD),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    oldCalls.incrementAndGet();
                                                    context.setResult("answer", 11);
                                                })
                        .registerVersion(
                                pure(WAIT),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    if (context.inputOutcomes()
                                                            .containsKey("first"))
                                                        firstReceipt.set(context.input("first"));
                                                    else {
                                                        var source =
                                                                context.inputOutcomes()
                                                                        .get("second");
                                                        assertEquals(
                                                                NodeState.SUCCEEDED,
                                                                source.state());
                                                        if (conflict)
                                                            assertEquals(
                                                                    Optional.of(
                                                                            GraphEvolutionException
                                                                                    .Reason
                                                                                    .IDEMPOTENCY_CONFLICT),
                                                                    GraphEvolutionResult.from(
                                                                                    source.output())
                                                                            .failureReason());
                                                    }
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "dedupe.continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(45),
                                                                    1024));
                                                })
                        .registerVersion(
                                pure(FINAL),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    var source =
                                                            context.inputOutcomes().get("third");
                                                    assertEquals(
                                                            NodeState.SUCCEEDED, source.state());
                                                    assertEquals(
                                                            rejected || conflict
                                                                    ? GraphEvolutionResult.Status
                                                                            .REJECTED
                                                                    : GraphEvolutionResult.Status
                                                                            .COMPLETED,
                                                            GraphEvolutionResult.from(
                                                                            source.output())
                                                                    .status());
                                                    context.setResult("done", 1);
                                                });
        tasks.registerVersion(
                pure(PLAN),
                (ResumableTaskFactory)
                        config -> {
                            boolean replay = config.require("ordinal", Integer.class) > 1;
                            var selected = replay ? replayRequest : originalRequest;
                            return async
                                    ? (AsyncTask)
                                            context -> {
                                                plans.incrementAndGet();
                                                return CompletableFuture.completedStage(
                                                        TaskOutcome.evolving(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                selected));
                                            }
                                    : context -> {
                                        plans.incrementAndGet();
                                        context.requestGraphEvolution(selected);
                                    };
                        });
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxOperationsPerRun(1)
                        .maxValidationAttempts(1)
                        .maxNodesPerProposal(2)
                        .maxTotalNodes(2)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.dedupe")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(limits)
                        .build();
        var laterPolicy =
                kind.equals("policy-conflict")
                        ? GraphEvolutionPolicy.builder(tasks, "handlers.dedupe")
                                .allowTask(UNIT)
                                .modes(Set.of(mode))
                                .limits(limits.toBuilder().maxTotalNodes(3).build())
                                .build()
                        : policy;
        assertEquals(
                kind.equals("policy-conflict"),
                !policy.contractHash().equals(laterPolicy.contractHash()));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "first",
                                List.of(),
                                policy,
                                tasks.bind(PLAN, Values.of("ordinal", 1)))
                        .node("future", List.of("first"), tasks.bind(OLD, Values.empty()))
                        .node("wait1", List.of("first", "future"), tasks.bind(WAIT, Values.empty()))
                        .evolvingNode(
                                "second",
                                List.of("wait1"),
                                laterPolicy,
                                tasks.bind(PLAN, Values.of("ordinal", 2)))
                        .controlledNode(
                                "wait2",
                                List.of("second"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("second")),
                                tasks.bind(WAIT, Values.empty()))
                        .evolvingNode(
                                "third",
                                List.of("wait2"),
                                laterPolicy,
                                tasks.bind(PLAN, Values.of("ordinal", 3)))
                        .node("final", List.of("third"), tasks.bind(FINAL, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("dedupe", "1", "handlers.dedupe", graph, null).graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot saved;
            GraphEvolutionUsage usage;
            ScopeTopologySnapshot topology;
            Optional<java.time.Instant> deadline;
            Values receipt;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.of("durable.dedupe", published)
                                                .withTimeout(Duration.ofSeconds(55))));
                id = handle.id();
                saved = waiting(handle, "wait1");
                usage = handle.graphEvolutionUsage().orElseThrow();
                topology = handle.topologySnapshots().get("/");
                deadline = store.load(id).orElseThrow().deadline();
                assertTrue(deadline.isPresent());
                receipt = firstReceipt.get();
                assertNotNull(receipt);
                assertEquals(
                        rejected
                                ? GraphEvolutionResult.Status.REJECTED
                                : GraphEvolutionResult.Status.COMPLETED,
                        GraphEvolutionResult.from(receipt).status());
                ledger(handle, mode, kind, usage, topology);
                assertEquals(1, plans.get());
                assertEquals(1, waits.get());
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
                    var currentWait = waiting(handle, turn == 0 ? "wait1" : "wait2");
                    assertEquals(saved.waitId(), currentWait.waitId());
                    assertEquals(saved.expiresAt(), currentWait.expiresAt());
                    assertEquals(turn + 2, currentWait.attempt().ownerEpoch());
                    assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    ledger(handle, mode, kind, usage, topology);
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(saved.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(
                                            handle.signal(
                                                    currentWait.event(
                                                            UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (turn == 0) {
                        saved = waiting(handle, "wait2");
                        ledger(handle, mode, kind, usage, topology);
                        await(engine.suspend(id));
                    } else {
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(1, result.result().get("done", Integer.class).get());
                        for (String name : List.of("second", "third")) {
                            var node = handle.nodeSnapshots().get(name);
                            assertEquals(NodeState.SUCCEEDED, node.state());
                            if (!conflict) assertEquals(receipt, result.outputs().get(name));
                            else {
                                var outcome = GraphEvolutionResult.from(result.outputs().get(name));
                                assertEquals(
                                        GraphEvolutionResult.Status.REJECTED, outcome.status());
                                assertEquals(
                                        Optional.of(
                                                GraphEvolutionException.Reason
                                                        .IDEMPOTENCY_CONFLICT),
                                        outcome.failureReason());
                            }
                        }
                        ledger(handle, mode, kind, usage, topology);
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                    }
                    assertEquals(turn + 2, plans.get());
                    assertEquals(2, waits.get());
                    int expected = rejected ? 0 : 1;
                    assertEquals(expected, factories.get());
                    assertEquals(expected, executions.get());
                    assertEquals(
                            rejected || mode != GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                            oldCalls.get());
                }
        }
    }
}
