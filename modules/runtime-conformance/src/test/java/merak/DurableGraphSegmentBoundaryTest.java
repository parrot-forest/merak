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
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class DurableGraphSegmentBoundaryTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .maxMaterializedNodes(3)
                    .build();
    private static final TaskReference SDK = new TaskReference("segment.sdk", "1"),
            WAIT = new TaskReference("segment.wait", "1"),
            TAIL = new TaskReference("segment.tail", "1"),
            LEAF = new TaskReference("segment.leaf", "1"),
            PARENT = new TaskReference("segment.parent", "1");

    private static TaskDescriptor pure(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    static Stream<Arguments> cases() {
        return Stream.of(false, true)
                .flatMap(
                        retired ->
                                Stream.of(
                                                TaskDescriptor.Effect.READ_ONLY,
                                                TaskDescriptor.Effect.WRITE)
                                        .flatMap(
                                                effect ->
                                                        Arrays.stream(
                                                                        GraphEvolutionRequest
                                                                                .FailurePolicy
                                                                                .values())
                                                                .flatMap(
                                                                        policy ->
                                                                                Stream.of(
                                                                                                "pending",
                                                                                                "ack",
                                                                                                "complete",
                                                                                                "sync")
                                                                                        .map(
                                                                                                completion ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        retired,
                                                                                                                        effect,
                                                                                                                        policy,
                                                                                                                        completion)))));
    }

    private static ActorAgentGraph handles(ActorAgentGraph graph, String source, String handler) {
        var nodes = new ArrayList<ActorAgentGraph.Node>();
        for (var node : graph.nodes().values())
            nodes.add(
                    !node.id().equals(handler)
                            ? node
                            : new ActorAgentGraph.Node(
                                    node.id(),
                                    node.dependencies(),
                                    node.pipeline(),
                                    node.bindings(),
                                    node.executionPolicy(),
                                    new NodeControls(
                                            Map.of(), JoinPolicy.ALL_TERMINAL, Set.of(source)),
                                    node.fanOuts(),
                                    node.loops(),
                                    node.evolutionPolicy()));
        return graph.withNodes(nodes);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()
                            && handle.waitSnapshots().values().stream()
                                    .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING))
                        Thread.sleep(1);
                });
        assertFalse(completion.isDone(), () -> String.valueOf(completion.getNow(null)));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static Values object(Object raw) {
        return raw instanceof Values values ? values : Values.copyOf((Map<String, Object>) raw);
    }

    private static boolean effectCompleted(
            StoredRun run, AttemptIdentity attempt, boolean successful) {
        var owner = object(run.checkpoint().get("owner").orElseThrow());
        var history = owner.get("effectHistory").map(DurableGraphSegmentBoundaryTest::object);
        if (history.isEmpty()) return false;
        for (var raw : history.orElseThrow().require("entries", List.class)) {
            var entry = object(raw);
            var identity = object(entry.get("attempt").orElseThrow());
            if (!identity.require("id", String.class).equals(attempt.id().toString())) continue;
            var local = object(entry.get("local").orElseThrow());
            return local.require("ended", Boolean.class)
                    && local.require("actorStopped", Boolean.class)
                    && ((Number) local.get("workers").orElseThrow()).longValue() == 0
                    && (successful
                            || ((Number) local.get("unprovenWrites").orElseThrow()).longValue()
                                    == 0)
                    && local.require("operations", List.class).stream()
                            .map(DurableGraphSegmentBoundaryTest::object)
                            .allMatch(row -> ((Values) row).require("completed", Boolean.class));
        }
        return false;
    }

    private static boolean hasRecoveryView(StoredRun run, AttemptIdentity attempt) {
        if (attempt == null) return false;
        var owner = object(run.checkpoint().get("owner").orElseThrow());
        var effects = object(owner.get("effectHistory").orElseThrow());
        for (var raw : effects.require("entries", List.class)) {
            var entry = object(raw);
            if (object(entry.get("attempt").orElseThrow())
                            .require("id", String.class)
                            .equals(attempt.id().toString())
                    && !entry.require("recoveryView", List.class).isEmpty()) return true;
        }
        return false;
    }

    private static MerakEngine engine(JdbcRunStore store, GraphRegistry graphs) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, graphs))
                        .build());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void publicTakeoverCannotInventSettlementForAnOldDirectOrRetiredSdk(
            boolean retired,
            TaskDescriptor.Effect effect,
            GraphEvolutionRequest.FailurePolicy failurePolicy,
            String completion)
            throws Exception {
        var sdk = new CompletableFuture<TaskOutcome>();
        var intentReady = new CompletableFuture<Void>();
        if (!completion.equals("pending")) intentReady.complete(null);
        var started = new CompletableFuture<Void>();
        var control = new AtomicReference<AsyncTaskControl>();
        var original = new AtomicReference<AttemptIdentity>();
        var sdkCalls = new AtomicInteger();
        var waitCalls = new AtomicInteger();
        var plans = new AtomicInteger();
        var factories = new AtomicInteger();
        var queries = new AtomicInteger();
        class SdkFactory implements ResumableTaskFactory, StopRecoveryTaskFactory {
            @Override
            public Task apply(Values configuration) {
                if (completion.equals("sync"))
                    return context -> {
                        original.set(context.attemptIdentity().orElseThrow());
                        context.state()
                                .compareAndSet(
                                        "segment.intent",
                                        0,
                                        Values.of(
                                                "attempt",
                                                context.attemptIdentity()
                                                        .orElseThrow()
                                                        .id()
                                                        .toString()))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                        sdkCalls.incrementAndGet();
                        started.complete(null);
                    };
                return (AsyncTask)
                        context -> {
                            control.set(context.control());
                            original.set(context.attemptIdentity());
                            return intentReady
                                    .thenCompose(
                                            ready ->
                                                    context.state()
                                                            .compareAndSet(
                                                                    "segment.intent",
                                                                    0,
                                                                    Values.of(
                                                                            "attempt",
                                                                            context.attemptIdentity()
                                                                                    .id()
                                                                                    .toString())))
                                    .thenCompose(
                                            ignored -> {
                                                sdkCalls.incrementAndGet();
                                                started.complete(null);
                                                return sdk;
                                            });
                        };
            }

            @Override
            public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {
                assertEquals(original.get(), request.attempt());
                assertEquals(
                        original.get().id().toString(),
                        request.checkpoint()
                                .taskStates()
                                .get("segment.intent")
                                .data()
                                .require("attempt", String.class));
            }

            @Override
            public CompletionStage<StopRecoveryStatus> recoverStop(
                    Values configuration, StopRecoveryContext context) {
                queries.incrementAndGet();
                return CompletableFuture.completedFuture(StopRecoveryStatus.UNKNOWN);
            }
        }
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        SDK,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        effect == TaskDescriptor.Effect.WRITE
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                new SdkFactory())
                        .registerVersion(
                                pure(WAIT),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    waitCalls.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "segment.release",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(25),
                                                                    1024));
                                                })
                        .registerVersion(
                                pure(LEAF),
                                (ResumableTaskFactory)
                                        ignored -> {
                                            factories.incrementAndGet();
                                            return context -> {
                                                assertEquals(Values.empty(), context.parameters());
                                                context.setResult("answer", 42);
                                            };
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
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
                                                        "fresh",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        LEAF.type(),
                                                                        "version",
                                                                        LEAF.version())))))));
        var request =
                GraphEvolutionRequest.continueWith("tail", document, Values.empty())
                        .withFailurePolicy(failurePolicy);
        tasks.registerVersion(
                pure(TAIL),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    plans.incrementAndGet();
                                    context.requestGraphEvolution(request);
                                });
        var sdkGraph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "sdk",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofSeconds(1),
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                tasks.bind(SDK, Values.empty()))
                        .build();
        var builder = ActorAgentGraph.builder();
        String prior;
        if (retired) {
            prior = "old.scope";
            var definition =
                    new FanOutDefinition(
                            "old",
                            sdkGraph,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            tasks.registerVersion(
                    pure(PARENT),
                    (ResumableTaskFactory)
                            ignored ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "old",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty())))));
            builder.fanOutNode(prior, List.of(), definition, tasks.bind(PARENT, Values.empty()));
        } else {
            prior = "sdk";
            builder.policyNode(
                    "sdk",
                    List.of(),
                    sdkGraph.nodes().get("sdk").executionPolicy(),
                    tasks.bind(SDK, Values.empty()));
        }
        var graph =
                builder.node("gate", List.of(prior), tasks.bind(WAIT, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of("gate"),
                                policy,
                                tasks.bind(TAIL, Values.empty()))
                        .build();
        if (!retired) graph = handles(graph, prior, "gate");
        var graphs = new GraphRegistry();
        var published = graphs.publish("segment.boundary", "1", "handlers.1", graph, null);
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot oldWait;
            try (var owner = engine(store, graphs)) {
                try {
                    var handle =
                            owner.submitDurable(
                                            MerakJob.of("segment.recovered", published.graph())
                                                    .withParameters(Values.of("private.parent", 7))
                                                    .withTimeout(Duration.ofSeconds(30)))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS);
                    id = handle.id();
                    if (completion.equals("pending")) {
                        // 先确认无intent的恢复视图已经持久化，再允许原任务写入自身intent。
                        assertTimeoutPreemptively(
                                Duration.ofSeconds(5),
                                () -> {
                                    while (!hasRecoveryView(
                                            store.load(id).orElseThrow(), original.get()))
                                        Thread.sleep(1);
                                });
                        intentReady.complete(null);
                    }
                    started.get(5, TimeUnit.SECONDS);
                    oldWait = waiting(handle);
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(5),
                            () -> {
                                while (owner.resourceStatistics().reservedNodeCells() != 0
                                        || owner.runningTaskCount() != 0) Thread.sleep(1);
                            });
                    if (completion.equals("ack"))
                        assertTrue(control.get().acknowledgeCancellation());
                    if (completion.equals("complete"))
                        assertTrue(sdk.complete(TaskOutcome.empty()));
                    if (!completion.equals("pending"))
                        assertTimeoutPreemptively(
                                Duration.ofSeconds(5),
                                () -> {
                                    while (owner.asyncOperationStatistics().inFlight() != 0)
                                        Thread.sleep(1);
                                });
                    owner.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    if (!completion.equals("pending")) {
                        boolean successful =
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity()
                                                                        .equals(
                                                                                original.get()
                                                                                        .node())
                                                                && node.state()
                                                                        == NodeState.SUCCEEDED);
                        assertEquals(completion.equals("sync"), successful);
                        assertTrue(
                                effectCompleted(
                                        store.load(id).orElseThrow(), original.get(), successful),
                                () ->
                                        "Suspension lost confirmed SDK facts: "
                                                + object(
                                                                store.load(id)
                                                                        .orElseThrow()
                                                                        .checkpoint()
                                                                        .get("owner")
                                                                        .orElseThrow())
                                                        .get("effectHistory"));
                    }
                } finally {
                    if (control.get() != null && !completion.equals("pending"))
                        control.get().acknowledgeCancellation();
                }
            }
            try (var owner = engine(store, graphs)) {
                var handle = owner.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(oldWait.waitId(), wait.waitId());
                assertEquals(2, wait.attempt().ownerEpoch());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(oldWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                boolean settled = !completion.equals("pending");
                if (settled) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                } else if (failurePolicy == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                    assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
                    assertEquals(
                            Optional.of(GraphEvolutionException.Reason.STOP_NOT_CONFIRMED),
                            receipt.failureReason());
                } else {
                    assertTrue(result.isFailed());
                    assertEquals(
                            GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                }
                assertEquals(1, sdkCalls.get());
                assertEquals(1, waitCalls.get());
                assertEquals(1, plans.get());
                assertEquals(settled ? 1 : 0, factories.get());
                assertEquals(0, queries.get());
                assertEquals(
                        settled ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        settled ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().continuationSegments());
                assertEquals(
                        result.isSucceed() ? RunState.SUCCEEDED : RunState.FAILED,
                        store.load(id).orElseThrow().state());
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (owner.resourceStatistics().admittedNodes() != 0
                                    || owner.resourceStatistics().retainedAttemptRecords() != 0)
                                Thread.sleep(1);
                        });
            }
        } finally {
            if (control.get() != null) control.get().acknowledgeCancellation();
            sdk.complete(TaskOutcome.empty());
        }
    }
}
