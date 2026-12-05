package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimeGraphSegmentBoundaryTest {
    private static final TaskReference SDK = new TaskReference("segment.sdk", "1"),
            LEAF = new TaskReference("segment.leaf", "1");

    static Stream<Arguments> sdkCases() {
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
                                                                                                "complete")
                                                                                        .map(
                                                                                                completion ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        retired,
                                                                                                                        effect,
                                                                                                                        policy,
                                                                                                                        completion)))));
    }

    private static ActorAgentGraph handleFailure(
            ActorAgentGraph graph, String source, String handler) {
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

    static Stream<Arguments> retryCases() {
        return Stream.of(TaskDescriptor.Effect.READ_ONLY, TaskDescriptor.Effect.WRITE)
                .flatMap(
                        effect ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of("pending", "ack", "complete")
                                                                .map(
                                                                        completion ->
                                                                                Arguments.of(
                                                                                        effect,
                                                                                        policy,
                                                                                        completion))));
    }

    @ParameterizedTest
    @MethodSource("retryCases")
    void aSuccessfulRetryDoesNotSettleThePreviousAttemptsSdk(
            TaskDescriptor.Effect effect,
            GraphEvolutionRequest.FailurePolicy failurePolicy,
            String completion)
            throws Exception {
        var old = new CompletableFuture<TaskOutcome>();
        var oldControl = new CompletableFuture<AsyncTaskControl>();
        var reply = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        SDK,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.IDEMPOTENT),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    if (calls.incrementAndGet() == 1) {
                                                        oldControl.complete(context.control());
                                                        return old;
                                                    }
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.empty());
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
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
                GraphEvolutionRequest.continueWith("retry.tail", document, Values.empty())
                        .withFailurePolicy(failurePolicy);
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofSeconds(5),
                        Set.of(RetryPolicy.FailureKind.TIMEOUT));
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "sdk",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(200), Duration.ZERO, retry),
                                tasks.bind(SDK, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of("sdk"),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    entered.countDown();
                                                    return reply;
                                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(2).build())) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("segment.retry", graph)
                                        .withTimeout(Duration.ofSeconds(10)));
                var control = oldControl.get(5, TimeUnit.SECONDS);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var node =
                        handle.nodeSnapshots().values().stream()
                                .filter(snapshot -> snapshot.identity().nodeId().equals("sdk"))
                                .findFirst()
                                .orElseThrow();
                assertEquals(NodeState.SUCCEEDED, node.state());
                assertEquals(2, node.attemptsStarted());
                if (completion.equals("ack")) assertTrue(control.acknowledgeCancellation());
                if (completion.equals("complete")) assertTrue(old.complete(TaskOutcome.empty()));
                boolean settled = !completion.equals("pending");
                reply.complete(TaskOutcome.evolving(Values.empty(), Values.empty(), request));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (settled) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.getInteger("answer").get());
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
                assertEquals(2, calls.get());
                assertEquals(settled ? 1 : 0, factories.get());
                assertEquals(
                        settled ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().continuationSegments());
            } finally {
                if (oldControl.isDone()) oldControl.join().acknowledgeCancellation();
                old.complete(TaskOutcome.empty());
                reply.complete(TaskOutcome.empty());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("sdkCases")
    void aTerminalNodeOrClosedChildScopeRequiresSdkSettlementBeforeTailAdmission(
            boolean retired,
            TaskDescriptor.Effect effect,
            GraphEvolutionRequest.FailurePolicy failurePolicy,
            String completion)
            throws Exception {
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var factories = new AtomicInteger();
        var sdkCalls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var reply = new CompletableFuture<TaskOutcome>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        SDK,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        TaskDescriptor.Recovery.IDEMPOTENT),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    sdkCalls.incrementAndGet();
                                                    control.set(context.control());
                                                    return sdk;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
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
        var proposal =
                GraphEvolutionRequest.continueWith("tail", document, Values.empty())
                        .withFailurePolicy(failurePolicy);
        var sdkGraph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "sdk",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(200), Duration.ZERO, RetryPolicy.none()),
                                tasks.bind(SDK, Values.empty()))
                        .build();
        var builder = ActorAgentGraph.builder();
        String prior;
        if (retired) {
            prior = "old.scope";
            var children =
                    new FanOutDefinition(
                            "old",
                            sdkGraph,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL);
            builder.fanOutNode(
                    prior,
                    List.of(),
                    children,
                    () ->
                            context ->
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    "old",
                                                    List.of(
                                                            new FanOutItem(
                                                                    "one", Values.empty())))));
        } else {
            prior = "sdk";
            builder.policyNode(
                    "sdk",
                    List.of(),
                    sdkGraph.nodes().get("sdk").executionPolicy(),
                    tasks.bind(SDK, Values.empty()));
        }
        builder.evolvingNode(
                "planner",
                List.of(prior),
                policy,
                () ->
                        (AsyncTask)
                                context -> {
                                    entered.countDown();
                                    return reply;
                                });
        var graph = retired ? builder.build() : handleFailure(builder.build(), prior, "planner");
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("segment.pending", graph)
                                        .withTimeout(Duration.ofSeconds(10)));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.resourceStatistics().reservedNodeActors() != 1
                                    || engine.runningTaskCount() != 0) Thread.sleep(1);
                        });
                assertEquals(2, engine.asyncOperationStatistics().inFlight());
                assertTrue(
                        handle.nodeSnapshots().values().stream()
                                .anyMatch(
                                        node ->
                                                node.identity().nodeId().equals("sdk")
                                                        && node.state() == NodeState.TIMED_OUT));
                boolean settled = !completion.equals("pending");
                if (completion.equals("ack")) assertTrue(control.get().acknowledgeCancellation());
                if (completion.equals("complete")) assertTrue(sdk.complete(TaskOutcome.empty()));
                if (settled)
                    assertTimeoutPreemptively(
                            Duration.ofSeconds(5),
                            () -> {
                                while (engine.asyncOperationStatistics().inFlight() != 1)
                                    Thread.sleep(1);
                            });
                reply.complete(TaskOutcome.evolving(Values.empty(), Values.empty(), proposal));
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (settled) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.getInteger("answer").get());
                    assertTrue(
                            GraphEvolutionResult.from(result.outputs().get("planner")).succeeded());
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
                assertEquals(settled ? 1 : 0, factories.get());
                assertEquals(1, sdkCalls.get());
                assertEquals(
                        settled ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        settled ? 1 : 0,
                        handle.graphEvolutionUsage().orElseThrow().continuationSegments());
            } finally {
                if (control.get() != null) control.get().acknowledgeCancellation();
                sdk.complete(TaskOutcome.empty());
                reply.complete(TaskOutcome.empty());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void normalSynchronousWritesCanContinueWithoutClaimingTheyHadNoEffect(boolean retired)
            throws Exception {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        SDK,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT),
                                ignored -> context -> calls.incrementAndGet())
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> context.setResult("answer", 42);
                                });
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
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .build();
        var builder = ActorAgentGraph.builder();
        String prior;
        if (retired) {
            prior = "old.scope";
            var child =
                    ActorAgentGraph.builder()
                            .node("sdk", List.of(), tasks.bind(SDK, Values.empty()))
                            .build();
            builder.fanOutNode(
                    prior,
                    List.of(),
                    new FanOutDefinition(
                            "old",
                            child,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL),
                    () ->
                            context ->
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    "old",
                                                    List.of(
                                                            new FanOutItem(
                                                                    "one", Values.empty())))));
        } else {
            prior = "sdk";
            builder.node("sdk", List.of(), tasks.bind(SDK, Values.empty()));
        }
        var graph =
                builder.evolvingNode(
                                "planner",
                                List.of(prior),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.continueWith(
                                                                "tail", document, Values.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            for (int run = 1; run <= 12; run++) {
                var result =
                        engine.submit(MerakJob.of("segment.completed.write", graph))
                                .completion()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.getInteger("answer").get());
                assertEquals(run, calls.get());
                assertEquals(run, factories.get());
            }
        }
    }

    @Test
    void unfinishedSdkInAnIndependentSiblingScopeDoesNotBlockTheLocalTail() throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var sdk = new CompletableFuture<AsyncTaskControl>();
        var fresh = new CountDownLatch(1);
        var factories = new AtomicInteger();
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
        var proposal = GraphEvolutionRequest.continueWith("local.tail", document, Values.empty());
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        SDK,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    if (context.parameters()
                                                            .require("noise", Boolean.class)) {
                                                        sdk.complete(context.control());
                                                        return pending;
                                                    }
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    proposal));
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        LEAF,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> {
                                        context.setResult("answer", 42);
                                        fresh.countDown();
                                    };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .build();
        var child =
                ActorAgentGraph.builder()
                        .evolvingNode("choice", List.of(), policy, tasks.bind(SDK, Values.empty()))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "items",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.COLLECT_ALL),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "noise",
                                                                                Values.of(
                                                                                        "noise",
                                                                                        true)),
                                                                        new FanOutItem(
                                                                                "runner",
                                                                                Values.of(
                                                                                        "noise",
                                                                                        false))))))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .maxMaterializedNodes(3)
                                .build())) {
            try {
                var handle = engine.submit(MerakJob.of("segment.sibling", graph));
                sdk.get(5, TimeUnit.SECONDS);
                assertTrue(fresh.await(5, TimeUnit.SECONDS));
                assertFalse(handle.completion().toCompletableFuture().isDone());
                assertEquals(1, factories.get());
                assertEquals(1, engine.asyncOperationStatistics().inFlight());
                pending.complete(TaskOutcome.empty());
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        FanOutResult.from(result.outputs().get("items")).items().stream()
                                .filter(item -> item.key().equals("runner"))
                                .findFirst()
                                .orElseThrow()
                                .result()
                                .require("answer", Integer.class));
            } finally {
                if (sdk.isDone()) sdk.join().acknowledgeCancellation();
                pending.complete(TaskOutcome.empty());
            }
        }
    }
}
