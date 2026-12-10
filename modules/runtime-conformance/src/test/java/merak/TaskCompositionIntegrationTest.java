package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TaskCompositionIntegrationTest {
    private static final TaskReference PUBLIC = new TaskReference("tool.public", "1");
    private static final MerakConfigurator SINGLE =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .build();

    private static TaskBinding task(String name, Function<Values, ? extends Task> factory) {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference(name, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        return new TaskRegistry()
                .registerVersion(descriptor, factory)
                .bind(descriptor.reference(), Values.empty());
    }

    private static TaskRegistry registry(ActorAgentGraph child, AtomicInteger calls) {
        var composition =
                new FanOutDefinition(
                        "private.body",
                        child,
                        new FanOutLimits(1, 100, 8, 1, 65536, 65536),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        var descriptor =
                new TaskDescriptor(
                        PUBLIC,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        return new TaskRegistry()
                .registerComposedVersion(
                        descriptor,
                        composition,
                        configuration ->
                                context -> {
                                    calls.incrementAndGet();
                                    context.setResult("parentPrivate", "not-exported");
                                    context.requestFanOut(
                                            new FanOutRequest(
                                                    composition.name(),
                                                    List.of(
                                                            new FanOutItem(
                                                                    "call", configuration))));
                                });
    }

    private static ActorAgentGraph child() {
        return ActorAgentGraph.builder()
                .node(
                        "invoke",
                        List.of(),
                        task(
                                "private.invoke",
                                ignored ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.completedStage(
                                                                TaskOutcome.result(
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "value",
                                                                                        context.parameters()
                                                                                                .require(
                                                                                                        "value",
                                                                                                        Integer
                                                                                                                .class),
                                                                                        "private",
                                                                                        "internal-only"))))))
                .output("value", ValueBinding.required(ValueReference.result("invoke", "value")))
                .build();
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0
                                && engine.asyncOperationStatistics().inFlight() == 0);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    @Test
    void dynamicallyGeneratedCompositionExportsOnlyExplicitResultAndFeedsOrdinarySuccessors()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks = registry(child(), calls);
        var capture = new TaskReference("capture", "1");
        tasks.registerVersion(
                new TaskDescriptor(
                        capture,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context -> {
                            assertEquals(
                                    Set.of("value"),
                                    context.input("runtime.tool").asMap().keySet());
                            assertEquals(
                                    42, context.inheritedResult().require("value", Integer.class));
                            context.setResult("answer", 42);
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
                                                        "runtime.tool",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        PUBLIC.type(),
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of("value", 42)))),
                                                Map.of(
                                                        "id",
                                                        "runtime.after",
                                                        "dependsOn",
                                                        List.of("runtime.tool"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        capture.type(),
                                                                        "version",
                                                                        "1")))))));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(PUBLIC)
                        .allowTask(capture)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "new.graph",
                                                                document,
                                                                Values.empty())))
                        .node(
                                "after",
                                List.of("planner"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        GraphEvolutionResult.from(
                                                                        context.input("planner"))
                                                                .result()
                                                                .require("answer", Integer.class)))
                        .build();
        assertEquals(0, calls.get());
        try (var engine = MerakEngine.createAndStart(SINGLE)) {
            var handle = engine.submit(MerakJob.of("composed.generated", graph));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, calls.get());
            assertEquals(5, handle.nodeSnapshots().size());
            assertEquals(1, handle.fanOutSnapshots().size());
            released(engine);
        }
    }

    @Test
    void singleChildExportsParticipateInNodeBindingsAndOutputSchema() throws Exception {
        var calls = new AtomicInteger();
        var tasks = registry(child(), calls);
        var bindings =
                NodeBindings.builder()
                        .output(
                                "renamed",
                                ValueBinding.required(ValueReference.localResult("value")))
                        .outputSchema(
                                ConfigurationSchema.of(
                                        "{\"type\":\"object\",\"required\":[\"renamed\"],\"properties\":{\"renamed\":{\"const\":42}},\"additionalProperties\":false}"))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .boundNode(
                                "call",
                                List.of(),
                                bindings,
                                tasks.bind(PUBLIC, Values.of("value", 42)))
                        .node(
                                "after",
                                List.of("call"),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    Set.of("renamed"),
                                                    context.input("call").asMap().keySet());
                                            context.setResult(
                                                    "answer",
                                                    context.input("call")
                                                            .require("renamed", Integer.class));
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(SINGLE)) {
            var result = engine.submit(MerakJob.of("bound.composition", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertTrue(result.result().get("private").isEmpty());
            assertTrue(result.result().get("parentPrivate").isEmpty());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void wrongCardinalityNeverRunsPrivateFactories(int count) throws Exception {
        var entered = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "invoke",
                                List.of(),
                                task(
                                        "private.invoke",
                                        ignored -> {
                                            entered.incrementAndGet();
                                            return context -> {};
                                        }))
                        .projectOutput()
                        .build();
        var definition =
                new FanOutDefinition(
                        "one",
                        child,
                        new FanOutLimits(1, 10, 8, 1, 4096, 4096),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        var items = new ArrayList<FanOutItem>();
        for (int i = 0; i < count; i++) items.add(new FanOutItem("i" + i, Values.empty()));
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "call",
                                List.of(),
                                definition,
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest("one", items)))
                        .build();
        try (var engine = MerakEngine.createAndStart(SINGLE)) {
            assertTrue(engine.submit(MerakJob.of("bad.cardinality", graph)).await().isFailed());
            assertEquals(0, entered.get());
            released(engine);
        }
    }

    @Test
    void childFailureAndOversizedExportsNeverPublishPartialParentResults() throws Exception {
        for (boolean fail : List.of(false, true)) {
            var next = new AtomicInteger();
            var child =
                    ActorAgentGraph.builder()
                            .node(
                                    "invoke",
                                    List.of(),
                                    task(
                                            "private.invoke",
                                            ignored ->
                                                    context -> {
                                                        context.setResult(
                                                                "value", "x".repeat(70000));
                                                        if (fail)
                                                            throw new IllegalStateException(
                                                                    "child failed");
                                                    }))
                            .output(
                                    "value",
                                    ValueBinding.required(ValueReference.result("invoke", "value")))
                            .build();
            var tasks = registry(child, new AtomicInteger());
            var graph =
                    ActorAgentGraph.builder()
                            .node("call", List.of(), tasks.bind(PUBLIC, Values.empty()))
                            .node("after", List.of("call"), () -> context -> next.incrementAndGet())
                            .build();
            try (var engine = MerakEngine.createAndStart(SINGLE)) {
                var result = engine.submit(MerakJob.of("failed.composition", graph)).await();
                assertTrue(result.isFailed());
                assertEquals(0, next.get());
                assertTrue(result.result().get("parentPrivate").isEmpty());
                assertTrue(
                        result.outputs().get("call") == null
                                || result.outputs().get("call").asMap().isEmpty());
                released(engine);
            }
        }
    }

    @Test
    void cancellationDuringPrivateAsyncWorkDiscardsLateResultAndReleasesOriginalResources()
            throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var next = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "invoke",
                                List.of(),
                                task(
                                        "private.invoke",
                                        ignored ->
                                                (AsyncTask)
                                                        context -> {
                                                            context.onCancellation(
                                                                    context
                                                                            ::acknowledgeCancellation);
                                                            entered.countDown();
                                                            return pending;
                                                        }))
                        .output(
                                "value",
                                ValueBinding.required(ValueReference.result("invoke", "value")))
                        .build();
        var tasks = registry(child, new AtomicInteger());
        var graph =
                ActorAgentGraph.builder()
                        .node("call", List.of(), tasks.bind(PUBLIC, Values.empty()))
                        .node("after", List.of("call"), () -> context -> next.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart(SINGLE)) {
            var handle = engine.submit(MerakJob.of("cancel.composition", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            released(engine);
            var snapshot = handle.nodeSnapshots();
            pending.complete(TaskOutcome.result(Values.of("value", 42)));
            assertEquals(snapshot, handle.nodeSnapshots());
            assertEquals(0, next.get());
        }
    }

    @Test
    void originalDurableFanOutPersistsPrivateWaitAndExportsOnceAfterResume() throws Exception {
        var calls = new AtomicInteger();
        var waits = new AtomicInteger();
        var invokes = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "approve",
                                List.of(),
                                task(
                                        "private.approve",
                                        ignored ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "approve.tool",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(20),
                                                                    1024));
                                                }))
                        .node(
                                "invoke",
                                List.of("approve"),
                                task(
                                        "private.invoke",
                                        ignored ->
                                                context -> {
                                                    invokes.incrementAndGet();
                                                    context.setResult("value", 42);
                                                    context.setResult("private", "hidden");
                                                }))
                        .output(
                                "value",
                                ValueBinding.required(ValueReference.result("invoke", "value")))
                        .build();
        var tasks = registry(child, calls);
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "composed",
                                "1",
                                "host.1",
                                ActorAgentGraph.builder()
                                        .node("call", List.of(), tasks.bind(PUBLIC, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            UUID waitId;
            try (var engine =
                    MerakEngine.createAndStart(
                            SINGLE.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(MerakJob.of("durable.composition", graph))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                waitId = waiting(handle).waitId();
                assertEquals(0, invokes.get());
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            SINGLE.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(waitId, wait.waitId());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("value", Integer.class).get());
                assertEquals(Set.of("value"), result.outputs().get("call").asMap().keySet());
                assertEquals(1, calls.get());
                assertEquals(1, waits.get());
                assertEquals(1, invokes.get());
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                released(engine);
            }
        }
    }
}
