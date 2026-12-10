package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class DurableGraphSegmentExportTest {
    private static final TaskReference STEP = new TaskReference("segment.export.step", "1"),
            START = new TaskReference("segment.export.start", "1");

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static GraphDocument document(String id, String action) {
        if (action.equals("collision"))
            return GraphDocument.of(
                    Values.copyOf(
                            Map.of(
                                    "schemaVersion",
                                    1,
                                    "nodes",
                                    List.of(
                                            Map.of(
                                                    "id",
                                                    "composite",
                                                    "dependsOn",
                                                    List.of("leaf"),
                                                    "inheritEvolution",
                                                    true,
                                                    "tasks",
                                                    List.of(
                                                            Map.of(
                                                                    "type",
                                                                    STEP.type(),
                                                                    "version",
                                                                    STEP.version(),
                                                                    "config",
                                                                    Map.of("action", "tail")))),
                                            Map.of(
                                                    "id",
                                                    "leaf",
                                                    "tasks",
                                                    List.of(
                                                            Map.of(
                                                                    "type",
                                                                    STEP.type(),
                                                                    "version",
                                                                    STEP.version(),
                                                                    "config",
                                                                    Map.of(
                                                                            "action",
                                                                            "prior"))))))));
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                id,
                                                "inheritEvolution",
                                                true,
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                STEP.type(),
                                                                "version",
                                                                STEP.version(),
                                                                "config",
                                                                Map.of("action", action))))))));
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
        assertFalse(completion.isDone());
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    @ParameterizedTest
    @ValueSource(strings = {"subgraph", "rewrite", "business", "forged", "tail", "collision"})
    void restoredTailExportsKeepTheOriginalControlProvenanceAndBusinessOutput(String action)
            throws Exception {
        var calls = new AtomicInteger();
        var plans = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(STEP),
                                (ResumableTaskFactory)
                                        configuration ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    String kind =
                                                            configuration.require(
                                                                    "action", String.class);
                                                    switch (kind) {
                                                        case "leaf" -> {
                                                            context.setOutput("value", 42);
                                                            context.setResult("answer", 42);
                                                        }
                                                        case "prior" -> {
                                                            context.setOutput("value", 7);
                                                            context.setResult("answer", 7);
                                                        }
                                                        case "business" ->
                                                                context.setOutput(
                                                                        GraphEvolutionResult
                                                                                .OUTPUT_KEY,
                                                                        "ordinary business data");
                                                        case "forged" ->
                                                                context.setOutput(
                                                                        GraphEvolutionResult
                                                                                .OUTPUT_KEY,
                                                                        new GraphEvolutionResult(
                                                                                        "inner",
                                                                                        GraphEvolutionMode
                                                                                                .CONTINUE_WITH_GRAPH,
                                                                                        document(
                                                                                                        "leaf",
                                                                                                        "leaf")
                                                                                                .contentHash(),
                                                                                        Values
                                                                                                .empty(),
                                                                                        Values
                                                                                                .empty(),
                                                                                        merak.api
                                                                                                .GraphEvolutionResult
                                                                                                .Status
                                                                                                .COMPLETED,
                                                                                        java.util
                                                                                                .Optional
                                                                                                .empty())
                                                                                .toValues()
                                                                                .get(
                                                                                        GraphEvolutionResult
                                                                                                .OUTPUT_KEY)
                                                                                .orElseThrow());
                                                        case "subgraph" ->
                                                                context.requestGraphEvolution(
                                                                        GraphEvolutionRequest
                                                                                .subgraph(
                                                                                        "inner",
                                                                                        document(
                                                                                                "leaf",
                                                                                                "leaf"),
                                                                                        Values
                                                                                                .empty()));
                                                        case "rewrite" ->
                                                                context.requestGraphEvolution(
                                                                        GraphEvolutionRequest
                                                                                .rewriteSelf(
                                                                                        "inner",
                                                                                        document(
                                                                                                "leaf",
                                                                                                "leaf"),
                                                                                        Values
                                                                                                .empty()));
                                                        case "tail" ->
                                                                context.requestGraphEvolution(
                                                                        GraphEvolutionRequest
                                                                                .continueWith(
                                                                                        "inner",
                                                                                        document(
                                                                                                "leaf",
                                                                                                "leaf"),
                                                                                        Values
                                                                                                .empty()));
                                                        default -> throw new AssertionError(kind);
                                                    }
                                                    if (Set.of("leaf", "business", "forged")
                                                            .contains(kind))
                                                        context.requestEventWait(
                                                                new WaitRequest(
                                                                        "segment.export",
                                                                        Values.empty(),
                                                                        ConfigurationSchema
                                                                                .anyObject(),
                                                                        Duration.ofSeconds(30),
                                                                        1024));
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(STEP)
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        GraphEvolutionMode.REWRITE_SELF))
                        .allowNestedEvolution(true)
                        .build();
        tasks.registerVersion(
                pure(START),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    plans.incrementAndGet();
                                    context.requestGraphEvolution(
                                            GraphEvolutionRequest.continueWith(
                                                    "outer",
                                                    document("composite", action),
                                                    Values.empty()));
                                });
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "segment.export",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                tasks.bind(START, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .maxMaterializedNodes(1)
                        .build();
        try (var store = new JdbcRunStore(database)) {
            UUID id;
            WaitSnapshot before;
            GraphEvolutionUsage usage;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("segment.export", graph)
                                                .withTimeout(Duration.ofSeconds(35)))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                before = waiting(handle);
                usage = handle.graphEvolutionUsage().orElseThrow();
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(before.waitId(), wait.waitId());
                assertEquals(
                        usage.appliedOperations(),
                        handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(before.event(UUID.randomUUID(), Values.empty()))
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
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                boolean tail = Set.of("tail", "collision").contains(action);
                var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                assertEquals(
                        Set.of(tail ? "leaf" : "composite"), receipt.outputs().asMap().keySet());
                var output =
                        merak.internal.ExpansionValues.fromDocument(
                                receipt.outputs().get(tail ? "leaf" : "composite").orElseThrow());
                if (action.equals("business"))
                    assertEquals(
                            "ordinary business data",
                            output.require(GraphEvolutionResult.OUTPUT_KEY, String.class));
                else if (action.equals("forged"))
                    assertEquals(
                            GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                            GraphEvolutionResult.from(output).mode());
                else if (tail) {
                    assertEquals(42, output.require("value", Integer.class));
                    assertEquals(Values.of("answer", 42), receipt.result());
                } else
                    assertEquals(
                            42,
                            GraphEvolutionResult.from(output)
                                    .result()
                                    .require("answer", Integer.class));
                assertEquals(1, plans.get());
                assertEquals(
                        action.equals("collision")
                                ? 3
                                : Set.of("business", "forged").contains(action) ? 1 : 2,
                        calls.get());
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
            }
        }
    }
}
