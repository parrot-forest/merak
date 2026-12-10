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
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class DurableGraphContinuationBudgetTest {
    private static final TaskReference STEP = new TaskReference("continuation.durable.step", "1"),
            WAIT = new TaskReference("continuation.durable.wait", "1");
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .build();

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static GraphDocument document(int remaining) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "gate",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                WAIT.type(),
                                                                "version",
                                                                WAIT.version()))),
                                        Map.of(
                                                "id",
                                                "next",
                                                "dependsOn",
                                                List.of("gate"),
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
                                                                Map.of(
                                                                        "remaining",
                                                                        remaining))))))));
    }

    private static void eventually(BooleanSupplier test) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!test.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        eventually(
                () ->
                        completion.isDone()
                                || handle.waitSnapshots().values().stream()
                                        .anyMatch(
                                                wait ->
                                                        wait.phase()
                                                                == WaitSnapshot.Phase.WAITING));
        assertFalse(completion.isDone(), "Generated segment ended before its checkpoint wait");
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static Stream<Arguments> cases() {
        return Stream.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH, GraphEvolutionMode.REWRITE_SELF)
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of("mode", "operations", "nodes")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        policy,
                                                                                        kind))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void takeoverPreservesTwoAcceptedSegmentsAndRejectsTheThirdWithoutResettingBudget(
            GraphEvolutionMode mode, GraphEvolutionRequest.FailurePolicy failurePolicy, String kind)
            throws Exception {
        var planners = new AtomicInteger();
        var waits = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(WAIT),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    assertEquals(
                                                            Values.of("seed", 42),
                                                            context.parameters());
                                                    waits.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "continuation.next",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                })
                        .registerVersion(
                                pure(STEP),
                                (ResumableTaskFactory)
                                        configuration ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    int remaining =
                                                            configuration.require(
                                                                    "remaining", Integer.class);
                                                    if (remaining != 3)
                                                        assertEquals(
                                                                Values.of("seed", 42),
                                                                context.parameters());
                                                    context.requestGraphEvolution(
                                                            new GraphEvolutionRequest(
                                                                            "step." + remaining,
                                                                            mode,
                                                                            0,
                                                                            document(remaining - 1),
                                                                            Values.of("seed", 42),
                                                                            null,
                                                                            null,
                                                                            merak.api
                                                                                    .GraphEvolutionRequest
                                                                                    .FailurePolicy
                                                                                    .FAIL_NODE,
                                                                            null)
                                                                    .withFailurePolicy(
                                                                            failurePolicy));
                                                });
        var limits = GraphEvolutionLimits.defaults().toBuilder();
        switch (kind) {
            case "mode" -> {
                if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                    limits.maxSegments(2).maxDepth(1);
                else limits.maxDepth(2);
            }
            case "operations" -> limits.maxOperationsPerRun(2);
            case "nodes" -> limits.maxNodesPerProposal(2).maxTotalNodes(4);
            default -> throw new AssertionError(kind);
        }
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(STEP)
                        .allowTask(WAIT)
                        .modes(Set.of(mode))
                        .allowNestedEvolution(true)
                        .limits(limits.build())
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "start",
                                List.of(),
                                policy,
                                tasks.bind(STEP, Values.of("remaining", 3)))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("continuation.budget", "1", "handlers.1", graph, null);
        var job =
                MerakJob.of("continuation.budget", published.graph())
                        .withParameters(Values.of("private.parent", 7))
                        .withTimeout(Duration.ofSeconds(35));
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            UUID id;
            WaitSnapshot beforeWait;
            GraphEvolutionUsage before;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
                id = handle.id();
                var first = waiting(handle);
                assertEquals(1, waits.get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(first.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                beforeWait = waiting(handle);
                assertNotEquals(first.waitId(), beforeWait.waitId());
                before = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(2, before.appliedOperations());
                assertEquals(2, before.proposedOperations());
                assertEquals(4, before.generatedNodes());
                assertEquals(2, before.generatedEdges());
                assertEquals(2, planners.get());
                assertEquals(2, waits.get());
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var restoredWait = waiting(handle);
                assertEquals(beforeWait.waitId(), restoredWait.waitId());
                assertEquals(2, restoredWait.attempt().ownerEpoch());
                var restored = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(before.proposedOperations(), restored.proposedOperations());
                assertEquals(before.appliedOperations(), restored.appliedOperations());
                assertEquals(before.documentBytes(), restored.documentBytes());
                assertEquals(before.generatedNodes(), restored.generatedNodes());
                assertEquals(before.continuationSegments(), restored.continuationSegments());
                assertEquals(before.selfRewrites(), restored.selfRewrites());
                assertEquals(2, planners.get());
                assertEquals(2, waits.get(), "Committed lifecycle must not replay on takeover");
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(beforeWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(restoredWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                var result = handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                assertEquals(
                        GraphEvolutionException.Reason.LIMIT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                eventually(
                        () ->
                                handle.graphEvolutionUsage()
                                        .filter(GraphEvolutionUsage::sealed)
                                        .isPresent());
                var end = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(2, end.appliedOperations());
                assertEquals(4, end.generatedNodes());
                assertEquals(kind.equals("operations") ? 2 : 3, end.proposedOperations());
                assertEquals(
                        mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 2 : 0,
                        end.continuationSegments());
                assertEquals(mode == GraphEvolutionMode.REWRITE_SELF ? 2 : 0, end.selfRewrites());
                assertEquals(3, planners.get());
                assertEquals(2, waits.get());
                assertEquals(RunState.FAILED, store.load(id).orElseThrow().state());
                eventually(
                        () ->
                                engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().retainedAttemptRecords()
                                                == 0);
            }
        }
    }
}
