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

@Timeout(35)
class DurableEvolutionFailurePolicyTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .build();
    private static final TaskReference WAIT = new TaskReference("failure.wait", "1"),
            FINISH = new TaskReference("failure.finish", "1"),
            PLAN = new TaskReference("failure.plan", "1");

    private static TaskDescriptor descriptor(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(
                                                                        "ordinary",
                                                                        "output",
                                                                        "quota",
                                                                        "permission")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        policy,
                                                                                        kind))));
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
        assertFalse(completion.isDone(), () -> "Ended before wait: " + completion.getNow(null));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static void released(MerakEngine engine) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (engine.resourceStatistics().admittedNodes() != 0
                            || engine.resourceStatistics().retainedAttemptRecords() != 0)
                        Thread.sleep(1);
                });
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
    void publicSuspendAndResumePreserveOrdinaryAndHardFailurePolicies(
            GraphEvolutionMode mode, GraphEvolutionRequest.FailurePolicy failurePolicy, String kind)
            throws Exception {
        var planners = new AtomicInteger();
        var waits = new AtomicInteger();
        var finishes = new AtomicInteger();
        var permissions = new AtomicInteger();
        var leafDocument =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "never",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        FINISH.type(),
                                                                        "version",
                                                                        FINISH.version())))))));
        var nested =
                GraphEvolutionRequest.subgraph("nested", leafDocument, Values.of("seed", 42))
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(WAIT),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    assertEquals(
                                                            Values.of("seed", 42),
                                                            context.parameters());
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "failure.continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(25),
                                                                    1024));
                                                })
                        .registerVersion(
                                descriptor(FINISH),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    finishes.incrementAndGet();
                                                    assertEquals(
                                                            Values.of("seed", 42),
                                                            context.parameters());
                                                    switch (kind) {
                                                        case "ordinary" ->
                                                                throw new IllegalStateException(
                                                                        "ordinary failure");
                                                        case "output" ->
                                                                context.setOutput(
                                                                        "large", "x".repeat(4096));
                                                        case "quota", "permission" ->
                                                                context.requestGraphEvolution(
                                                                        nested);
                                                        default -> fail("Unknown kind");
                                                    }
                                                });
        var builder =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(WAIT)
                        .allowTask(FINISH)
                        .modes(EnumSet.of(mode, GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxDocumentBytes(2048)
                                        .maxOperationsPerRun(kind.equals("quota") ? 1 : 4)
                                        .build());
        if (kind.equals("permission"))
            builder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("failure.permission", "1"),
                            Duration.ofSeconds(5),
                            Optional.empty(),
                            request -> {
                                if (request.proposal().operationId().equals("nested")) {
                                    permissions.incrementAndGet();
                                    return false;
                                }
                                return true;
                            }));
        var policy = builder.build();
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
                                                        "wait",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        WAIT.type(),
                                                                        "version",
                                                                        WAIT.version()))),
                                                Map.of(
                                                        "id",
                                                        "finish",
                                                        "dependsOn",
                                                        List.of("wait"),
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        FINISH.type(),
                                                                        "version",
                                                                        FINISH.version())))))));
        var request =
                new GraphEvolutionRequest(
                                "outer",
                                mode,
                                0,
                                document,
                                Values.of("seed", 42),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(failurePolicy);
        tasks.registerVersion(
                descriptor(PLAN),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    planners.incrementAndGet();
                                    context.requestGraphEvolution(request);
                                });
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "failure.policy",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                tasks.bind(PLAN, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot oldWait;
            GraphEvolutionUsage oldUsage;
            try (var owner = engine(store, graphs)) {
                var handle =
                        owner.submitDurable(
                                        MerakJob.of("durable.failure", graph)
                                                .withParameters(Values.of("private.parent", 7))
                                                .withTimeout(Duration.ofSeconds(30)))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                oldWait = waiting(handle);
                oldUsage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, oldUsage.appliedOperations());
                owner.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                released(owner);
            }
            try (var owner = engine(store, graphs)) {
                var handle = owner.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(oldWait.waitId(), wait.waitId());
                assertEquals(oldWait.attempt().id(), wait.attempt().id());
                assertEquals(2, wait.attempt().ownerEpoch());
                var usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(oldUsage.documentBytes(), usage.documentBytes());
                assertEquals(oldUsage.appliedOperations(), usage.appliedOperations());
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
                var ordinaryOutcome =
                        kind.equals("ordinary")
                                && failurePolicy
                                        == GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME;
                assertEquals(
                        ordinaryOutcome
                                ? MerakJobResult.Status.SUCCEEDED
                                : MerakJobResult.Status.FAILED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                var expected =
                        kind.equals("ordinary")
                                ? GraphEvolutionException.Reason.EXECUTION_FAILED
                                : kind.equals("permission")
                                        ? GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY
                                        : GraphEvolutionException.Reason.LIMIT;
                var operation =
                        handle.graphEvolutions(10, 65536).operations().stream()
                                .filter(row -> row.operationId().equals("outer"))
                                .findFirst()
                                .orElseThrow();
                assertTrue(operation.accepted());
                assertEquals(GraphEvolutionSnapshot.Phase.FAILED, operation.phase());
                assertEquals(Optional.of(expected), operation.reason());
                if (ordinaryOutcome) {
                    var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
                    assertEquals(GraphEvolutionResult.Status.EXECUTION_FAILED, receipt.status());
                    assertEquals(Optional.of(expected), receipt.failureReason());
                    assertEquals(0, receipt.outputs().size());
                    assertEquals(0, receipt.result().size());
                } else if (kind.equals("ordinary"))
                    assertInstanceOf(IllegalStateException.class, result.cause());
                else
                    assertEquals(
                            expected,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                assertEquals(1, planners.get());
                assertEquals(1, waits.get());
                assertEquals(1, finishes.get());
                assertEquals(kind.equals("permission") ? 1 : 0, permissions.get());
                assertEquals(
                        ordinaryOutcome ? RunState.SUCCEEDED : RunState.FAILED,
                        store.load(id).orElseThrow().state());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                released(owner);
            }
        }
    }
}
