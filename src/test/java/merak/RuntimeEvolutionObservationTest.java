package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RuntimeEvolutionObservationTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static Values node(String id) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        UNIT.type(),
                                        "version",
                                        "1",
                                        "config",
                                        Map.of("secret", "private-config-marker")))));
    }

    private static GraphEvolutionRequest request(GraphEvolutionMode mode, String operation) {
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var row = new LinkedHashMap<>(node("new").asMap());
            row.put("dependsOn", List.of("planner"));
            return GraphEvolutionRequest.patch(
                    operation, 0, GraphPatch.builder().addNode(Values.copyOf(row)).build());
        }
        return new GraphEvolutionRequest(
                operation,
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of("schemaVersion", 1, "nodes", List.of(node("new").asMap())))),
                Values.of("secret", "private-parameter-marker"));
    }

    private static GraphEvolutionPolicy policy(
            GraphEvolutionMode mode, java.util.function.Function<Values, ? extends Task> factory) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                factory);
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(UNIT)
                .modes(Set.of(mode))
                .build();
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static List<RunEvent> events(JobHandle handle) {
        return handle.events().events().stream()
                .filter(
                        event ->
                                event.taskEvent()
                                        .filter(
                                                task ->
                                                        task.namespace().equals("merak.graph")
                                                                && task.type().equals("EVOLUTION"))
                                        .isPresent())
                .toList();
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void successExposesExactSourceAndCurrentPlanAndPublishesEveryStageBeforeTheRunTerminal(
            GraphEvolutionMode mode) throws Exception {
        var request = request(mode, "operation");
        var policy =
                policy(
                        mode,
                        ignored -> context -> context.setResult("secret", "private-result-marker"));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .eventHistoryCapacity(256)
                                .build())) {
            var handle = engine.submit(MerakJob.of("observe", graph));
            assertTrue(handle.await().isSucceed());
            assertSame(graph.plan(), handle.plan().orElseThrow());
            var page = handle.graphEvolutions(10, 10000);
            assertEquals(1, page.operations().size());
            var row = page.operations().get(0);
            assertEquals(GraphEvolutionSnapshot.Phase.COMPLETED, row.phase());
            assertTrue(row.accepted());
            assertEquals(request.proposalHash(), row.proposalHash());
            assertEquals(request.contentHash(), row.contentHash());
            assertEquals(
                    handle.nodeSnapshots().get("planner").latestAttempt().orElseThrow().identity(),
                    row.sourceAttempt());
            assertTrue(row.resultReference().isPresent());
            assertEquals(handle.id(), row.resultReference().orElseThrow().runId());
            assertFalse(page.toValues().asMap().toString().contains("private-config-marker"));
            assertFalse(page.toValues().asMap().toString().contains("private-parameter-marker"));
            assertFalse(page.toValues().asMap().toString().contains("private-result-marker"));
            var stages = events(handle);
            assertEquals(
                    List.of("PROPOSED", "VALIDATED", "APPLIED", "COMPLETED"),
                    stages.stream()
                            .map(
                                    event ->
                                            event.taskEvent()
                                                    .orElseThrow()
                                                    .metadata()
                                                    .require("phase", String.class))
                            .toList());
            assertTrue(
                    stages.get(3).sequence()
                            < handle.events().events().stream()
                                    .filter(
                                            event ->
                                                    event.kind() == RunEvent.Kind.RUN_STATE
                                                            && event.state().equals("SUCCEEDED"))
                                    .findFirst()
                                    .orElseThrow()
                                    .sequence());
            for (var event : stages) {
                assertEquals(Optional.of(row.sourceAttempt()), event.attempt());
                assertFalse(
                        event.taskEvent()
                                .orElseThrow()
                                .metadata()
                                .asMap()
                                .toString()
                                .contains("private-"));
            }
            assertEquals(
                    1,
                    handle.topologySnapshot("/", -1).orElseThrow().active().size()
                            - (mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0));
            long revision = mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0;
            assertTrue(handle.topologySnapshot("/", revision).isEmpty());
            assertEquals(
                    mode == GraphEvolutionMode.PATCH_SCOPE ? 2 : 1,
                    handle.effectivePlan("/").orElseThrow().nodes().size());
            eventually(
                    () ->
                            engine.graphEvolutionMetrics()
                                            .phases()
                                            .get(mode)
                                            .get(GraphEvolutionSnapshot.Phase.COMPLETED)
                                    == 1);
            var counts = engine.graphEvolutionMetrics();
            for (var phase :
                    List.of(
                            GraphEvolutionSnapshot.Phase.PROPOSED,
                            GraphEvolutionSnapshot.Phase.VALIDATED,
                            GraphEvolutionSnapshot.Phase.APPLIED,
                            GraphEvolutionSnapshot.Phase.COMPLETED))
                assertEquals(1, counts.phases().get(mode).get(phase));
            assertThrows(
                    UnsupportedOperationException.class, () -> counts.phases().get(mode).clear());
            assertTrue(handle.graphEvolutions(page.nextCursor(), 1, 10000).operations().isEmpty());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            handle.graphEvolutions(
                                    GraphEvolutionCursor.beginning(UUID.randomUUID()), 1, 10000));
            assertThrows(IllegalArgumentException.class, () -> handle.topologySnapshot("/", -2));
            assertThrows(IllegalArgumentException.class, () -> handle.effectivePlan("relative"));
            assertTrue(handle.effectivePlan("/missing/").isEmpty());
        }
    }

    @Test
    void pendingAndCancelledOperationsKeepTheirLatestStateAndDoNotChangeAfterLateCompletion()
            throws Exception {
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var mode = GraphEvolutionMode.EXECUTE_SUBGRAPH;
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy(
                                        mode,
                                        ignored ->
                                                (AsyncTask)
                                                        context -> {
                                                            context.onCancellation(
                                                                    context
                                                                            ::acknowledgeCancellation);
                                                            entered.countDown();
                                                            return pending;
                                                        }),
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        request(mode, "cancel")))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("cancel", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var applied = handle.graphEvolutions(1, 10000);
            assertEquals(GraphEvolutionSnapshot.Phase.APPLIED, applied.operations().get(0).phase());
            assertEquals(2, handle.topologySnapshots().size());
            var scope =
                    handle.topologySnapshots().keySet().stream()
                            .filter(path -> !path.equals("/"))
                            .findFirst()
                            .orElseThrow();
            assertTrue(handle.effectivePlan(scope).orElseThrow().nodes().containsKey("new"));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            var cancelled = handle.graphEvolutions(applied.nextCursor(), 1, 10000);
            var row = cancelled.operations().get(0);
            assertEquals(GraphEvolutionSnapshot.Phase.CANCELLED, row.phase());
            assertTrue(row.accepted());
            assertEquals(Optional.of(GraphEvolutionException.Reason.CANCELLED), row.reason());
            pending.complete(TaskOutcome.result(Values.of("secret", "late-value")));
            assertEquals(cancelled, handle.graphEvolutions(applied.nextCursor(), 1, 10000));
            eventually(
                    () ->
                            engine.graphEvolutionMetrics()
                                            .phases()
                                            .get(mode)
                                            .get(GraphEvolutionSnapshot.Phase.CANCELLED)
                                    == 1);
        } finally {
            pending.complete(TaskOutcome.empty());
        }
    }

    @Test
    void rejectedAndFailedExecutionsHaveFixedReasonsWithoutHostExceptionMessagesOrBodies()
            throws Exception {
        for (boolean fail : List.of(false, true)) {
            var mode = GraphEvolutionMode.EXECUTE_SUBGRAPH;
            var capability =
                    policy(
                            mode,
                            ignored ->
                                    context -> {
                                        throw new IllegalStateException("private-exception-marker");
                                    });
            var requested =
                    fail
                            ? request(mode, "failed")
                            : GraphEvolutionRequest.subgraph(
                                    "bad",
                                    GraphDocument.of(
                                            Values.copyOf(
                                                    Map.of(
                                                            "schemaVersion",
                                                            1,
                                                            "nodes",
                                                            List.of(
                                                                    Map.of(
                                                                            "id",
                                                                            "bad",
                                                                            "tasks",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "type",
                                                                                            "forbidden",
                                                                                            "version",
                                                                                            "1"))))))),
                                    Values.empty());
            var graph =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    capability,
                                    () -> context -> context.requestGraphEvolution(requested))
                            .build();
            try (var engine = MerakEngine.createAndStart()) {
                var handle = engine.submit(MerakJob.of("failure", graph));
                assertTrue(handle.await().isFailed());
                var row = handle.graphEvolutions(10, 10000).operations().get(0);
                assertEquals(
                        fail
                                ? GraphEvolutionSnapshot.Phase.FAILED
                                : GraphEvolutionSnapshot.Phase.REJECTED,
                        row.phase());
                assertEquals(fail, row.accepted());
                assertEquals(
                        Optional.of(
                                fail
                                        ? GraphEvolutionException.Reason.EXECUTION_FAILED
                                        : GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY),
                        row.reason());
                assertFalse(row.toValues().asMap().toString().contains("private-exception-marker"));
                for (var event : events(handle))
                    assertFalse(
                            event.taskEvent()
                                    .orElseThrow()
                                    .metadata()
                                    .asMap()
                                    .toString()
                                    .contains("private-exception-marker"));
                eventually(
                        () ->
                                engine.graphEvolutionMetrics()
                                                .failuresByReason()
                                                .get(row.reason().orElseThrow())
                                        == 1);
            }
        }
    }

    @Test
    void repeatedOperationReceiptsDoNotPublishDuplicateStagesOrMetrics() throws Exception {
        var mode = GraphEvolutionMode.EXECUTE_SUBGRAPH;
        var capability = policy(mode, ignored -> context -> context.setResult("answer", 42));
        var request = request(mode, "same");
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "one",
                                List.of(),
                                capability,
                                () -> context -> context.requestGraphEvolution(request))
                        .evolvingNode(
                                "two",
                                List.of("one"),
                                capability,
                                () -> context -> context.requestGraphEvolution(request))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("idempotent", graph));
            assertTrue(handle.await().isSucceed());
            assertEquals(4, events(handle).size());
            assertEquals(1, handle.graphEvolutions(10, 10000).operations().size());
            eventually(
                    () ->
                            engine.graphEvolutionMetrics()
                                            .phases()
                                            .get(mode)
                                            .get(GraphEvolutionSnapshot.Phase.COMPLETED)
                                    == 1);
        }
    }

    @Test
    void manyOperationsRemainQueryableWhenTheOriginalEventRingHasDroppedEarlierTransitions()
            throws Exception {
        var mode = GraphEvolutionMode.EXECUTE_SUBGRAPH;
        var capability = policy(mode, ignored -> context -> context.setResult("answer", 42));
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 8; i++) {
            String operation = "op." + i;
            builder.evolvingNode(
                    operation,
                    i == 0 ? List.of() : List.of("op." + (i - 1)),
                    capability,
                    () -> context -> context.requestGraphEvolution(request(mode, operation)));
        }
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder().eventHistoryCapacity(4).build())) {
            var handle = engine.submit(MerakJob.of("bounded", builder.build()));
            assertTrue(handle.await().isSucceed());
            assertTrue(handle.events().droppedHistory() > 0);
            var cursor = GraphEvolutionCursor.beginning(handle.id());
            var rows = new ArrayList<GraphEvolutionSnapshot>();
            while (true) {
                var page = handle.graphEvolutions(cursor, 2, 10000);
                assertTrue(page.operations().size() <= 2);
                rows.addAll(page.operations());
                cursor = page.nextCursor();
                if (!page.hasMore()) break;
            }
            assertEquals(8, rows.size());
            assertTrue(
                    rows.stream()
                            .allMatch(
                                    row -> row.phase() == GraphEvolutionSnapshot.Phase.COMPLETED));
            eventually(
                    () ->
                            engine.graphEvolutionMetrics()
                                            .phases()
                                            .get(mode)
                                            .get(GraphEvolutionSnapshot.Phase.COMPLETED)
                                    == 8);
            assertEquals(4, handle.events().events().size());
        }
    }

    @Test
    void emptyLegacyHandlesAndStaticRunsUseTheSameBoundedRunSpecificQueryContract()
            throws Exception {
        var legacy = new JobHandle(UUID.randomUUID(), new CompletableFuture<>(), () -> false);
        assertTrue(legacy.graphEvolutions(1, 256).operations().isEmpty());
        assertTrue(legacy.effectivePlan("/").isEmpty());
        assertTrue(legacy.topologySnapshot("/", -1).isEmpty());
        assertThrows(
                IllegalArgumentException.class,
                () -> legacy.graphEvolutions(new GraphEvolutionCursor(legacy.id(), 1), 1, 256));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        legacy.graphEvolutions(
                                GraphEvolutionCursor.beginning(UUID.randomUUID()), 1, 256));
        var graph =
                ActorAgentGraph.builder()
                        .node("static", List.of(), () -> context -> context.setResult("answer", 42))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("static", graph));
            assertTrue(handle.await().isSucceed());
            var page = handle.graphEvolutions(1, 256);
            assertEquals(0, page.lastSequence());
            assertFalse(page.hasMore());
            assertTrue(page.operations().isEmpty());
            assertSame(graph.plan(), handle.plan().orElseThrow());
            assertSame(graph.plan(), handle.effectivePlan("/").orElseThrow());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> handle.graphEvolutions(new GraphEvolutionCursor(handle.id(), 1), 1, 256));
            assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(0, 256));
            assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(1, 255));
            assertTrue(
                    engine.graphEvolutionMetrics().phases().values().stream()
                            .flatMap(counts -> counts.values().stream())
                            .allMatch(count -> count == 0));
        }
    }
}
