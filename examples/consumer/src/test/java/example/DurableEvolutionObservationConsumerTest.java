package example;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class DurableEvolutionObservationConsumerTest {
    @TempDir Path directory;
    private static final ObjectMapper JSON = new ObjectMapper();

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(handle.snapshot().orElseThrow().state().terminal());
                        Thread.sleep(1);
                    }
                });
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static GraphEvolutionPage page(JobHandle handle) throws Exception {
        var page = handle.graphEvolutions(1, 10000);
        var document = page.toValues().asMap();
        assertEquals(
                Set.of("operations", "nextCursor", "lastSequence", "hasMore"), document.keySet());
        String json = JSON.writeValueAsString(document);
        assertFalse(json.contains("private-"));
        assertEquals(1, page.operations().size());
        assertFalse(page.hasMore());
        var fields = page.operations().get(0).toValues().asMap();
        assertEquals(
                Set.of(
                        "sequence",
                        "operationId",
                        "mode",
                        "sourceAttempt",
                        "scope",
                        "proposalHash",
                        "contentHash",
                        "policyHash",
                        "phase",
                        "accepted",
                        "topologyRevision",
                        "reason",
                        "resultAvailable"),
                fields.keySet());
        int exact = json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        assertEquals(page, handle.graphEvolutions(1, exact));
        assertThrows(IllegalArgumentException.class, () -> handle.graphEvolutions(1, exact - 1));
        assertEquals(page, handle.graphEvolutions(1, exact));
        return page;
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of("complete", "fail", "cancel")
                                        .map(ending -> Arguments.of(mode, ending)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            installedJarKeepsOldCursorsAndBoundedRedactedQueriesAcrossTwoOwnersAndTheActualTerminalTransition(
                    GraphEvolutionMode mode, String ending) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var planners = new AtomicInteger();
        var gates = new AtomicInteger();
        var finishes = new AtomicInteger();
        var gate = new TaskReference("consumer.observation.gate", "1");
        var finish = new TaskReference("consumer.observation.finish", "1");
        var planner = new TaskReference("consumer.observation.planner", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        gate,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    gates.incrementAndGet();
                                                    context.setOutput(
                                                            "secret", "private-wait-output");
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        finish,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    finishes.incrementAndGet();
                                                    if (ending.equals("fail"))
                                                        throw new IllegalStateException(
                                                                "private-exception-marker");
                                                    context.setResult(
                                                            "secret", "private-result-marker");
                                                });
        var nodes =
                List.of(
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "gate",
                                        "dependsOn",
                                        mode == GraphEvolutionMode.PATCH_SCOPE
                                                ? List.of("planner")
                                                : List.of(),
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type",
                                                        gate.type(),
                                                        "version",
                                                        "1",
                                                        "config",
                                                        Map.of(
                                                                "secret",
                                                                "private-config-marker"))))),
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "finish",
                                        "dependsOn",
                                        List.of("gate"),
                                        "tasks",
                                        List.of(Map.of("type", finish.type(), "version", "1")))));
        GraphEvolutionRequest request;
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            request = GraphEvolutionRequest.patch("change", 0, patch.build());
        } else
            request =
                    new GraphEvolutionRequest(
                            "change",
                            mode,
                            0,
                            GraphDocument.of(
                                    Values.copyOf(
                                            Map.of(
                                                    "schemaVersion",
                                                    1,
                                                    "nodes",
                                                    nodes.stream().map(Values::asMap).toList()))),
                            Values.of("secret", "private-parameter-marker"),
                            null,
                            null,
                            merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                            null);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.observation.handlers")
                        .allowTask(gate)
                        .allowTask(finish)
                        .modes(Set.of(mode))
                        .build();
        tasks.registerVersion(
                new TaskDescriptor(
                        planner,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        config ->
                                context -> {
                                    planners.incrementAndGet();
                                    context.requestGraphEvolution(request);
                                });
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "consumer.observation", "1", "consumer.observation.handlers", graph, null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("observation").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        var config =
                MerakConfigurator.builder()
                        .workerThreads(1)
                        .maxMaterializedNodes(1)
                        .eventHistoryCapacity(4)
                        .build();
        boolean patch = mode == GraphEvolutionMode.PATCH_SCOPE;
        var initialPhase =
                patch
                        ? GraphEvolutionSnapshot.Phase.COMPLETED
                        : GraphEvolutionSnapshot.Phase.APPLIED;
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot original;
            GraphEvolutionPage before;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.published("consumer.observation", published)));
                id = handle.id();
                original = waiting(handle);
                before = page(handle);
                assertEquals(initialPhase, before.operations().get(0).phase());
                assertEquals(patch ? 4 : 3, before.lastSequence());
                assertEquals(1, planners.get());
                assertEquals(1, gates.get());
                assertEquals(0, finishes.get());
                await(engine.suspend(id));
            }
            for (int takeover = 0; takeover < 2; takeover++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    var restored = page(handle);
                    var row = restored.operations().get(0);
                    assertEquals(before.lastSequence(), restored.lastSequence());
                    assertEquals(before.nextCursor(), restored.nextCursor());
                    assertEquals(initialPhase, row.phase());
                    assertEquals(
                            before.operations().get(0).sourceAttempt().id(),
                            row.sourceAttempt().id());
                    assertEquals(patch ? 1 : takeover + 2, row.sourceAttempt().ownerEpoch());
                    assertEquals(request.proposalHash(), row.proposalHash());
                    assertEquals(policy.contractHash(), row.policyHash());
                    assertEquals(Set.of("planner"), handle.plan().orElseThrow().nodes().keySet());
                    assertEquals(
                            patch ? Set.of("planner", "gate", "finish") : Set.of("planner"),
                            handle.effectivePlan("/").orElseThrow().nodes().keySet());
                    assertTrue(
                            handle.graphEvolutions(before.nextCursor(), 1, 10000)
                                    .operations()
                                    .isEmpty());
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.expiresAt(), wait.expiresAt());
                    assertEquals(1, planners.get());
                    assertEquals(1, gates.get());
                    assertEquals(0, finishes.get());
                    assertTrue(
                            engine.graphEvolutionMetrics().phases().values().stream()
                                    .flatMap(counts -> counts.values().stream())
                                    .allMatch(count -> count == 0),
                            "Restoration must not publish historical phases again");
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (takeover == 0) await(engine.suspend(id));
                    else {
                        if (ending.equals("cancel")) assertTrue(handle.cancel());
                        else
                            assertEquals(
                                    EventReceipt.Status.ACCEPTED,
                                    await(
                                                    handle.signal(
                                                            wait.event(
                                                                    UUID.randomUUID(),
                                                                    Values.empty())))
                                            .status());
                        var result = await(handle.completion());
                        assertEquals(
                                ending.equals("complete")
                                        ? MerakJobResult.Status.SUCCEEDED
                                        : ending.equals("fail")
                                                ? MerakJobResult.Status.FAILED
                                                : MerakJobResult.Status.CANCELLED,
                                result.status());
                        // PATCH completes its structural transaction before future tasks run.
                        var phase =
                                patch
                                        ? GraphEvolutionSnapshot.Phase.COMPLETED
                                        : ending.equals("complete")
                                                ? GraphEvolutionSnapshot.Phase.COMPLETED
                                                : ending.equals("fail")
                                                        ? GraphEvolutionSnapshot.Phase.FAILED
                                                        : GraphEvolutionSnapshot.Phase.CANCELLED;
                        var terminal = page(handle);
                        var last = terminal.operations().get(0);
                        assertEquals(phase, last.phase());
                        assertTrue(last.accepted());
                        assertEquals(4, terminal.lastSequence());
                        assertEquals(
                                patch || ending.equals("complete"),
                                last.resultReference().isPresent());
                        var changes = handle.graphEvolutions(before.nextCursor(), 1, 10000);
                        assertEquals(
                                patch ? List.of() : terminal.operations(), changes.operations());
                        assertTrue(
                                handle.graphEvolutions(terminal.nextCursor(), 1, 10000)
                                        .operations()
                                        .isEmpty());
                        assertEquals(terminal, page(handle));
                        assertTrue(handle.events().droppedHistory() > 0);
                        assertEquals(ending.equals("cancel") ? 0 : 1, finishes.get());
                        var metrics = engine.graphEvolutionMetrics();
                        assertEquals(patch ? 0 : 1, metrics.phases().get(mode).get(phase));
                        assertFalse(JSON.writeValueAsString(metrics).contains(id.toString()));
                        assertFalse(
                                JSON.writeValueAsString(metrics).contains(request.contentHash()));
                        var phases = new ArrayList<String>();
                        var seen = new HashSet<UUID>();
                        long sequence = 0, lastPhase = 0, terminalSequence = 0;
                        for (; ; ) {
                            var events = store.pendingEvents(id, sequence, 16);
                            if (events.isEmpty()) break;
                            for (var event : events) {
                                assertTrue(seen.add(event.eventId()));
                                assertEquals(++sequence, event.sequence());
                                String json = JSON.writeValueAsString(event.metadata().asMap());
                                assertFalse(json.contains("private-"));
                                var metadata = JSON.readTree(json);
                                if (metadata.path("kind").asText().equals("RUN_STATE")
                                        && metadata.path("state")
                                                .asText()
                                                .equals(result.status().name()))
                                    terminalSequence = sequence;
                                for (var task : metadata.path("taskEvent"))
                                    if (task.path("namespace").asText().equals("merak.graph")
                                            && task.path("type").asText().equals("EVOLUTION")) {
                                        phases.add(task.path("metadata").path("phase").asText());
                                        lastPhase = sequence;
                                    }
                            }
                        }
                        assertEquals(
                                List.of("PROPOSED", "VALIDATED", "APPLIED", phase.name()), phases);
                        assertTrue(lastPhase < terminalSequence);
                    }
                }
        }
    }
}
