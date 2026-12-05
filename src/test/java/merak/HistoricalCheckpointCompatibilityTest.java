package merak;

import com.fasterxml.jackson.databind.*;
import merak.agent.AgentResult;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class HistoricalCheckpointCompatibilityTest {
    @TempDir Path directory;
    private static final ObjectMapper JSON = new ObjectMapper();

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) throws Exception {
        var completion = handle.completion().toCompletableFuture();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < until) {
            for (var wait : handle.waitSnapshots().values())
                if (wait.phase() == WaitSnapshot.Phase.WAITING) return wait;
            if (completion.isDone())
                throw new IllegalStateException("Historical run ended before its wait");
            Thread.sleep(1);
        }
        throw new TimeoutException("Historical fixture did not reach its wait");
    }

    private static JsonNode read(String shape) throws Exception {
        JsonNode data;
        try (var resource =
                HistoricalCheckpointCompatibilityTest.class.getResourceAsStream(
                        "/historical-p9/" + shape + ".json")) {
            assertNotNull(resource);
            data = JSON.readTree(resource);
        }
        assertEquals(shape, data.required("shape").asText());
        return data;
    }

    private static StoredRun run(JsonNode data) {
        var ref = data.required("graph");
        var codec = data.required("codec");
        return new StoredRun(
                UUID.fromString(data.required("runId").asText()),
                data.required("revision").asLong(),
                data.required("ownerEpoch").asLong(),
                new GraphReference(
                        ref.required("graphId").asText(),
                        ref.required("graphVersion").asText(),
                        ref.required("schemaVersion").asInt(),
                        ref.required("definitionHash").asText(),
                        ref.required("handlerVersion").asText()),
                new TaskReference(
                        codec.required("type").asText(), codec.required("version").asText()),
                Instant.parse(data.required("createdAt").asText()),
                Optional.of(Instant.parse(data.required("deadline").asText())),
                RunState.valueOf(data.required("state").asText()),
                data.required("suspended").asBoolean(),
                HistoricalCheckpointEncoding.decode(data.required("checkpointEncoding").asText()));
    }

    private static void replayHistory(JdbcRunStore store, JsonNode data) {
        for (var row : data.required("commits")) {
            var next = run(row.required("next"));
            var outbox = new ArrayList<StoredEvent>();
            var received = new HashSet<UUID>();
            for (var event : row.required("outbox"))
                outbox.add(
                        new StoredEvent(
                                UUID.fromString(event.required("eventId").asText()),
                                UUID.fromString(event.required("runId").asText()),
                                event.required("sequence").asLong(),
                                event.required("revision").asLong(),
                                event.required("type").asText(),
                                HistoricalCheckpointEncoding.decode(
                                        event.required("metadataEncoding").asText())));
            for (var id : row.required("received")) received.add(UUID.fromString(id.asText()));
            assertEquals(
                    RunStore.WriteResult.APPLIED,
                    store.commit(
                            new StoreCommit(
                                    row.required("expectedRevision").asLong(),
                                    next,
                                    outbox,
                                    received)));
        }
    }

    @SuppressWarnings("unchecked")
    private static Set<String> historicalPaths(StoredRun run) {
        var owner = (Map<String, Object>) run.checkpoint().get("owner").orElseThrow();
        var history = (Map<String, Object>) owner.get("history");
        var paths = new LinkedHashSet<String>();
        for (var row : (List<Map<String, Object>>) history.get("nodes"))
            paths.add((String) ((Map<String, Object>) row.get("identity")).get("path"));
        return paths;
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "static",
                "fanout-active",
                "fanout-closed",
                "loop-active",
                "loop-closed",
                "agent"
            })
    void
            actualP9BinaryCheckpointsKeepTheirOriginalDefinitionAndResumeTwiceWithoutReplayingSavedWork(
                    String shape) throws Exception {
        var document = read(shape);
        var saved = run(document);
        var fixture = HistoricalCheckpointFixture.fixture(shape);
        assertEquals(
                saved.graph(),
                fixture.published().reference(),
                "The historical definition hash must remain valid without rewriting it");
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("upgraded").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            store.initialize();
            replayHistory(store, document);
            assertEquals(saved, store.load(saved.runId()).orElseThrow());
            var oldEvents = store.pendingEvents(saved.runId(), 0, 128);
            assertFalse(oldEvents.isEmpty());
            WaitSnapshot original = null;
            Map<String, ScopeTopologySnapshot> topologies = null;
            for (int takeover = 0; takeover < 2; takeover++)
                try (var engine =
                        MerakEngine.createAndStart(
                                HistoricalCheckpointFixture.CONFIG,
                                new ExtensionRegistry(),
                                DurabilityOptions.using(store, fixture.graphs()))) {
                    var handle = await(engine.resume(saved.runId()));
                    var wait = waiting(handle);
                    assertEquals(saved.graph(), handle.graphReference().orElseThrow());
                    assertTrue(handle.graphEvolutionUsage().isEmpty());
                    assertEquals(0, fixture.sources().get());
                    assertEquals(0, fixture.children().get());
                    assertEquals(0, fixture.finishes().get());
                    assertEquals(0, fixture.models().get());
                    var current = handle.topologySnapshots();
                    assertEquals(historicalPaths(saved), current.keySet());
                    if (takeover == 0) {
                        original = wait;
                        topologies = current;
                        await(engine.suspend(saved.runId()));
                    } else {
                        assertEquals(original.waitId(), wait.waitId());
                        assertEquals(original.expiresAt(), wait.expiresAt());
                        assertEquals(original.attempt().id(), wait.attempt().id());
                        for (var entry : topologies.entrySet()) {
                            var next = current.get(entry.getKey());
                            assertNotNull(next);
                            assertEquals(entry.getValue().revision(), next.revision());
                            assertEquals(entry.getValue().retired(), next.retired());
                            entry.getValue()
                                    .active()
                                    .forEach(
                                            (id, node) -> {
                                                assertEquals(
                                                        node.instanceId(),
                                                        next.active().get(id).instanceId());
                                                assertEquals(
                                                        node.declarationIndex(),
                                                        next.active().get(id).declarationIndex());
                                            });
                        }
                        assertEquals(
                                EventReceipt.Status.WRONG_IDENTITY,
                                await(
                                                handle.signal(
                                                        original.event(
                                                                UUID.randomUUID(), Values.empty())))
                                        .status());
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        if (shape.endsWith("active")) {
                            var finish = waiting(handle);
                            assertEquals("historical.finish", finish.request().key());
                            assertEquals(
                                    EventReceipt.Status.ACCEPTED,
                                    await(
                                                    handle.signal(
                                                            finish.event(
                                                                    UUID.randomUUID(),
                                                                    Values.empty())))
                                            .status());
                        }
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        if (shape.equals("agent")) {
                            var agent = AgentResult.from(result.result());
                            assertEquals(42, agent.output().require("answer", Integer.class));
                            assertEquals(2, agent.usage().modelCalls());
                            assertEquals(1, fixture.models().get());
                        } else {
                            assertEquals(42, result.getInteger("answer").get());
                            assertEquals(
                                    shape.equals("static") || shape.endsWith("active") ? 1 : 0,
                                    fixture.finishes().get());
                        }
                        assertEquals(0, fixture.sources().get());
                        assertEquals(0, fixture.children().get());
                        var terminal = store.load(saved.runId()).orElseThrow();
                        assertEquals(saved.graph(), terminal.graph());
                        assertEquals(saved.createdAt(), terminal.createdAt());
                        assertEquals(saved.deadline(), terminal.deadline());
                        assertEquals(RunState.SUCCEEDED, terminal.state());
                        assertEquals(
                                oldEvents, store.pendingEvents(saved.runId(), 0, oldEvents.size()));
                    }
                }
        }
    }
}
