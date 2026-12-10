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
    void historicalP9CheckpointIsRejectedBeforeOwnerClaimOrTaskConstruction(String shape)
            throws Exception {
        var document = read(shape);
        var saved = run(document);
        var fixture = HistoricalCheckpointFixture.fixture(shape);
        // 原始历史图身份随正式计划格式变化而失效，不提供旧身份映射或旧检查点读取。
        assertNotEquals(saved.graph(), fixture.published().reference());
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:historical_rejected_" + shape + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            store.initialize();
            replayHistory(store, document);
            var before = store.load(saved.runId()).orElseThrow();
            try (var engine =
                    MerakEngine.createAndStart(
                            HistoricalCheckpointFixture.CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build())) {
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(saved.runId())
                                                .toCompletableFuture()
                                                .get(8, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.INVALID_CHECKPOINT,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertEquals(0, engine.activeJobCount());
                assertEquals(before, store.load(saved.runId()).orElseThrow());
                assertEquals(0, fixture.sources().get());
                assertEquals(0, fixture.children().get());
                assertEquals(0, fixture.finishes().get());
                assertEquals(0, fixture.models().get());
            }
        }
    }
}
