package merak.internal;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.store.*;
import com.fasterxml.jackson.databind.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static merak.internal.GeneratedToolCrashTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Kill the first SDK owner, then kill its reconciliation owner before a third takeover. */
@Timeout(90)
public class GeneratedToolReconciliationCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final ObjectMapper JSON = new ObjectMapper();

    enum Cut {
        QUERY_INTENT,
        QUERY_ENTER,
        QUERY_RETURN,
        QUERY_SETTLEMENT
    }

    record Recovery(Scenario original, Cut cut, String boundary) {}

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static final class QueryWindow extends Window {
        final Recovery recovery;
        final AtomicBoolean returned = new AtomicBoolean();
        final AtomicLong queryRevision = new AtomicLong(-1);

        QueryWindow(Path directory, Recovery recovery, String nonce) {
            super(directory, recovery.original(), nonce, "query.boundary");
            this.recovery = recovery;
        }

        @Override
        String markerCut() {
            return recovery.cut().name();
        }

        @Override
        String markerBoundary() {
            return recovery.boundary();
        }

        @Override
        void provider(GeneratedToolCrashTest.Cut cut, AgentCallContext context, int value) {}

        @Override
        void queryEnter(AgentCallContext context, int value) throws Exception {
            assertEquals(40 + scenario.slot(), value);
            assertEquals(2, context.attempt().ownerEpoch());
            queryRevision.set(sessionRevision(Objects.requireNonNull(latest.get()).next()));
            if (recovery.cut() == Cut.QUERY_ENTER)
                pause(Objects.requireNonNull(latest.get()), context);
        }

        @Override
        void queryReturned(AgentCallContext context, int value) throws Exception {
            assertEquals(40 + scenario.slot(), value);
            returned.set(true);
            if (recovery.cut() == Cut.QUERY_RETURN)
                pause(Objects.requireNonNull(latest.get()), context);
        }

        @Override
        RunStore wrap(JdbcRunStore store) {
            return (RunStore)
                    Proxy.newProxyInstance(
                            RunStore.class.getClassLoader(),
                            new Class<?>[] {RunStore.class},
                            (proxy, method, args) -> {
                                if (!method.getName().equals("commit"))
                                    try {
                                        return method.invoke(store, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                var commit = (StoreCommit) args[0];
                                var operation = toolOperation(commit.next(), scenario.slot());
                                boolean matches = false;
                                if (operation.isPresent()) {
                                    var row = operation.orElseThrow();
                                    String key = CheckpointValues.text(row, "key"),
                                            phase = CheckpointValues.text(row, "phase");
                                    var intent =
                                            session(commit.next())
                                                    .flatMap(
                                                            data ->
                                                                    CheckpointValues.object(
                                                                                    CheckpointValues
                                                                                            .get(
                                                                                                    data,
                                                                                                    "intents"))
                                                                            .get(key))
                                                    .map(CheckpointValues::object);
                                    boolean queryIntent =
                                            intent.filter(
                                                            data ->
                                                                    CheckpointValues.number(
                                                                                            data,
                                                                                            "epoch")
                                                                                    == 2
                                                                            && data.require(
                                                                                    "query",
                                                                                    Boolean.class))
                                                    .isPresent();
                                    if (recovery.cut() == Cut.QUERY_INTENT)
                                        matches =
                                                queryIntent
                                                        && !returned.get()
                                                        && phase.equals("UNKNOWN");
                                    if (recovery.cut() == Cut.QUERY_SETTLEMENT
                                            && returned.get()
                                            && sessionRevision(commit.next()) > queryRevision.get())
                                        matches =
                                                switch (scenario.resolution()) {
                                                    case COMPLETED -> phase.equals("SUCCEEDED");
                                                    case NOT_STARTED -> phase.equals("NOT_STARTED");
                                                    case UNKNOWN ->
                                                            queryIntent && phase.equals("UNKNOWN");
                                                };
                                }
                                boolean stop = matches && selected.compareAndSet(null, commit);
                                if (stop && recovery.boundary().equals("before"))
                                    pause(commit, null);
                                var result = store.commit(commit);
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                latest.set(commit);
                                if (stop && recovery.boundary().equals("after"))
                                    pause(commit, null);
                                return result;
                            });
        }
    }

    static Stream<Arguments> cases() {
        var result = new ArrayList<Recovery>();
        for (var mode : GraphEvolutionMode.values())
            for (int slot = 0; slot < 2; slot++)
                for (var resolution : AgentOperationResolution.Status.values()) {
                    var original =
                            new Scenario(
                                    mode,
                                    resolution == AgentOperationResolution.Status.NOT_STARTED
                                            ? GeneratedToolCrashTest.Cut.PROVIDER_ENTER
                                            : GeneratedToolCrashTest.Cut.PROVIDER_EFFECT,
                                    "entered",
                                    slot,
                                    resolution,
                                    "allow");
                    for (var cut : List.of(Cut.QUERY_INTENT, Cut.QUERY_SETTLEMENT))
                        for (var boundary : List.of("before", "after"))
                            result.add(new Recovery(original, cut, boundary));
                    for (var cut : List.of(Cut.QUERY_ENTER, Cut.QUERY_RETURN))
                        result.add(new Recovery(original, cut, "entered"));
                }
        assertEquals(144, result.size());
        return result.stream().map(Arguments::of);
    }

    private Process launch(Recovery recovery, String nonce, UUID id) throws Exception {
        var scenario = recovery.original();
        var command =
                new ArrayList<>(
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path")));
        if (id == null)
            command.addAll(
                    List.of(
                            GeneratedToolCrashTest.class.getName(),
                            directory.toString(),
                            scenario.mode().name(),
                            scenario.cut().name(),
                            scenario.boundary(),
                            String.valueOf(scenario.slot()),
                            scenario.resolution().name(),
                            scenario.ending(),
                            nonce));
        else
            command.addAll(
                    List.of(
                            getClass().getName(),
                            directory.toString(),
                            scenario.mode().name(),
                            String.valueOf(scenario.slot()),
                            scenario.resolution().name(),
                            recovery.cut().name(),
                            recovery.boundary(),
                            nonce,
                            id.toString()));
        return new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(directory.resolve(id == null ? "first.log" : "second.log").toFile())
                .start();
    }

    private JsonNode killAt(Process child, String markerName, String logName, String nonce)
            throws Exception {
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            var path = directory.resolve(markerName);
            while (!Files.exists(path) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(path),
                    () -> {
                        try {
                            return Files.readString(directory.resolve(logName));
                        } catch (Exception failure) {
                            return failure.toString();
                        }
                    });
            var marker = JSON.readTree(path.toFile());
            assertEquals(nonce, marker.required("nonce").asText());
            assertEquals(child.pid(), marker.required("pid").asLong());
            assertEquals(
                    child.info().startInstant().orElseThrow().toString(),
                    marker.required("started").asText());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertFalse(child.isAlive());
            return marker;
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("cases")
    void generatedToolQueryItselfSurvivesASecondRealProcessDeathWithoutLosingProviderProofOrBudget(
            Recovery recovery) throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        String nonce = UUID.randomUUID().toString();
        var scenario = recovery.original();
        System.out.println(
                "GENERATED_QUERY_CRASH_START scenario="
                        + recovery
                        + " directory="
                        + directory
                        + " nonce="
                        + nonce);
        var first = killAt(launch(recovery, nonce, null), "boundary", "first.log", nonce);
        var id = UUID.fromString(first.required("runId").asText());
        var second = killAt(launch(recovery, nonce, id), "query.boundary", "second.log", nonce);
        assertEquals(id.toString(), second.required("runId").asText());
        assertEquals(scenario.cut().name(), first.required("cut").asText());
        assertEquals(scenario.boundary(), first.required("boundary").asText());
        assertEquals(recovery.cut().name(), second.required("cut").asText());
        assertEquals(recovery.boundary(), second.required("boundary").asText());
        assertNotEquals(first.required("pid").asLong(), second.required("pid").asLong());
        var fixture = fixture(directory, scenario, null);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var remote = DriverManager.getConnection(url(directory, "provider"));
                var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var saved = store.load(id).orElseThrow();
            assertEquals(2, saved.ownerEpoch());
            assertEquals(saved.graph(), fixture.job().graphReference().orElseThrow());
            if (!recovery.boundary().equals("entered"))
                assertEquals(
                        second.required("revision").asLong()
                                - (recovery.boundary().equals("before") ? 1 : 0),
                        saved.revision());
            var handle = await(engine.resume(id));
            drive(handle, nonce);
            var result = await(handle.completion());
            boolean unknown = scenario.resolution() == AgentOperationResolution.Status.UNKNOWN;
            assertEquals(!unknown, result.isSucceed(), () -> recovery + ": " + result.cause());
            if (unknown)
                assertEquals(
                        scenario.mode() == GraphEvolutionMode.PATCH_SCOPE
                                ? "UNKNOWN_EFFECT"
                                : "GRAPH_PLAN_EXECUTION_FAILED",
                        result.cause().getMessage());
            else
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
            var usage = AgentEvent.latestUsage(handle).orElseThrow();
            assertTrue(usage.sealed());
            assertEquals(unknown ? 1 : 2, usage.modelCalls());
            assertEquals(unknown ? scenario.slot() + 1 : 2, usage.toolCalls());
            assertEquals(unknown ? 5 : 10, usage.spentTokens().intValueExact());
            assertEquals(
                    unknown ? 3 * scenario.slot() : 6,
                    usage.spentEstimatedCostMicros().intValueExact());
            assertEquals(unknown ? 3 : 0, usage.reservedEstimatedCostMicros().intValueExact());
            assertEquals(unknown ? 1 : 0, usage.uncertainRequests());
            assertEquals(unknown ? 1 : 0, usage.inFlightRequests());
            assertEquals(0, usage.reservedTokens().signum());
            assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
            assertEquals(unknown ? 1 : 2, provider.calls("MODEL").size());
            int effects = unknown ? scenario.slot() + 1 : 2;
            assertEquals(
                    effects == 1 ? List.of(40) : List.of(40, 41),
                    provider.calls("EFFECT").stream().map(Call::value).toList());
            assertEquals(
                    unknown
                            ? scenario.slot() + 1
                            : scenario.resolution() == AgentOperationResolution.Status.NOT_STARTED
                                    ? 3
                                    : 2,
                    provider.calls("INVOKE").size());
            if (scenario.slot() == 1)
                assertEquals(
                        1,
                        provider.calls("INVOKE").stream()
                                .filter(call -> call.value() == 40)
                                .count());
            boolean reachedQuery =
                    recovery.cut() == Cut.QUERY_RETURN || recovery.cut() == Cut.QUERY_SETTLEMENT;
            boolean proofSaved =
                    recovery.cut() == Cut.QUERY_SETTLEMENT
                            && recovery.boundary().equals("after")
                            && !unknown;
            int queryCount = reachedQuery && !proofSaved ? 2 : 1;
            var queries = provider.calls("QUERY");
            assertEquals(queryCount, queries.size());
            assertEquals(
                    queryCount, provider.calls("QUERY_" + scenario.resolution().name()).size());
            assertEquals(first.required("operationKey").asText(), queries.get(0).key());
            assertEquals(
                    queryCount == 2 ? List.of(2L, 3L) : List.of(reachedQuery ? 2L : 3L),
                    queries.stream().map(Call::epoch).toList());
            for (var query : queries) {
                assertEquals(40 + scenario.slot(), query.value());
                assertEquals(queries.get(0).key(), query.key());
            }
            assertThrows(
                    IllegalStateException.class,
                    () -> provider.effect(queries.get(0).key(), 40 + scenario.slot(), 1));
            assertEquals(saved.deadline(), store.load(id).orElseThrow().deadline());
            assertEquals(3, store.load(id).orElseThrow().ownerEpoch());
            long sequence = 0;
            var ids = new HashSet<UUID>();
            List<StoredEvent> events;
            do {
                events = store.pendingEvents(id, sequence, 128);
                for (var event : events) {
                    assertEquals(++sequence, event.sequence());
                    assertTrue(ids.add(event.eventId()));
                }
            } while (events.size() == 128);
            assertTrue(sequence > 0);
            System.out.println(
                    "GENERATED_QUERY_CRASH scenario="
                            + recovery
                            + " nonce="
                            + nonce
                            + " pids="
                            + first.required("pid")
                            + ","
                            + second.required("pid")
                            + " queries="
                            + queries
                            + " usage="
                            + usage);
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var mode = GraphEvolutionMode.valueOf(args[1]);
        int slot = Integer.parseInt(args[2]);
        var resolution = AgentOperationResolution.Status.valueOf(args[3]);
        var scenario =
                new Scenario(
                        mode,
                        resolution == AgentOperationResolution.Status.NOT_STARTED
                                ? GeneratedToolCrashTest.Cut.PROVIDER_ENTER
                                : GeneratedToolCrashTest.Cut.PROVIDER_EFFECT,
                        "entered",
                        slot,
                        resolution,
                        "allow");
        var recovery = new Recovery(scenario, Cut.valueOf(args[4]), args[5]);
        var window = new QueryWindow(directory, recovery, args[6]);
        var fixture = fixture(directory, scenario, window);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var remote = DriverManager.getConnection(url(directory, "provider"));
                var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        window.wrap(store), fixture.graphs()))
                                        .build())) {
            var handle = await(engine.resume(UUID.fromString(args[7])));
            drive(handle, args[6]);
            new CountDownLatch(1).await();
        }
    }
}
