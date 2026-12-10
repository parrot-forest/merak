package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** Independent installed-JAR consumer; provider facts survive actual process death. */
@Timeout(60)
public class GeneratedToolCrashConsumerTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TaskReference TOOL = new TaskReference("consumer.crash.write", "1"),
            EXPOSED = new TaskReference("consumer.crash.adapter", "1");
    private static final MerakConfigurator CONFIG =
            MerakConfigurator.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .maxInFlightAsyncOperations(1)
                    .build();

    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static JdbcDataSource source(Path directory) {
        var source = new JdbcDataSource();
        source.setURL(url(directory, "run"));
        return source;
    }

    private static void mark(
            Path directory, String nonce, String window, UUID run, String key, WaitSnapshot wait)
            throws Exception {
        var process = ProcessHandle.current();
        var data = new LinkedHashMap<String, Object>();
        data.put("pid", process.pid());
        data.put("started", process.info().startInstant().orElseThrow().toString());
        data.put("nonce", nonce);
        data.put("window", window);
        data.put("run", run.toString());
        data.put("key", key);
        if (wait != null) {
            data.put("wait", wait.waitId().toString());
            data.put("expires", wait.expiresAt().toString());
            data.put("metadata", wait.request().metadata().asMap());
        }
        JSON.writeValue(directory.resolve("marker.tmp").toFile(), data);
        Files.move(
                directory.resolve("marker.tmp"),
                directory.resolve("marker"),
                StandardCopyOption.ATOMIC_MOVE);
        new CountDownLatch(1).await();
    }

    private record Fact(String key, int value, long epoch) {}

    private static final class Provider {
        final String url;

        Provider(Path directory) {
            url = url(directory, "provider");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE operations (op_key VARCHAR(4096) PRIMARY KEY, arg INT NOT NULL, epoch BIGINT NOT NULL, applied BOOLEAN NOT NULL)");
                statement.execute(
                        "CREATE TABLE calls (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind VARCHAR(32), op_key VARCHAR(4096), arg INT, epoch BIGINT)");
            }
        }

        static void record(Connection connection, String kind, String key, int value, long epoch)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "INSERT INTO calls(kind,op_key,arg,epoch) VALUES (?,?,?,?)")) {
                statement.setString(1, kind);
                statement.setString(2, key);
                statement.setInt(3, value);
                statement.setLong(4, epoch);
                assertEquals(1, statement.executeUpdate());
            }
        }

        void recordModel(AgentCallContext context, int turn) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                record(
                        connection,
                        "MODEL",
                        context.operationKey(),
                        turn,
                        context.attempt().ownerEpoch());
            }
        }

        void begin(String key, int value, long epoch) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "INSERT INTO operations SELECT ?,?,?,FALSE WHERE NOT EXISTS (SELECT 1 FROM operations WHERE op_key=?)")) {
                    statement.setString(1, key);
                    statement.setInt(2, value);
                    statement.setLong(3, epoch);
                    statement.setString(4, key);
                    statement.executeUpdate();
                }
                record(connection, "INVOKE", key, value, epoch);
                connection.commit();
            }
        }

        void effect(String key, int value, long epoch) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "SELECT arg,epoch FROM operations WHERE op_key=? FOR UPDATE")) {
                    statement.setString(1, key);
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next());
                        assertEquals(value, rows.getInt(1));
                        if (rows.getLong(2) > epoch) throw new IllegalStateException("Stale owner");
                    }
                }
                try (var statement =
                        connection.prepareStatement(
                                "UPDATE operations SET applied=TRUE,epoch=? WHERE op_key=? AND applied=FALSE")) {
                    statement.setLong(1, epoch);
                    statement.setString(2, key);
                    if (statement.executeUpdate() == 1)
                        record(connection, "EFFECT", key, value, epoch);
                }
                connection.commit();
            }
        }

        AgentOperationResolution<Values> query(
                ToolCall call, AgentCallContext context, String window) throws SQLException {
            int value = call.arguments().require("value", Integer.class);
            boolean applied;
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                try (var statement =
                        connection.prepareStatement(
                                "SELECT arg,epoch,applied FROM operations WHERE op_key=? FOR UPDATE")) {
                    statement.setString(1, context.operationKey());
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next());
                        assertEquals(value, rows.getInt(1));
                        assertTrue(context.attempt().ownerEpoch() > rows.getLong(2));
                        applied = rows.getBoolean(3);
                    }
                }
                try (var statement =
                        connection.prepareStatement(
                                "UPDATE operations SET epoch=? WHERE op_key=?")) {
                    statement.setLong(1, context.attempt().ownerEpoch());
                    statement.setString(2, context.operationKey());
                    assertEquals(1, statement.executeUpdate());
                }
                record(
                        connection,
                        "QUERY",
                        context.operationKey(),
                        value,
                        context.attempt().ownerEpoch());
                record(
                        connection,
                        window,
                        context.operationKey(),
                        value,
                        context.attempt().ownerEpoch());
                connection.commit();
            }
            if (window.equals("UNKNOWN")) return AgentOperationResolution.unknown();
            assertEquals(window.equals("COMPLETED"), applied);
            return applied
                    ? AgentOperationResolution.completed(Values.of("value", value + 1))
                    : AgentOperationResolution.notStarted();
        }

        List<Fact> facts(String kind) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT op_key,arg,epoch FROM calls WHERE kind=? ORDER BY id")) {
                statement.setString(1, kind);
                try (var rows = statement.executeQuery()) {
                    var result = new ArrayList<Fact>();
                    while (rows.next())
                        result.add(new Fact(rows.getString(1), rows.getInt(2), rows.getLong(3)));
                    return result;
                }
            }
        }
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode) {
        var nodes = new ArrayList<Values>();
        for (int index = 0; index < 2; index++) {
            var node = new LinkedHashMap<String, Object>();
            node.put("id", "write." + index);
            node.put(
                    "tasks",
                    List.of(
                            Map.of(
                                    "type",
                                    EXPOSED.type(),
                                    "version",
                                    EXPOSED.version(),
                                    "config",
                                    Map.of(
                                            "arguments",
                                            index == 0 ? Map.of("value", 40) : Map.of()))));
            if (index == 1)
                node.put(
                        "inputBindings",
                        Map.of(
                                "arguments",
                                Map.of("from", "output", "node", "write.0", "key", "value")));
            else if (mode == GraphEvolutionMode.PATCH_SCOPE)
                node.put("dependsOn", List.of("execute"));
            nodes.add(Values.copyOf(node));
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            return GraphEvolutionRequest.patch("consumer.generated.writes", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "consumer.generated.writes",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        nodes.stream().map(Values::asMap).toList()))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private record Fixture(GraphRegistry graphs, MerakJob job, Provider provider) {}

    private static Fixture fixture(
            Path directory, GraphEvolutionMode mode, String window, String nonce, boolean child) {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var provider = new Provider(directory);
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.crash.tool.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context)
                            throws Exception {
                        int value = call.arguments().require("value", Integer.class);
                        provider.begin(
                                context.operationKey(), value, context.attempt().ownerEpoch());
                        if (child && value == 41 && window.equals("NOT_STARTED"))
                            mark(
                                    directory,
                                    nonce,
                                    window,
                                    context.attempt().node().runId(),
                                    context.operationKey(),
                                    null);
                        provider.effect(
                                context.operationKey(), value, context.attempt().ownerEpoch());
                        if (child && value == 41 && !window.equals("WAIT"))
                            mark(
                                    directory,
                                    nonce,
                                    window,
                                    context.attempt().node().runId(),
                                    context.operationKey(),
                                    null);
                        return CompletableFuture.completedStage(Values.of("value", value + 1));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) throws Exception {
                        assertFalse(child);
                        assertEquals(41, call.arguments().require("value", Integer.class));
                        return CompletableFuture.completedStage(
                                provider.query(call, context, window));
                    }
                };
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(40),
                        "write",
                        1,
                        3,
                        Set.of("write"),
                        true,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.crash.model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Committed model cannot be queried");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        int turn = request.usage().modelCalls();
                        provider.recordModel(context, turn);
                        assertTrue(turn <= 2);
                        if (turn == 2) {
                            assertFalse(child);
                            assertEquals(2, request.usage().toolCalls());
                            assertEquals(
                                    6, request.usage().spentEstimatedCostMicros().intValueExact());
                            assertTrue(
                                    request.context().stream()
                                            .anyMatch(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("status")
                                                                            .filter(
                                                                                    "COMPLETED"
                                                                                            ::equals)
                                                                            .isPresent()));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        turn == 1
                                                ? new AgentAction.EvolveGraph(plan(mode))
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "consumer.crash.handlers")
                        .modes(Set.of(mode))
                        .effects(
                                Set.of(
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Effect.WRITE))
                        .build();
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxTurns(4)
                        .maxToolCalls(2)
                        .maxCallsPerTurn(2)
                        .maxParallelTools(1)
                        .maxInFlightRequests(1)
                        .maxTokens(1000)
                        .modelTokenReservation(20)
                        .maxEstimatedCostMicros(1000)
                        .modelCostReservationMicros(5)
                        .maxApprovalWait(Duration.ofSeconds(60))
                        .deadline(Duration.ofSeconds(120))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.crash.model", "1"),
                                model,
                                Values.empty(),
                                "Generate approved writes",
                                new ToolRegistry().register(descriptor, client),
                                Set.of(TOOL),
                                Set.of("write"),
                                ConfigurationSchema.anyObject(),
                                limits,
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL))
                                        .withAuthorization(
                                                new AgentGraphAuthorizationPolicy(
                                                        new TaskReference(
                                                                "consumer.crash.plan.authorizer",
                                                                "1"),
                                                        Set.of("write"),
                                                        true,
                                                        request -> true)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.crash.agent",
                        "1",
                        "consumer.crash.handlers",
                        AgentJobs.graph(definition),
                        null);
        return new Fixture(
                graphs,
                AgentJobs.job("consumer.crash", graph, AgentInput.goal("40 then 41"))
                        .withTimeout(Duration.ofSeconds(120)),
                provider);
    }

    private static Optional<WaitSnapshot> waiting(JobHandle handle) {
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst();
    }

    private static void drive(
            JobHandle handle, Path directory, String nonce, String window, boolean child)
            throws Exception {
        var completion = handle.completion().toCompletableFuture();
        var sent = new HashSet<UUID>();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!completion.isDone()) {
            var wait = waiting(handle);
            if (wait.isPresent() && sent.add(wait.get().waitId())) {
                var current = wait.get();
                if (child
                        && window.equals("WAIT")
                        && current.request()
                                .metadata()
                                .get("kind")
                                .filter("approval"::equals)
                                .isPresent()) {
                    @SuppressWarnings("unchecked")
                    var action =
                            (AgentAction.CallTools)
                                    AgentActionCodec.fromValues(
                                            Values.copyOf(
                                                    (Map<String, Object>)
                                                            current.request()
                                                                    .metadata()
                                                                    .get("action")
                                                                    .orElseThrow()));
                    if (action.calls().get(0).arguments().require("value", Integer.class) == 41)
                        mark(directory, nonce, window, handle.id(), "", current);
                }
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        await(
                                        handle.signal(
                                                current.event(
                                                        UUID.randomUUID(),
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "approved",
                                                                        true,
                                                                        "contentHash",
                                                                        current.request()
                                                                                .metadata()
                                                                                .require(
                                                                                        "contentHash",
                                                                                        String
                                                                                                .class))))))
                                .status());
            } else Thread.sleep(1);
            if (System.nanoTime() > until)
                throw new TimeoutException("Installed-JAR generated tool driver stalled");
        }
    }

    static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of("WAIT", "NOT_STARTED", "COMPLETED", "UNKNOWN")
                                        .map(window -> Arguments.of(mode, window)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarSurvivesGeneratedToolProcessDeathUsingOriginalProviderFacts(
            GraphEvolutionMode mode, String window) throws Exception {
        var provider = new Provider(directory);
        provider.initialize();
        String nonce = UUID.randomUUID().toString();
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                mode.name(),
                                window,
                                nonce)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            var path = directory.resolve("marker");
            while (!Files.exists(path) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(path),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (Exception failure) {
                            return failure.toString();
                        }
                    });
            var marker = JSON.readTree(path.toFile());
            assertEquals(nonce, marker.required("nonce").asText());
            assertEquals(child.pid(), marker.required("pid").asLong());
            assertEquals(window, marker.required("window").asText());
            assertEquals(
                    child.info().startInstant().orElseThrow().toString(),
                    marker.required("started").asText());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertFalse(child.isAlive());
            var id = UUID.fromString(marker.required("run").asText());
            var fixture = fixture(directory, mode, window, nonce, false);
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var remote = DriverManager.getConnection(url(directory, "provider"));
                    var store = new JdbcRunStore(source(directory));
                    var engine =
                            MerakEngine.createAndStart(
                                    CONFIG.toBuilder()
                                            .extensions(new ExtensionRegistry())
                                            .durability(
                                                    DurabilityOptions.using(
                                                            store, fixture.graphs()))
                                            .build())) {
                var saved = store.load(id).orElseThrow();
                assertEquals(saved.graph(), fixture.job().graphReference().orElseThrow());
                var handle = await(engine.resume(id));
                if (window.equals("WAIT")) {
                    until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (waiting(handle).isEmpty() && System.nanoTime() < until) Thread.sleep(1);
                    var wait = waiting(handle).orElseThrow();
                    assertEquals(marker.required("wait").asText(), wait.waitId().toString());
                    assertEquals(marker.required("expires").asText(), wait.expiresAt().toString());
                    assertEquals(
                            marker.required("metadata"),
                            JSON.valueToTree(wait.request().metadata().asMap()));
                }
                drive(handle, directory, nonce, window, false);
                var result = await(handle.completion());
                boolean unknown = window.equals("UNKNOWN");
                assertEquals(!unknown, result.isSucceed(), () -> String.valueOf(result.cause()));
                if (unknown)
                    assertEquals(
                            mode == GraphEvolutionMode.PATCH_SCOPE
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
                assertEquals(2, usage.toolCalls());
                assertEquals(unknown ? 5 : 10, usage.spentTokens().intValueExact());
                assertEquals(unknown ? 3 : 6, usage.spentEstimatedCostMicros().intValueExact());
                assertEquals(unknown ? 3 : 0, usage.reservedEstimatedCostMicros().intValueExact());
                assertEquals(unknown ? 1 : 0, usage.uncertainRequests());
                assertEquals(unknown ? 1 : 0, usage.inFlightRequests());
                assertEquals(0, usage.reservedTokens().signum());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(saved.deadline(), store.load(id).orElseThrow().deadline());
                assertEquals(unknown ? 1 : 2, provider.facts("MODEL").size());
                assertEquals(
                        List.of(40, 41),
                        provider.facts("EFFECT").stream().map(Fact::value).toList());
                assertEquals(window.equals("NOT_STARTED") ? 3 : 2, provider.facts("INVOKE").size());
                assertEquals(
                        1,
                        provider.facts("INVOKE").stream()
                                .filter(fact -> fact.value() == 40)
                                .count());
                var queries = provider.facts("QUERY");
                assertEquals(window.equals("WAIT") ? 0 : 1, queries.size());
                if (!queries.isEmpty()) {
                    var query = queries.get(0);
                    assertEquals(marker.required("key").asText(), query.key());
                    assertEquals(41, query.value());
                    assertEquals(2, query.epoch());
                    assertEquals(queries, provider.facts(window));
                    assertThrows(
                            IllegalStateException.class,
                            () -> provider.effect(query.key(), query.value(), 1));
                }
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
                for (var wait : handle.waitSnapshots().values())
                    if (wait.acceptedEventId().isPresent())
                        assertTrue(
                                store.hasReceived(id, wait.acceptedEventId().orElseThrow()),
                                "Plan and tool approvals must both persist deduplication IDs");
                System.out.println(
                        "JAR_GENERATED_TOOL_CRASH mode="
                                + mode
                                + " window="
                                + window
                                + " nonce="
                                + nonce
                                + " pid="
                                + marker.required("pid").asLong()
                                + " queries="
                                + queries
                                + " usage="
                                + usage);
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var mode = GraphEvolutionMode.valueOf(args[1]);
        var window = args[2];
        var nonce = args[3];
        var fixture = fixture(directory, mode, window, nonce, true);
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
            var handle = await(engine.submitDurable(fixture.job()));
            drive(handle, directory, nonce, window, true);
            new CountDownLatch(1).await();
        }
    }
}
