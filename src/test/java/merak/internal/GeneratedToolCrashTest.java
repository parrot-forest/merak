package merak.internal;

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
import java.lang.reflect.*;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** Actual generated ToolAdapter write pipelines, independent provider facts, real child JVM death. */
@Timeout(60)
public class GeneratedToolCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SESSION = "merak.agent.session.v1";
    private static final TaskReference TOOL = new TaskReference("crash.generated.write", "7"),
            EXPOSED = new TaskReference("crash.generated.adapter", "1");
    static final MerakConfigurator CONFIG =
            MerakConfigurator.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .maxInFlightAsyncOperations(1)
                    .build();

    enum Cut {
        PLAN_WAIT,
        PLAN_EVENT,
        TOOL_WAIT,
        TOOL_EVENT,
        INVOKE_INTENT,
        RESULT_SETTLEMENT,
        PROVIDER_ENTER,
        PROVIDER_EFFECT
    }

    record Scenario(
            GraphEvolutionMode mode,
            Cut cut,
            String boundary,
            int slot,
            AgentOperationResolution.Status resolution,
            String ending) {}

    static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    static JdbcDataSource source(Path directory) {
        var data = new JdbcDataSource();
        data.setURL(url(directory, "run"));
        return data;
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    static Optional<Values> session(StoredRun run) {
        return owner(run)
                .get("taskStates")
                .map(CheckpointValues::object)
                .flatMap(states -> states.get(SESSION))
                .map(CheckpointValues::object)
                .map(row -> CheckpointValues.object(CheckpointValues.get(row, "data")));
    }

    static long sessionRevision(StoredRun run) {
        return owner(run)
                .get("taskStates")
                .map(CheckpointValues::object)
                .flatMap(states -> states.get(SESSION))
                .map(CheckpointValues::object)
                .map(row -> CheckpointValues.number(row, "revision"))
                .orElse(0L);
    }

    private static Optional<ToolCall> call(Values operation) {
        var calls = CheckpointValues.list(operation, "call");
        return calls.isEmpty()
                ? Optional.empty()
                : Optional.of(
                        ((AgentAction.CallTools)
                                        AgentActionCodec.fromValues(
                                                CheckpointValues.object(calls.get(0))))
                                .calls()
                                .get(0));
    }

    static Optional<Values> toolOperation(StoredRun run, int slot) {
        return session(run).stream()
                .flatMap(state -> CheckpointValues.list(state, "operations").stream())
                .map(CheckpointValues::object)
                .filter(
                        operation ->
                                call(operation)
                                        .map(
                                                value ->
                                                        value.arguments()
                                                                        .require(
                                                                                "value",
                                                                                Integer.class)
                                                                == 40 + slot)
                                        .orElse(false))
                .findFirst();
    }

    private static Optional<WaitSnapshot> approval(StoredRun run, int slot, boolean plan) {
        return waits(run).stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .filter(
                        wait -> {
                            var metadata = wait.request().metadata();
                            String kind = metadata.get("kind").map(String::valueOf).orElse("");
                            if (plan) return kind.equals("graphEvolutionApproval");
                            if (!kind.equals("approval")) return false;
                            var action =
                                    (AgentAction.CallTools)
                                            AgentActionCodec.fromValues(
                                                    CheckpointValues.object(
                                                            metadata.get("action").orElseThrow()));
                            return action.calls().get(0).arguments().require("value", Integer.class)
                                    == 40 + slot;
                        })
                .findFirst();
    }

    private static List<WaitSnapshot> waits(StoredRun run) {
        return CheckpointValues.list(
                        CheckpointValues.object(CheckpointValues.get(owner(run), "waitHistory")),
                        "waits")
                .stream()
                .map(CheckpointValues::waitSnapshot)
                .toList();
    }

    private static UUID eventId(String nonce, int slot) {
        return UUID.nameUUIDFromBytes(
                (nonce + ":approval:" + slot).getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static Values approved(WaitSnapshot wait, String hash) {
        return Values.copyOf(Map.of("approved", true, "contentHash", hash));
    }

    static class Window {
        final Path directory;
        final Scenario scenario;
        final String nonce, markerName;
        final AtomicReference<StoreCommit> selected = new AtomicReference<>(),
                latest = new AtomicReference<>();

        Window(Path directory, Scenario scenario, String nonce) {
            this(directory, scenario, nonce, "boundary");
        }

        Window(Path directory, Scenario scenario, String nonce, String markerName) {
            this.directory = directory;
            this.scenario = scenario;
            this.nonce = nonce;
            this.markerName = markerName;
        }

        String markerCut() {
            return scenario.cut().name();
        }

        String markerBoundary() {
            return scenario.boundary();
        }

        void pause(StoreCommit commit, AgentCallContext sdk) throws Exception {
            var process = ProcessHandle.current();
            var data = new LinkedHashMap<String, Object>();
            data.put("runId", commit.next().runId().toString());
            data.put("revision", commit.next().revision());
            data.put("pid", process.pid());
            data.put("started", process.info().startInstant().orElseThrow().toString());
            data.put("nonce", nonce);
            data.put("cut", markerCut());
            data.put("boundary", markerBoundary());
            data.put("slot", scenario.slot());
            data.put("sessionRevision", sessionRevision(commit.next()));
            var wait =
                    approval(
                            commit.next(),
                            scenario.slot(),
                            scenario.cut() == Cut.PLAN_WAIT || scenario.cut() == Cut.PLAN_EVENT);
            data.put(
                    "wait",
                    wait.map(value -> List.of(CheckpointValues.waitSnapshot(value)))
                            .orElse(List.of()));
            toolOperation(commit.next(), scenario.slot())
                    .ifPresent(
                            operation ->
                                    data.put(
                                            "operationKey",
                                            CheckpointValues.text(operation, "key")));
            if (sdk != null) {
                data.put("sdkAttempt", CheckpointValues.attempt(sdk.attempt()));
                data.put("sdkKey", sdk.operationKey());
            }
            JSON.writeValue(directory.resolve(markerName + ".tmp").toFile(), data);
            Files.move(
                    directory.resolve(markerName + ".tmp"),
                    directory.resolve(markerName),
                    StandardCopyOption.ATOMIC_MOVE);
            new CountDownLatch(1).await();
        }

        void provider(Cut cut, AgentCallContext context, int value) throws Exception {
            if (scenario.cut() == cut && value == 40 + scenario.slot())
                pause(Objects.requireNonNull(latest.get()), context);
        }

        void queryEnter(AgentCallContext context, int value) throws Exception {}

        void queryReturned(AgentCallContext context, int value) throws Exception {}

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
                                boolean matches =
                                        switch (scenario.cut()) {
                                            case PLAN_WAIT ->
                                                    approval(commit.next(), 0, true).isPresent();
                                            case PLAN_EVENT ->
                                                    commit.receivedEventIds()
                                                            .contains(eventId(nonce, -1));
                                            case TOOL_WAIT ->
                                                    approval(commit.next(), scenario.slot(), false)
                                                            .isPresent();
                                            case TOOL_EVENT ->
                                                    commit.receivedEventIds()
                                                            .contains(
                                                                    eventId(
                                                                            nonce,
                                                                            scenario.slot()));
                                            case INVOKE_INTENT ->
                                                    toolOperation(commit.next(), scenario.slot())
                                                            .map(
                                                                    row ->
                                                                            CheckpointValues.text(
                                                                                            row,
                                                                                            "phase")
                                                                                    .equals(
                                                                                            "STARTED"))
                                                            .orElse(false);
                                            case RESULT_SETTLEMENT ->
                                                    toolOperation(commit.next(), scenario.slot())
                                                            .map(
                                                                    row ->
                                                                            CheckpointValues.text(
                                                                                            row,
                                                                                            "phase")
                                                                                    .equals(
                                                                                            "SUCCEEDED"))
                                                            .orElse(false);
                                            default -> false;
                                        };
                                boolean stop = matches && selected.compareAndSet(null, commit);
                                if (stop && scenario.boundary().equals("before"))
                                    pause(commit, null);
                                var result = store.commit(commit);
                                assertEquals(RunStore.WriteResult.APPLIED, result);
                                latest.set(commit);
                                if (stop && scenario.boundary().equals("after"))
                                    pause(commit, null);
                                return result;
                            });
        }
    }

    record Call(String kind, String key, int value, long epoch) {}

    static final class Provider {
        final String url;

        Provider(Path directory) {
            url = url(directory, "provider");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE IF NOT EXISTS operations (op_key VARCHAR(4096) PRIMARY KEY, arg_value INT NOT NULL, epoch BIGINT NOT NULL, applied BOOLEAN NOT NULL)");
                statement.execute(
                        "CREATE TABLE IF NOT EXISTS calls (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind VARCHAR(32) NOT NULL, op_key VARCHAR(4096) NOT NULL, arg_value INT NOT NULL, epoch BIGINT NOT NULL)");
            }
        }

        private static void record(
                Connection connection, String kind, String key, int value, long epoch)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "INSERT INTO calls(kind,op_key,arg_value,epoch) VALUES (?,?,?,?)")) {
                statement.setString(1, kind);
                statement.setString(2, key);
                statement.setInt(3, value);
                statement.setLong(4, epoch);
                assertEquals(1, statement.executeUpdate());
            }
        }

        void model(AgentCallContext context, int turn) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                record(
                        connection,
                        "MODEL",
                        context.operationKey(),
                        turn,
                        context.attempt().ownerEpoch());
            }
        }

        private static void existing(Connection connection, String key, int value, long epoch)
                throws SQLException {
            try (var statement =
                    connection.prepareStatement(
                            "SELECT arg_value,epoch FROM operations WHERE op_key=? FOR UPDATE")) {
                statement.setString(1, key);
                try (var rows = statement.executeQuery()) {
                    if (rows.next()) {
                        if (rows.getLong(2) > epoch)
                            throw new IllegalStateException("Stale provider owner");
                        assertEquals(value, rows.getInt(1), "Recovery must retain exact arguments");
                    }
                }
            }
        }

        void begin(String key, int value, long epoch) throws SQLException {
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                existing(connection, key, value, epoch);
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
                existing(connection, key, value, epoch);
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
                ToolCall call, AgentCallContext context, boolean unknown) throws SQLException {
            int value = call.arguments().require("value", Integer.class);
            boolean applied;
            try (var connection = DriverManager.getConnection(url)) {
                connection.setAutoCommit(false);
                existing(connection, context.operationKey(), value, context.attempt().ownerEpoch());
                try (var statement =
                        connection.prepareStatement(
                                "SELECT applied FROM operations WHERE op_key=?")) {
                    statement.setString(1, context.operationKey());
                    try (var rows = statement.executeQuery()) {
                        applied = rows.next() && rows.getBoolean(1);
                    }
                }
                try (var statement =
                        connection.prepareStatement(
                                "MERGE INTO operations(op_key,arg_value,epoch,applied) KEY(op_key) VALUES (?,?,?,?)")) {
                    statement.setString(1, context.operationKey());
                    statement.setInt(2, value);
                    statement.setLong(3, context.attempt().ownerEpoch());
                    statement.setBoolean(4, applied);
                    statement.executeUpdate();
                }
                record(
                        connection,
                        "QUERY",
                        context.operationKey(),
                        value,
                        context.attempt().ownerEpoch());
                record(
                        connection,
                        "QUERY_" + (unknown ? "UNKNOWN" : applied ? "COMPLETED" : "NOT_STARTED"),
                        context.operationKey(),
                        value,
                        context.attempt().ownerEpoch());
                connection.commit();
            }
            return unknown
                    ? AgentOperationResolution.unknown()
                    : applied
                            ? AgentOperationResolution.completed(Values.of("value", value + 1))
                            : AgentOperationResolution.notStarted();
        }

        List<Call> calls(String kind) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT op_key,arg_value,epoch FROM calls WHERE kind=? ORDER BY id")) {
                statement.setString(1, kind);
                try (var rows = statement.executeQuery()) {
                    var result = new ArrayList<Call>();
                    while (rows.next())
                        result.add(
                                new Call(kind, rows.getString(1), rows.getInt(2), rows.getLong(3)));
                    return result;
                }
            }
        }
    }

    record Fixture(GraphRegistry graphs, MerakJob job, Provider provider, AtomicBoolean allowed) {}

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
            return GraphEvolutionRequest.patch("generated.writes", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "generated.writes",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        nodes.stream().map(Values::asMap).toList()))),
                Values.empty());
    }

    static Fixture fixture(Path directory, Scenario scenario, Window window) {
        var provider = new Provider(directory);
        var allowed = new AtomicBoolean(true);
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("crash.generated.tool.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context)
                            throws Exception {
                        int value = call.arguments().require("value", Integer.class);
                        provider.begin(
                                context.operationKey(), value, context.attempt().ownerEpoch());
                        if (window != null) window.provider(Cut.PROVIDER_ENTER, context, value);
                        provider.effect(
                                context.operationKey(), value, context.attempt().ownerEpoch());
                        if (window != null) window.provider(Cut.PROVIDER_EFFECT, context, value);
                        return CompletableFuture.completedStage(Values.of("value", value + 1));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) throws Exception {
                        assertEquals(
                                40 + scenario.slot(),
                                call.arguments().require("value", Integer.class));
                        int value = call.arguments().require("value", Integer.class);
                        if (window != null) window.queryEnter(context, value);
                        var result =
                                provider.query(
                                        call,
                                        context,
                                        scenario.resolution()
                                                == AgentOperationResolution.Status.UNKNOWN);
                        if (window != null) window.queryReturned(context, value);
                        return CompletableFuture.completedStage(result);
                    }
                };
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.of(
                                "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"integer\"}},\"additionalProperties\":false}"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(40),
                        "write",
                        1,
                        3,
                        Set.of("write"),
                        true);
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("crash.generated.model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError(
                                "Committed generated plan must not be queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) throws Exception {
                        int turn = request.usage().modelCalls();
                        provider.model(context, turn);
                        assertTrue(turn <= 2);
                        if (turn == 2) {
                            assertEquals(2, request.usage().toolCalls());
                            assertEquals(
                                    6, request.usage().spentEstimatedCostMicros().intValueExact());
                            var feedback =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("kind")
                                                                            .filter(
                                                                                    "graphPlan"
                                                                                            ::equals)
                                                                            .isPresent())
                                            .findFirst()
                                            .orElseThrow()
                                            .content();
                            assertEquals("COMPLETED", feedback.require("status", String.class));
                            assertEquals(
                                    scenario.mode().name(), feedback.require("mode", String.class));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        turn == 1
                                                ? new AgentAction.EvolveGraph(plan(scenario.mode()))
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "crash.generated.handlers")
                        .modes(Set.of(scenario.mode()))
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
                        .maxApprovalWait(
                                Duration.ofSeconds(scenario.ending().equals("expire") ? 6 : 60))
                        .deadline(Duration.ofSeconds(120))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("crash.generated.model", "1"),
                                model,
                                Values.empty(),
                                "Generate two approved writes",
                                new ToolRegistry().register(descriptor, client),
                                Set.of(TOOL),
                                Set.of("write"),
                                ConfigurationSchema.anyObject(),
                                limits,
                                new ToolAuthorizationPolicy(
                                        new TaskReference("crash.generated.tool.authorizer", "1"),
                                        request -> allowed.get()))
                        .withGraphPolicy(
                                AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL))
                                        .withAuthorization(
                                                new AgentGraphAuthorizationPolicy(
                                                        new TaskReference(
                                                                "crash.generated.plan.authorizer",
                                                                "1"),
                                                        Set.of("write"),
                                                        true,
                                                        request -> true)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "crash.generated.agent",
                        "1",
                        "crash.generated.handlers",
                        AgentJobs.graph(definition),
                        null);
        return new Fixture(
                graphs,
                AgentJobs.job("crash.generated", graph, AgentInput.goal("40 then 41"))
                        .withTimeout(Duration.ofSeconds(120)),
                provider,
                allowed);
    }

    private static Optional<WaitSnapshot> liveWait(JobHandle handle) {
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst();
    }

    private static int slot(WaitSnapshot wait) {
        var metadata = wait.request().metadata();
        if (metadata.require("kind", String.class).equals("graphEvolutionApproval")) return -1;
        var action =
                (AgentAction.CallTools)
                        AgentActionCodec.fromValues(
                                CheckpointValues.object(metadata.get("action").orElseThrow()));
        return action.calls().get(0).arguments().require("value", Integer.class) - 40;
    }

    static void drive(JobHandle handle, String nonce) throws Exception {
        var sent = new HashSet<UUID>();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        var completion = handle.completion().toCompletableFuture();
        while (!completion.isDone()) {
            var wait = liveWait(handle);
            if (wait.isPresent() && sent.add(wait.get().waitId())) {
                var current = wait.get();
                await(
                        handle.signal(
                                current.event(
                                        eventId(nonce, slot(current)),
                                        approved(
                                                current,
                                                current.request()
                                                        .metadata()
                                                        .require("contentHash", String.class)))));
            } else Thread.sleep(1);
            if (System.nanoTime() > until)
                throw new TimeoutException("Generated tool driver did not finish");
        }
    }

    static Stream<Arguments> cases() {
        var scenarios = new ArrayList<Scenario>();
        for (var mode : GraphEvolutionMode.values()) {
            for (var cut : List.of(Cut.PLAN_WAIT, Cut.PLAN_EVENT))
                for (var boundary : List.of("before", "after"))
                    scenarios.add(
                            new Scenario(
                                    mode,
                                    cut,
                                    boundary,
                                    0,
                                    AgentOperationResolution.Status.COMPLETED,
                                    "allow"));
            for (int slot = 0; slot < 2; slot++) {
                for (var cut :
                        List.of(
                                Cut.TOOL_WAIT,
                                Cut.TOOL_EVENT,
                                Cut.INVOKE_INTENT,
                                Cut.RESULT_SETTLEMENT))
                    for (var boundary : List.of("before", "after"))
                        scenarios.add(
                                new Scenario(
                                        mode,
                                        cut,
                                        boundary,
                                        slot,
                                        AgentOperationResolution.Status.COMPLETED,
                                        "allow"));
                for (var cut : List.of(Cut.PROVIDER_ENTER, Cut.PROVIDER_EFFECT)) {
                    scenarios.add(
                            new Scenario(
                                    mode,
                                    cut,
                                    "entered",
                                    slot,
                                    cut == Cut.PROVIDER_ENTER
                                            ? AgentOperationResolution.Status.NOT_STARTED
                                            : AgentOperationResolution.Status.COMPLETED,
                                    "allow"));
                    scenarios.add(
                            new Scenario(
                                    mode,
                                    cut,
                                    "entered",
                                    slot,
                                    AgentOperationResolution.Status.UNKNOWN,
                                    "allow"));
                }
            }
            for (var ending : List.of("wrongHash", "revoke", "expire", "cancel"))
                scenarios.add(
                        new Scenario(
                                mode,
                                Cut.TOOL_WAIT,
                                "after",
                                1,
                                AgentOperationResolution.Status.COMPLETED,
                                ending));
        }
        assertEquals(128, scenarios.size());
        return scenarios.stream().map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void generatedApprovedWritesSurviveRealProcessDeathWithExactProviderFactsAndOriginalBudget(
            Scenario scenario) throws Exception {
        String nonce = UUID.randomUUID().toString();
        var provider = new Provider(directory);
        provider.initialize();
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                scenario.mode().name(),
                                scenario.cut().name(),
                                scenario.boundary(),
                                String.valueOf(scenario.slot()),
                                scenario.resolution().name(),
                                scenario.ending(),
                                nonce)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            var boundary = directory.resolve("boundary");
            while (!Files.exists(boundary) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(boundary),
                    () -> {
                        try {
                            return scenario
                                    + ": "
                                    + Files.readString(directory.resolve("child.log"));
                        } catch (Exception failure) {
                            return failure.toString();
                        }
                    });
            var marker = JSON.readTree(boundary.toFile());
            assertEquals(nonce, marker.required("nonce").asText());
            assertEquals(child.pid(), marker.required("pid").asLong());
            assertEquals(
                    child.info().startInstant().orElseThrow().toString(),
                    marker.required("started").asText());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertFalse(child.isAlive());
            var id = UUID.fromString(marker.required("runId").asText());
            var fixture = fixture(directory, scenario, null);
            try (var database = DriverManager.getConnection(url(directory, "run"));
                    var remote = DriverManager.getConnection(url(directory, "provider"));
                    var store = new JdbcRunStore(source(directory));
                    var engine =
                            MerakEngine.createAndStart(
                                    CONFIG,
                                    new ExtensionRegistry(),
                                    DurabilityOptions.using(store, fixture.graphs()))) {
                var saved = store.load(id).orElseThrow();
                assertEquals(1, provider.calls("MODEL").size());
                assertEquals(
                        saved.graph(),
                        fixture.job().graphReference().orElseThrow(),
                        "Generated-tool root definition must be stable across JVMs");
                if (scenario.boundary().equals("entered"))
                    assertTrue(saved.revision() >= marker.required("revision").asLong());
                else
                    assertEquals(
                            marker.required("revision").asLong()
                                    - (scenario.boundary().equals("before") ? 1 : 0),
                            saved.revision());
                assertFalse(saved.state().terminal());
                if (scenario.cut() == Cut.PLAN_EVENT || scenario.cut() == Cut.TOOL_EVENT) {
                    int approvedSlot = scenario.cut() == Cut.PLAN_EVENT ? -1 : scenario.slot();
                    assertEquals(
                            scenario.boundary().equals("after"),
                            store.hasReceived(id, eventId(nonce, approvedSlot)));
                }
                validateBeforeClaim(engine, saved, fixture);
                var originalWaits = waits(saved);
                if (scenario.ending().equals("revoke")) fixture.allowed().set(false);
                if (scenario.ending().equals("expire")) {
                    var expires = approval(saved, 1, false).orElseThrow().expiresAt();
                    while (Instant.now().isBefore(expires)) Thread.sleep(5);
                }
                var handle = await(engine.resume(id));
                if (!scenario.ending().equals("expire"))
                    rejectOldApproval(handle, originalWaits, nonce);
                if (scenario.ending().equals("cancel")) assertTrue(handle.cancel());
                else if (scenario.ending().equals("wrongHash")) {
                    var current = awaitWait(handle);
                    var first =
                            originalWaits.stream()
                                    .filter(wait -> slot(wait) == 0)
                                    .findFirst()
                                    .orElseThrow();
                    assertNotEquals(
                            first.request().metadata().require("contentHash", String.class),
                            current.request().metadata().require("contentHash", String.class));
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(
                                            handle.signal(
                                                    current.event(
                                                            eventId(nonce, 1),
                                                            approved(
                                                                    current,
                                                                    first.request()
                                                                            .metadata()
                                                                            .require(
                                                                                    "contentHash",
                                                                                    String
                                                                                            .class)))))
                                    .status());
                } else drive(handle, nonce);
                var result = await(handle.completion());
                boolean unknown = scenario.resolution() == AgentOperationResolution.Status.UNKNOWN;
                boolean negative = !scenario.ending().equals("allow");
                boolean success = !unknown && !negative;
                assertEquals(
                        success,
                        result.isSucceed(),
                        () -> scenario + ": " + result.status() + ": " + result.cause());
                if (!success)
                    assertEquals(
                            scenario.ending().equals("cancel")
                                    ? MerakJobResult.Status.CANCELLED
                                    : MerakJobResult.Status.FAILED,
                            result.status());
                if (unknown)
                    assertEquals(
                            scenario.mode() == GraphEvolutionMode.PATCH_SCOPE
                                    ? "UNKNOWN_EFFECT"
                                    : "GRAPH_PLAN_EXECUTION_FAILED",
                            result.cause().getMessage());
                if (success)
                    assertEquals(
                            42,
                            AgentResult.from(result.result())
                                    .output()
                                    .require("answer", Integer.class));
                var usage = AgentEvent.latestUsage(handle).orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(success ? 2 : 1, usage.modelCalls());
                assertEquals(negative ? 1 : unknown ? scenario.slot() + 1 : 2, usage.toolCalls());
                assertEquals(success ? 10 : 5, usage.spentTokens().intValueExact());
                assertEquals(
                        negative ? 3 : unknown ? 3 * scenario.slot() : 6,
                        usage.spentEstimatedCostMicros().intValueExact());
                assertEquals(unknown ? 3 : 0, usage.reservedEstimatedCostMicros().intValueExact());
                assertEquals(unknown ? 1 : 0, usage.uncertainRequests());
                assertEquals(0, usage.reservedTokens().signum());
                assertEquals(unknown ? 1 : 0, usage.inFlightRequests());
                assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                assertEquals(success ? 2 : 1, provider.calls("MODEL").size());
                int effectCount =
                        negative
                                ? 1
                                : unknown
                                        ? scenario.slot()
                                                + (scenario.cut() == Cut.PROVIDER_EFFECT ? 1 : 0)
                                        : 2;
                var effects = provider.calls("EFFECT");
                assertEquals(
                        effectCount == 0
                                ? List.of()
                                : effectCount == 1 ? List.of(40) : List.of(40, 41),
                        effects.stream().map(Call::value).toList());
                assertEquals(effectCount, effects.stream().map(Call::key).distinct().count());
                var queries = provider.calls("QUERY");
                boolean queried =
                        scenario.cut() == Cut.PROVIDER_ENTER
                                || scenario.cut() == Cut.PROVIDER_EFFECT
                                || scenario.cut() == Cut.INVOKE_INTENT
                                        && scenario.boundary().equals("after")
                                || scenario.cut() == Cut.RESULT_SETTLEMENT
                                        && scenario.boundary().equals("before");
                assertEquals(queried ? 1 : 0, queries.size());
                if (queried) {
                    var query = queries.get(0);
                    assertEquals(40 + scenario.slot(), query.value());
                    assertEquals(2, query.epoch());
                    assertEquals(marker.required("operationKey").asText(), query.key());
                    assertThrows(
                            IllegalStateException.class,
                            () -> provider.effect(query.key(), query.value(), 1));
                    var status =
                            unknown
                                    ? "UNKNOWN"
                                    : scenario.cut() == Cut.PROVIDER_EFFECT
                                                    || scenario.cut() == Cut.RESULT_SETTLEMENT
                                            ? "COMPLETED"
                                            : "NOT_STARTED";
                    assertEquals(
                            List.of(query.key()),
                            provider.calls("QUERY_" + status).stream().map(Call::key).toList());
                }
                assertEquals(
                        negative
                                ? 1
                                : unknown
                                        ? scenario.slot() + 1
                                        : scenario.cut() == Cut.PROVIDER_ENTER ? 3 : 2,
                        provider.calls("INVOKE").size());
                if (scenario.slot() == 1)
                    assertEquals(
                            1,
                            provider.calls("INVOKE").stream()
                                    .filter(call -> call.value() == 40)
                                    .count(),
                            "A completed first write must not run again");
                assertEquals(saved.deadline(), store.load(id).orElseThrow().deadline());
                assertOriginalApprovals(originalWaits, waits(store.load(id).orElseThrow()));
                if (scenario.ending().equals("expire")) {
                    var original = approval(saved, 1, false).orElseThrow();
                    var expired =
                            waits(store.load(id).orElseThrow()).stream()
                                    .filter(wait -> wait.waitId().equals(original.waitId()))
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(WaitSnapshot.Phase.TIMED_OUT, expired.phase());
                    assertTrue(expired.acceptedEventId().isEmpty());
                }
                for (var wait : waits(store.load(id).orElseThrow()))
                    if (wait.acceptedEventId().isPresent())
                        assertTrue(
                                store.hasReceived(id, wait.acceptedEventId().orElseThrow()),
                                "Every accepted approval needs a durable deduplication receipt");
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
                assertEquals(
                        CheckpointValues.number(
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                owner(store.load(id).orElseThrow()), "journal")),
                                "sequence"),
                        sequence);
                System.out.println(
                        "GENERATED_TOOL_CRASH scenario="
                                + scenario
                                + " nonce="
                                + nonce
                                + " pid="
                                + marker.required("pid").asLong()
                                + " effects="
                                + effects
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

    private static WaitSnapshot awaitWait(JobHandle handle) throws Exception {
        var completion = handle.completion().toCompletableFuture();
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (liveWait(handle).isEmpty() && !completion.isDone() && System.nanoTime() < until)
            Thread.sleep(1);
        return liveWait(handle).orElseThrow();
    }

    private static void rejectOldApproval(
            JobHandle handle, List<WaitSnapshot> original, String nonce) throws Exception {
        var waiting =
                original.stream()
                        .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                        .findFirst();
        if (waiting.isEmpty()) return;
        var old = waiting.orElseThrow();
        assertEquals(
                EventReceipt.Status.WRONG_IDENTITY,
                await(
                                handle.signal(
                                        old.event(
                                                eventId(nonce, slot(old)),
                                                approved(
                                                        old,
                                                        old.request()
                                                                .metadata()
                                                                .require(
                                                                        "contentHash",
                                                                        String.class)))))
                        .status());
    }

    private static void assertOriginalApprovals(
            List<WaitSnapshot> original, List<WaitSnapshot> current) {
        for (var saved : original) {
            var recovered =
                    current.stream()
                            .filter(wait -> wait.waitId().equals(saved.waitId()))
                            .findFirst()
                            .orElseThrow();
            assertEquals(saved.expiresAt(), recovered.expiresAt());
            assertEquals(saved.request(), recovered.request());
            if (saved.phase() == WaitSnapshot.Phase.RESUMED)
                assertEquals(saved.acceptedEventId(), recovered.acceptedEventId());
        }
    }

    private static void validateBeforeClaim(MerakEngine engine, StoredRun saved, Fixture fixture)
            throws Exception {
        var field = MerakEngine.class.getDeclaredField("runtime");
        field.setAccessible(true);
        var runtime = field.get(engine);
        var method =
                runtime.getClass()
                        .getDeclaredMethod(
                                "durableSubmission",
                                UUID.class,
                                MerakJob.class,
                                long.class,
                                Instant.class,
                                Optional.class,
                                StoredRun.class,
                                Values.class);
        method.setAccessible(true);
        var expected =
                new StoredRun(
                        saved.runId(),
                        saved.revision() + 1,
                        saved.ownerEpoch() + 1,
                        saved.graph(),
                        saved.codec(),
                        saved.createdAt(),
                        saved.deadline(),
                        saved.state(),
                        saved.suspended(),
                        saved.checkpoint());
        Object prepared = null;
        try {
            prepared =
                    method.invoke(
                            runtime,
                            saved.runId(),
                            fixture.job(),
                            System.nanoTime(),
                            saved.createdAt(),
                            saved.deadline(),
                            expected,
                            owner(saved));
        } catch (InvocationTargetException failure) {
            throw new AssertionError("Generated-tool checkpoint validation", failure.getCause());
        } finally {
            if (prepared != null) {
                var resources = prepared.getClass().getDeclaredMethod("resources");
                resources.setAccessible(true);
                ((AutoCloseable) resources.invoke(prepared)).close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var scenario =
                new Scenario(
                        GraphEvolutionMode.valueOf(args[1]),
                        Cut.valueOf(args[2]),
                        args[3],
                        Integer.parseInt(args[4]),
                        AgentOperationResolution.Status.valueOf(args[5]),
                        args[6]);
        var window = new Window(directory, scenario, args[7]);
        var fixture = fixture(directory, scenario, window);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var remote = DriverManager.getConnection(url(directory, "provider"));
                var store = new JdbcRunStore(source(directory));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG,
                                new ExtensionRegistry(),
                                DurabilityOptions.using(window.wrap(store), fixture.graphs()))) {
            var handle = await(engine.submitDurable(fixture.job()));
            drive(handle, args[7]);
            new CountDownLatch(1).await();
        }
    }
}
