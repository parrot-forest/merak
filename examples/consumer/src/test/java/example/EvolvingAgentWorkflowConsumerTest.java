package example;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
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

/** 设计17的串联宿主流程；运行结构由模型和实际搜索结果共同决定。 */
@Timeout(90)
public class EvolvingAgentWorkflowConsumerTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TaskReference STEP = new TaskReference("consumer.workflow.step", "1"),
            SEARCH = new TaskReference("consumer.workflow.search", "1"),
            EXPOSED = new TaskReference("consumer.workflow.search-task", "1");
    private static final MerakConfigurator CONFIG =
            MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(12, TimeUnit.SECONDS);
    }

    private static String url(Path directory, String name) {
        return "jdbc:h2:file:"
                + directory.resolve(name)
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path directory) {
        var data = new JdbcDataSource();
        data.setURL(url(directory, "run"));
        return data;
    }

    private static final class Facts {
        final String url;

        Facts(Path directory) {
            url = url(directory, "facts");
        }

        void initialize() throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE facts (seq BIGINT GENERATED ALWAYS AS IDENTITY, kind VARCHAR(32), op_key VARCHAR(4096), val INT, epoch BIGINT)");
            }
        }

        void add(String kind, String key, int value, long epoch) {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "INSERT INTO facts(kind,op_key,val,epoch) VALUES (?,?,?,?)")) {
                statement.setString(1, kind);
                statement.setString(2, key);
                statement.setInt(3, value);
                statement.setLong(4, epoch);
                assertEquals(1, statement.executeUpdate());
            } catch (SQLException failure) {
                throw new IllegalStateException(failure);
            }
        }

        int count(String kind) throws SQLException {
            try (var connection = DriverManager.getConnection(url);
                    var statement =
                            connection.prepareStatement(
                                    "SELECT COUNT(*) FROM facts WHERE kind=?")) {
                statement.setString(1, kind);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    return rows.getInt(1);
                }
            }
        }
    }

    private static Values node(
            String id,
            List<String> dependsOn,
            String role,
            Values configuration,
            boolean evolving) {
        var config = Values.of("role", role).mergedWith(configuration);
        var row = new LinkedHashMap<String, Object>();
        row.put("id", id);
        row.put("dependsOn", dependsOn);
        row.put(
                "tasks",
                List.of(
                        Map.of(
                                "type",
                                STEP.type(),
                                "version",
                                STEP.version(),
                                "config",
                                config.asMap())));
        if (evolving) row.put("inheritEvolution", true);
        return Values.copyOf(row);
    }

    private static GraphDocument document(List<Values> nodes) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                nodes.stream().map(Values::asMap).toList())));
    }

    private static GraphDocument searchPlan(int count) {
        var nodes = new ArrayList<Values>();
        var names = new ArrayList<String>();
        for (int index = 1; index <= count; index++) {
            String id = "search." + index;
            names.add(id);
            nodes.add(
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    id,
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    EXPOSED.type(),
                                                    "version",
                                                    "1",
                                                    "config",
                                                    Map.of("arguments", Map.of("rank", index)))))));
        }
        nodes.add(node("verify", names, "VERIFY_PLAN", Values.empty(), true));
        nodes.add(node("compare", List.of("verify"), "COMPARE", Values.empty(), true));
        nodes.add(node("draft.a", List.of("compare"), "DRAFT", Values.empty(), false));
        nodes.add(node("draft.b", List.of("compare"), "DRAFT", Values.empty(), false));
        nodes.add(node("deliver", List.of("draft.a", "draft.b"), "DELIVER", Values.empty(), false));
        return document(nodes);
    }

    private static GraphDocument validationPlan(Collection<Integer> scores) {
        var nodes = new ArrayList<Values>();
        var names = new ArrayList<String>();
        for (int score : scores) {
            String id = "check." + score;
            names.add(id);
            nodes.add(node(id, List.of(), "VERIFY", Values.of("score", score), false));
            if (score > 20) {
                String detail = "detail." + score;
                names.add(detail);
                nodes.add(node(detail, List.of(id), "VERIFY", Values.of("score", score), false));
            }
        }
        nodes.add(node("best", names, "REDUCE", Values.empty(), false));
        nodes.add(node("verified.gate", List.of("best"), "WAIT_VERIFY", Values.empty(), false));
        return document(nodes);
    }

    private static GraphPatch selectedRegion(int best) {
        String selected = "selected." + best;
        var choose =
                node(selected, List.of("compare"), "SELECTED", Values.empty(), false)
                        .mergedWith(
                                Values.copyOf(
                                        Map.of(
                                                "inputBindings",
                                                Map.of(
                                                        "selected",
                                                        Map.of(
                                                                "from",
                                                                "output",
                                                                "node",
                                                                "compare",
                                                                "key",
                                                                "selected")))));
        var gate =
                node("patch.gate", List.of(selected), "WAIT_PATCH", Values.empty(), false)
                        .mergedWith(
                                Values.copyOf(
                                        Map.of(
                                                "inputBindings",
                                                Map.of(
                                                        "answer",
                                                        Map.of(
                                                                "from", "output", "node", selected,
                                                                "key", "value")))));
        var reconnect =
                Values.copyOf(
                        Map.of(
                                "dependsOn",
                                List.of("patch.gate"),
                                "inputBindings",
                                Map.of(
                                        "answer",
                                        Map.of(
                                                "from",
                                                "output",
                                                "node",
                                                "patch.gate",
                                                "key",
                                                "answer"))));
        return GraphPatch.builder()
                .replaceRegion(
                        Set.of("draft.a", "draft.b"),
                        List.of(choose, gate),
                        Map.of("deliver", reconnect))
                .build();
    }

    private static void waitFor(MerakTaskContext context, String key) {
        context.requestEventWait(
                new WaitRequest(
                        key,
                        Values.empty(),
                        ConfigurationSchema.anyObject(),
                        Duration.ofSeconds(60),
                        1024));
    }

    private record Fixture(GraphRegistry graphs, MerakJob job, Facts facts, int count) {}

    private static Fixture fixture(Path directory, int count) {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var facts = new Facts(directory);
        var tasks = new TaskRegistry();
        tasks.registerVersion(
                new TaskDescriptor(
                        STEP,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        config ->
                                context -> {
                                    String role = config.require("role", String.class);
                                    var identity = context.attemptIdentity().orElseThrow();
                                    facts.add(
                                            role,
                                            identity.id().toString(),
                                            0,
                                            identity.ownerEpoch());
                                    switch (role) {
                                        case "VERIFY_PLAN" -> {
                                            var scores = new ArrayList<Integer>();
                                            for (var output : context.inputs().values())
                                                scores.add(
                                                        (Integer)
                                                                output.require("value", Map.class)
                                                                        .get("score"));
                                            assertEquals(count, scores.size());
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.subgraph(
                                                            "verify.results",
                                                            validationPlan(scores),
                                                            Values.empty()));
                                        }
                                        case "VERIFY" ->
                                                context.setOutput(
                                                        "score",
                                                        config.require("score", Integer.class));
                                        case "REDUCE" -> {
                                            int best =
                                                    context.inputs().values().stream()
                                                            .mapToInt(
                                                                    value ->
                                                                            value.require(
                                                                                    "score",
                                                                                    Integer.class))
                                                            .max()
                                                            .orElseThrow();
                                            context.setResult("best", best);
                                        }
                                        case "WAIT_VERIFY" -> waitFor(context, "workflow.verify");
                                        case "COMPARE" -> {
                                            int best =
                                                    GraphEvolutionResult.from(
                                                                    context.input("verify"))
                                                            .result()
                                                            .require("best", Integer.class);
                                            context.setOutput("selected", best);
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            "replace.draft",
                                                            0,
                                                            selectedRegion(best)));
                                        }
                                        case "SELECTED" ->
                                                context.setOutput(
                                                        "value",
                                                        context.boundInputs()
                                                                        .require(
                                                                                "selected",
                                                                                Integer.class)
                                                                * 2);
                                        case "WAIT_PATCH" -> {
                                            context.setOutput(
                                                    "answer",
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                            waitFor(context, "workflow.patch");
                                        }
                                        case "DELIVER" ->
                                                context.setResult(
                                                        "answer",
                                                        context.boundInputs()
                                                                .require("answer", Integer.class));
                                        case "TAIL" ->
                                                context.setResult(
                                                        "answer",
                                                        config.require("answer", Integer.class));
                                        case "DRAFT" ->
                                                throw new AssertionError(
                                                        "The replaced future region must never execute");
                                        default -> throw new AssertionError(role);
                                    }
                                });
        var tools =
                new ToolRegistry()
                        .register(
                                new ToolDescriptor(
                                        SEARCH,
                                        ConfigurationSchema.anyObject(),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        Duration.ofSeconds(10),
                                        "search",
                                        1,
                                        3,
                                        Set.of("search"),
                                        false,
                                        merak.agent.CancellationCapability.REQUEST_ONLY),
                                (call, context) -> {
                                    int rank = call.arguments().require("rank", Integer.class);
                                    facts.add(
                                            "SEARCH",
                                            context.operationKey(),
                                            rank,
                                            context.attempt().ownerEpoch());
                                    return CompletableFuture.completedStage(
                                            Values.of("score", rank * 7));
                                });
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.workflow.model.recovery", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("A committed model response was queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = request.usage().modelCalls();
                        facts.add(
                                "MODEL",
                                context.operationKey(),
                                turn,
                                context.attempt().ownerEpoch());
                        assertTrue(turn <= 3);
                        AgentAction action;
                        if (turn == 1)
                            action =
                                    new AgentAction.EvolveGraph(
                                            GraphEvolutionRequest.subgraph(
                                                    "search.compare",
                                                    searchPlan(Integer.parseInt(request.goal())),
                                                    Values.empty()));
                        else {
                            int expected = count * 14 + (turn == 3 ? 1 : 0);
                            assertTrue(
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                    == AgentMessage.Source.RUNTIME)
                                            .anyMatch(
                                                    message ->
                                                            contains(
                                                                    message.content().asMap(),
                                                                    expected)),
                                    "The model must consume the actual completed graph result");
                            assertEquals(count, request.usage().toolCalls());
                            action =
                                    turn == 2
                                            ? new AgentAction.EvolveGraph(
                                                    GraphEvolutionRequest.continueWith(
                                                            "publish.selected",
                                                            document(
                                                                    List.of(
                                                                            node(
                                                                                    "tail."
                                                                                            + expected,
                                                                                    List.of(),
                                                                                    "TAIL",
                                                                                    Values.of(
                                                                                            "answer",
                                                                                            expected
                                                                                                    + 1),
                                                                                    false))),
                                                            Values.empty()))
                                            : new AgentAction.Finish(Values.of("answer", expected));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(tasks, "workflow.handlers.1")
                        .allowTask(STEP)
                        .modes(EnumSet.allOf(GraphEvolutionMode.class))
                        .allowNestedEvolution(true)
                        .effects(
                                Set.of(TaskDescriptor.Effect.PURE, TaskDescriptor.Effect.READ_ONLY))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.workflow.model", "1"),
                                model,
                                Values.empty(),
                                "Search, validate, replace, then publish the selected result",
                                tools,
                                Set.of(SEARCH),
                                Set.of("search"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .deadline(Duration.ofSeconds(120))
                                        .build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, SEARCH)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.workflow",
                        "1",
                        "workflow.handlers.1",
                        AgentJobs.graph(definition),
                        null);
        return new Fixture(
                graphs,
                AgentJobs.job("workflow", graph, AgentInput.goal(Integer.toString(count)))
                        .withTimeout(Duration.ofSeconds(120)),
                facts,
                count);
    }

    private static boolean contains(Object raw, int answer) {
        if (raw instanceof Map<?, ?> map)
            return Objects.equals(map.get("answer"), answer)
                    || map.values().stream().anyMatch(value -> contains(value, answer));
        return raw instanceof List<?> list
                && list.stream().anyMatch(value -> contains(value, answer));
    }

    private static WaitSnapshot waiting(JobHandle handle, String key) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(12),
                () -> {
                    while (true) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING
                                                                && value.request()
                                                                        .key()
                                                                        .equals(key))
                                        .findFirst();
                        if (wait.isPresent()) return wait.get();
                        assertFalse(
                                completion.isDone(),
                                () -> String.valueOf(completion.join().cause()));
                        Thread.sleep(2);
                    }
                });
    }

    private static void signal(JobHandle handle, WaitSnapshot wait) throws Exception {
        assertEquals(
                EventReceipt.Status.ACCEPTED,
                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty()))).status());
    }

    private static List<Long> usage(JobHandle handle) {
        var value = handle.graphEvolutionUsage().orElseThrow();
        return List.of(
                value.proposedOperations(),
                value.appliedOperations(),
                value.generatedNodes(),
                value.generatedEdges(),
                value.documentBytes(),
                value.continuationSegments(),
                value.selfRewrites());
    }

    private static final class Owner implements AutoCloseable {
        final MerakEngine engine;
        final JobHandle handle;

        Owner(JdbcRunStore store, Fixture fixture, UUID id) throws Exception {
            engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, fixture.graphs()))
                                    .build());
            handle =
                    id == null
                            ? await(engine.submitDurable(fixture.job()))
                            : await(engine.resume(id));
        }

        @Override
        public void close() {
            engine.close();
        }
    }

    private static Owner takeover(Owner previous, JdbcRunStore store, Fixture fixture, String key)
            throws Exception {
        var original = waiting(previous.handle, key);
        var budget = usage(previous.handle);
        var deadline = store.load(previous.handle.id()).orElseThrow().deadline();
        await(previous.engine.suspend(previous.handle.id()));
        previous.close();
        var next = new Owner(store, fixture, previous.handle.id());
        var restored = waiting(next.handle, key);
        assertEquals(original.waitId(), restored.waitId());
        assertEquals(original.expiresAt(), restored.expiresAt());
        assertEquals(original.attempt().id(), restored.attempt().id());
        assertEquals(original.attempt().ownerEpoch() + 1, restored.attempt().ownerEpoch());
        assertEquals(budget, usage(next.handle));
        assertEquals(deadline, store.load(next.handle.id()).orElseThrow().deadline());
        assertFalse(previous.handle.cancel());
        assertEquals(
                EventReceipt.Status.WRONG_IDENTITY,
                await(next.handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                        .status());
        return next;
    }

    private static Stream<Arguments> cases() {
        return Stream.of(3, 5)
                .flatMap(
                        count ->
                                Stream.of(
                                                "complete",
                                                "pause",
                                                "cancel.verify",
                                                "cancel.patch",
                                                "kill.verify",
                                                "kill.patch")
                                        .map(ending -> Arguments.of(count, ending)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarExecutesTheWholeAgentNestedValidationFutureRegionAndNewSegmentWorkflow(
            int count, String ending) throws Exception {
        var facts = new Facts(directory);
        facts.initialize();
        UUID id = null;
        com.fasterxml.jackson.databind.JsonNode marker = null;
        if (ending.startsWith("kill.")) {
            String nonce = UUID.randomUUID().toString();
            var process =
                    new ProcessBuilder(
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    getClass().getName(),
                                    directory.toString(),
                                    Integer.toString(count),
                                    ending,
                                    nonce)
                            .redirectErrorStream(true)
                            .redirectOutput(directory.resolve("child.log").toFile())
                            .start();
            try {
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
                var path = directory.resolve("marker");
                while (!Files.exists(path) && process.isAlive() && System.nanoTime() < until)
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
                marker = JSON.readTree(path.toFile());
                assertEquals(nonce, marker.required("nonce").asText());
                assertEquals(process.pid(), marker.required("pid").asLong());
                assertEquals(
                        process.info().startInstant().orElseThrow().toString(),
                        marker.required("started").asText());
                assertEquals(ending, marker.required("window").asText());
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                assertFalse(process.isAlive());
                id = UUID.fromString(marker.required("run").asText());
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                }
            }
        }
        var fixture = fixture(directory, count);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var provider = DriverManager.getConnection(url(directory, "facts"));
                var store = new JdbcRunStore(source(directory))) {
            var owner = new Owner(store, fixture, id);
            try {
                if (marker != null) {
                    String key = ending.equals("kill.patch") ? "workflow.patch" : "workflow.verify";
                    var wait = waiting(owner.handle, key);
                    assertEquals(marker.required("wait").asText(), wait.waitId().toString());
                    assertEquals(marker.required("expires").asText(), wait.expiresAt().toString());
                    assertEquals(
                            marker.required("budget").asText(), usage(owner.handle).toString());
                    assertEquals(
                            marker.required("deadline").asText(),
                            store.load(owner.handle.id())
                                    .orElseThrow()
                                    .deadline()
                                    .orElseThrow()
                                    .toString());
                    var attempt = wait.attempt();
                    var old =
                            new AttemptIdentity(
                                    attempt.node(),
                                    attempt.number(),
                                    attempt.id(),
                                    attempt.ownerEpoch() - 1,
                                    attempt.createdRevision());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(
                                            owner.handle.signal(
                                                    new WaitEvent(
                                                            UUID.randomUUID(),
                                                            wait.waitId(),
                                                            old,
                                                            wait.request().key(),
                                                            wait.expiresAt(),
                                                            Values.empty())))
                                    .status());
                }
                boolean afterPatch = ending.equals("kill.patch");
                if (!afterPatch) {
                    waiting(owner.handle, "workflow.verify");
                    assertEquals(count, facts.count("SEARCH"));
                    assertEquals(count + Math.max(0, count - 2), facts.count("VERIFY"));
                    assertEquals(0, facts.count("COMPARE"));
                    if (ending.equals("pause"))
                        owner = takeover(owner, store, fixture, "workflow.verify");
                    if (ending.equals("cancel.verify")) assertTrue(owner.handle.cancel());
                    else signal(owner.handle, waiting(owner.handle, "workflow.verify"));
                }
                if (!ending.equals("cancel.verify")) {
                    var wait = waiting(owner.handle, "workflow.patch");
                    assertEquals(1, facts.count("COMPARE"));
                    assertEquals(1, facts.count("SELECTED"));
                    assertEquals(0, facts.count("DELIVER"));
                    var topology =
                            owner.handle.topologySnapshots().values().stream()
                                    .filter(
                                            value ->
                                                    value.active()
                                                            .containsKey("selected." + count * 7))
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(1, topology.revision());
                    assertFalse(topology.active().containsKey("draft.a"));
                    assertFalse(topology.active().containsKey("draft.b"));
                    if (ending.equals("pause") || ending.startsWith("kill.")) {
                        owner = takeover(owner, store, fixture, "workflow.patch");
                        wait = waiting(owner.handle, "workflow.patch");
                    }
                    if (ending.equals("cancel.patch")) assertTrue(owner.handle.cancel());
                    else signal(owner.handle, wait);
                }
                var result = await(owner.handle.completion());
                boolean cancelled = ending.startsWith("cancel.");
                assertEquals(
                        cancelled
                                ? MerakJobResult.Status.CANCELLED
                                : MerakJobResult.Status.SUCCEEDED,
                        result.status(),
                        () -> String.valueOf(result.cause()));
                var budget = AgentEvent.latestUsage(owner.handle).orElseThrow();
                assertTrue(budget.sealed());
                assertEquals(count, budget.toolCalls());
                assertEquals(count * 3, budget.spentEstimatedCostMicros().intValueExact());
                assertEquals(0, budget.reservedTokens().signum());
                assertEquals(0, budget.reservedEstimatedCostMicros().signum());
                assertEquals(0, budget.uncertainRequests());
                assertEquals(cancelled ? 1 : 3, facts.count("MODEL"));
                assertEquals(cancelled ? 2 : 6, budget.spentTokens().intValueExact());
                assertEquals(0, facts.count("DRAFT"));
                assertEquals(1, facts.count("VERIFY_PLAN"));
                assertEquals(1, facts.count("REDUCE"));
                assertEquals(1, facts.count("WAIT_VERIFY"));
                if (!cancelled) {
                    assertEquals(
                            count * 14 + 1,
                            AgentResult.from(result.result())
                                    .output()
                                    .require("answer", Integer.class));
                    assertEquals(1, facts.count("DELIVER"));
                    assertEquals(1, facts.count("TAIL"));
                    assertEquals(
                            4,
                            owner.handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                } else {
                    assertEquals(0, facts.count("DELIVER"));
                    assertEquals(0, facts.count("TAIL"));
                }
                var terminalEngine = owner.engine;
                assertTimeoutPreemptively(
                        Duration.ofSeconds(8),
                        () -> {
                            while (terminalEngine.activeJobCount() != 0
                                    || terminalEngine.resourceStatistics().admittedNodes() != 0)
                                Thread.sleep(2);
                        });
            } finally {
                owner.close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        int count = Integer.parseInt(args[1]);
        var fixture = fixture(directory, count);
        try (var database = DriverManager.getConnection(url(directory, "run"));
                var provider = DriverManager.getConnection(url(directory, "facts"));
                var store = new JdbcRunStore(source(directory));
                var owner = new Owner(store, fixture, null)) {
            var wait = waiting(owner.handle, "workflow.verify");
            if (args[2].equals("kill.patch")) {
                signal(owner.handle, wait);
                wait = waiting(owner.handle, "workflow.patch");
            }
            var process = ProcessHandle.current();
            var marker = new LinkedHashMap<String, Object>();
            marker.put("nonce", args[3]);
            marker.put("pid", process.pid());
            marker.put("started", process.info().startInstant().orElseThrow().toString());
            marker.put("window", args[2]);
            marker.put("run", owner.handle.id().toString());
            marker.put("wait", wait.waitId().toString());
            marker.put("expires", wait.expiresAt().toString());
            marker.put("budget", usage(owner.handle).toString());
            marker.put(
                    "deadline",
                    store.load(owner.handle.id())
                            .orElseThrow()
                            .deadline()
                            .orElseThrow()
                            .toString());
            JSON.writeValue(directory.resolve("marker.tmp").toFile(), marker);
            Files.move(
                    directory.resolve("marker.tmp"),
                    directory.resolve("marker"),
                    StandardCopyOption.ATOMIC_MOVE);
            new CountDownLatch(1).await();
        }
    }
}
