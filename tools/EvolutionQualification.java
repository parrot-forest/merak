import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import java.io.BufferedWriter;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;

/** Exercises runtime-created structures through an installed public JAR. */
public final class EvolutionQualification {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TaskReference
            UNIT = new TaskReference("qualification.evolution.unit", "1"),
            SUM = new TaskReference("qualification.evolution.sum", "1");
    private static final TaskReference
            EXPOSED = new TaskReference("qualification.evolution.tool", "1"),
            TOOL = new TaskReference("qualification.host.increment", "1");
    private final Path output;
    private final BufferedWriter journal;
    private final ControlledWorkers workers = new ControlledWorkers();
    private final MerakEngine engine =
            MerakEngine.createAndStart(configuration().toBuilder().workerExecutor(workers).build());
    private final Map<String, Object> report = new LinkedHashMap<>();
    private final Map<String, Long> scenarios = new TreeMap<>();
    private final List<Map<String, Object>> samples = new ArrayList<>();
    private Map<String, Long> baseline;
    private long sequence, runs, cancellations, recoveries;
    private int histograms;
    private final GraphRegistry graphs = new GraphRegistry();
    private final JdbcRunStore store;
    private final java.sql.Connection databaseConnection;
    private MerakEngine durableEngine;
    private JobHandle durable, durableAgent;

    private record DurableGraphs(PublishedGraph task, PublishedGraph agent) {}

    private final Map<GraphEvolutionMode, DurableGraphs> durableGraphs =
            new EnumMap<>(GraphEvolutionMode.class);
    private GraphEvolutionMode durableMode;
    private long retiredPairs;
    private int durableNodes, durableAttempts;
    private final AtomicInteger durableSeeds = new AtomicInteger(),
            durablePlans = new AtomicInteger(),
            durableTasks = new AtomicInteger();
    private final AtomicInteger durableModels = new AtomicInteger(),
            durableTools = new AtomicInteger();

    private static final class ControlledWorkers extends ThreadPoolExecutor {
        private volatile CountDownLatch pause;

        ControlledWorkers() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(64));
        }

        void pauseDispatch() {
            check(pause == null, "Worker gate already paused");
            pause = new CountDownLatch(1);
        }

        void resumeDispatch() {
            var previous = pause;
            pause = null;
            if (previous != null) previous.countDown();
        }

        @Override
        protected void beforeExecute(Thread thread, Runnable action) {
            var gate = pause;
            if (gate == null) return;
            boolean interrupted = false;
            while (gate.getCount() != 0)
                try {
                    gate.await();
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            if (interrupted) thread.interrupt();
        }
    }

    private static MerakConfigurator configuration() {
        return QualificationRuntime.configure(
                MerakConfigurator.builder()
                        .workerThreads(4)
                        .maxMaterializedNodes(16)
                        .queueCapacity(64)
                        .eventHistoryCapacity(64)
                        .build());
    }

    private EvolutionQualification(Path output) throws Exception {
        this.output = output;
        Files.createDirectory(output);
        journal =
                Files.newBufferedWriter(
                        output.resolve("operations.jsonl"), StandardOpenOption.CREATE_NEW);
        check(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"),
                "Actual JAR required");
        QualificationRuntime.record(report, engine);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + output.resolve("graph-store").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        databaseConnection = data.getConnection();
        store = new JdbcRunStore(data);
        report.put("success", false);
        report.put("started_at", Instant.now().toString());
        report.put("pid", ProcessHandle.current().pid());
        report.put("jdk", System.getProperty("java.version"));
        report.put("scope", "runtime graph evolution, bounded mixed qualification");
        report.put("platform_mechanism_scenarios", List.of("patch.queued-revocation"));
        report.put("samples", samples);
        report.put("scenarios", scenarios);
        report.put("durable_rotation_contract", 1);
        report.put("resource_snapshot_contract", 1);
        report.put(
                "thresholds",
                Map.of(
                        "minimum_short_runs",
                        10000,
                        "minimum_cancellations",
                        2000,
                        "minimum_soak_seconds",
                        3600,
                        "heap_growth_bytes",
                        32L * 1048576,
                        "futures",
                        256,
                        "actor_cells",
                        64,
                        "control_cells",
                        64,
                        "executor_carriers",
                        64,
                        "handles",
                        16,
                        "metadata",
                        1024));
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    private static <T> T await(CompletionStage<T> value) throws Exception {
        return QualificationRuntime.await(value);
    }

    private static void until(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            check(System.nanoTime() < end, "Operation did not settle");
            Thread.sleep(2);
        }
    }

    private static TaskDescriptor pure(TaskReference ref) {
        return new TaskDescriptor(
                ref,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private void record(String scenario, JobHandle handle, String hash, long began)
            throws Exception {
        record(scenario, handle, hash, began, Map.of());
    }

    private void record(
            String scenario, JobHandle handle, String hash, long began, Map<String, Object> facts)
            throws Exception {
        check(
                handle.graphEvolutionUsage().orElseThrow().reservedCandidateNodes() == 0,
                "Candidate reservation leaked");
        scenarios.merge(scenario, 1L, Long::sum);
        var row = new LinkedHashMap<String, Object>();
        row.put("scenario", scenario);
        row.put("run", handle.id());
        row.put("hash", hash);
        row.put("elapsed_ns", System.nanoTime() - began);
        row.put("usage", handle.graphEvolutionUsage().orElseThrow());
        row.put("state", handle.snapshot().orElseThrow().state());
        row.putAll(facts);
        journal.write(JSON.writeValueAsString(row));
        journal.newLine();
    }

    private static GraphEvolutionRequest plan(
            GraphEvolutionMode mode, String source, int count, long nonce) {
        var nodes = new ArrayList<Map<String, Object>>();
        var names = new ArrayList<String>();
        for (int i = 1; i <= count; i++) {
            String id = "value." + nonce + "." + i;
            names.add(id);
            nodes.add(
                    Map.of(
                            "id",
                            id,
                            "dependsOn",
                            mode == GraphEvolutionMode.PATCH_SCOPE ? List.of(source) : List.of(),
                            "tasks",
                            List.of(
                                    Map.of(
                                            "type",
                                            UNIT.type(),
                                            "version",
                                            "1",
                                            "config",
                                            Map.of("value", i)))));
        }
        nodes.add(
                Map.of(
                        "id",
                        "sum." + nonce,
                        "dependsOn",
                        names,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        SUM.type(),
                                        "version",
                                        "1",
                                        "config",
                                        Map.of("expected", count * (count + 1) / 2)))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(node -> patch.addNode(Values.copyOf(node)));
            return GraphEvolutionRequest.patch("plan." + nonce, 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "plan." + nonce,
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private void graphRun(GraphEvolutionMode mode, boolean agent) throws Exception {
        graphRun(mode, agent, 0);
    }

    private void graphRun(GraphEvolutionMode mode, boolean agent, int forced) throws Exception {
        long began = System.nanoTime(), nonce = ++sequence;
        int count = forced > 0 ? forced : 1 + (int) (nonce % 9);
        int expected = agent ? count : count * (count + 1) / 2;
        var calls = new AtomicInteger();
        var sums = new AtomicInteger();
        var models = new AtomicInteger();
        var built = new AtomicReference<GraphEvolutionRequest>();
        var identities = ConcurrentHashMap.<UUID>newKeySet();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                config ->
                                        context -> {
                                            calls.incrementAndGet();
                                            identities.add(
                                                    context.attemptIdentity()
                                                            .orElseThrow()
                                                            .node()
                                                            .runId());
                                            context.setOutput(
                                                    "value",
                                                    config.require("value", Integer.class));
                                        })
                        .registerVersion(
                                pure(SUM),
                                config ->
                                        context -> {
                                            sums.incrementAndGet();
                                            int sum =
                                                    context.inputs().values().stream()
                                                            .mapToInt(
                                                                    value ->
                                                                            value.require(
                                                                                    "value",
                                                                                    Integer.class))
                                                            .sum();
                                            check(
                                                    sum
                                                            == config.require(
                                                                    "expected", Integer.class),
                                                    "Generated dependencies lost an output");
                                            context.setOutput("sum", sum);
                                            context.setResult("sum", sum);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.evolution.handlers")
                        .allowTask(UNIT)
                        .allowTask(SUM)
                        .modes(Set.of(mode))
                        .build();
        MerakJob job;
        if (agent) {
            var descriptor =
                    new ToolDescriptor(
                            TOOL,
                            ConfigurationSchema.of(
                                    "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"integer\"}},\"additionalProperties\":false}"),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            Duration.ofSeconds(5),
                            "lookup",
                            2,
                            3,
                            Set.of("read"),
                            false,
                            merak.agent.CancellationCapability.REQUEST_ONLY);
            var tools =
                    new ToolRegistry()
                            .register(
                                    descriptor,
                                    (call, context) -> {
                                        identities.add(context.attempt().node().runId());
                                        int value =
                                                call.arguments().require("value", Integer.class);
                                        check(
                                                call.arguments()
                                                                .asMap()
                                                                .keySet()
                                                                .equals(Set.of("value"))
                                                        && value == calls.getAndIncrement(),
                                                "Tool did not receive actual bound predecessor output");
                                        return CompletableFuture.completedStage(
                                                Values.of("value", value + 1));
                                    });
            var definition =
                    new AgentDefinition(
                                    new TaskReference("qualification.evolution.model", "1"),
                                    (request, context) -> {
                                        identities.add(context.attempt().node().runId());
                                        if (models.incrementAndGet() == 1) {
                                            var proposal =
                                                    toolPlan(
                                                            mode,
                                                            Integer.parseInt(request.goal()),
                                                            nonce);
                                            built.set(proposal);
                                            return CompletableFuture.completedStage(
                                                    new ModelResponse(
                                                            new AgentAction.EvolveGraph(proposal),
                                                            new ModelResponse.Usage(1, 1, 0)));
                                        }
                                        check(models.get() == 2, "Unexpected model repeat");
                                        var feedback =
                                                request.context().stream()
                                                        .filter(
                                                                value ->
                                                                        value.source()
                                                                                        == AgentMessage
                                                                                                .Source
                                                                                                .RUNTIME
                                                                                && value.content()
                                                                                        .get("kind")
                                                                                        .equals(
                                                                                                Optional
                                                                                                        .of(
                                                                                                                "graphPlan")))
                                                        .reduce((first, last) -> last)
                                                        .orElseThrow()
                                                        .content();
                                        check(
                                                feedback.require("contentHash", String.class)
                                                        .equals(built.get().contentHash()),
                                                "Wrong plan feedback");
                                        check(
                                                hasNumber(feedback.asMap(), "value", expected),
                                                "Wrong Agent feedback result");
                                        check(
                                                request.usage().toolCalls() == count,
                                                "Tool calls escaped the original Agent ledger");
                                        return CompletableFuture.completedStage(
                                                new ModelResponse(
                                                        new AgentAction.Finish(
                                                                Values.of("answer", expected)),
                                                        new ModelResponse.Usage(1, 1, 0)));
                                    },
                                    Values.empty(),
                                    "Return an execution plan, then its result",
                                    tools,
                                    Set.of(TOOL),
                                    Set.of("read"),
                                    ConfigurationSchema.anyObject(),
                                    AgentLimits.defaults(),
                                    merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                    java.util.Optional.empty())
                            .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
            job =
                    AgentJobs.job(
                            "qualification.agent.plan",
                            definition,
                            AgentInput.goal(Integer.toString(count)));
        } else {
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "seed",
                                    List.of(),
                                    () ->
                                            context ->
                                                    context.setOutput(
                                                            "count",
                                                            context.parameters()
                                                                    .require(
                                                                            "count",
                                                                            Integer.class)))
                            .evolvingNode(
                                    "planner",
                                    List.of("seed"),
                                    policy,
                                    () ->
                                            context -> {
                                                var proposal =
                                                        plan(
                                                                mode,
                                                                "planner",
                                                                context.input("seed")
                                                                        .require(
                                                                                "count",
                                                                                Integer.class),
                                                                nonce);
                                                built.set(proposal);
                                                context.requestGraphEvolution(proposal);
                                            })
                            .build();
            job =
                    MerakJob.of("qualification.task.plan", graph)
                            .withParameters(Values.of("count", count));
        }
        var handle = engine.submit(job);
        var result = QualificationRuntime.await(handle, engine);
        check(result.isSucceed(), "Runtime plan failed: " + result.cause());
        check(
                calls.get() == count && sums.get() == (agent ? 0 : 1),
                "Generated factory cardinality");
        check(identities.equals(Set.of(handle.id())), "Generated work escaped the run");
        if (agent) {
            var outcome = AgentResult.from(result.result());
            check(
                    outcome.output().require("answer", Integer.class) == expected
                            && models.get() == 2,
                    "Agent did not consume its plan");
            check(
                    outcome.usage().toolCalls() == count
                            && outcome.usage().spentTokens().intValueExact() == 4
                            && outcome.usage().spentEstimatedCostMicros().intValueExact()
                                    == 3 * count
                            && outcome.usage().sealed(),
                    "Tool cost or model budget changed");
        }
        var usage = handle.graphEvolutionUsage().orElseThrow();
        check(
                usage.appliedOperations() == 1
                        && (agent
                                ? usage.generatedNodes() >= count
                                : usage.generatedNodes() == count + 1),
                "Wrong evolution budget");
        record(
                (agent ? "agent." : "task.")
                        + mode.name()
                        + (forced > 0 ? ".nodes" + (count + 1) : ""),
                handle,
                built.get().contentHash(),
                began);
        runs++;
    }

    private static GraphEvolutionRequest toolPlan(GraphEvolutionMode mode, int count, long nonce) {
        var nodes = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < count; i++) {
            var node = new LinkedHashMap<String, Object>();
            node.put("id", "tool." + nonce + "." + i);
            node.put(
                    "tasks",
                    List.of(
                            Map.of(
                                    "type",
                                    EXPOSED.type(),
                                    "version",
                                    "1",
                                    "config",
                                    Map.of("arguments", i == 0 ? Map.of("value", 0) : Map.of()))));
            if (i == 0 && mode == GraphEvolutionMode.PATCH_SCOPE)
                node.put("dependsOn", List.of("execute"));
            if (i > 0)
                node.put(
                        "inputBindings",
                        Map.of(
                                "arguments",
                                Map.of(
                                        "from",
                                        "output",
                                        "node",
                                        "tool." + nonce + "." + (i - 1),
                                        "key",
                                        "value")));
            nodes.add(node);
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(node -> patch.addNode(Values.copyOf(node)));
            return GraphEvolutionRequest.patch("tools." + nonce, 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "tools." + nonce,
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static boolean hasNumber(Object raw, String key, int expected) {
        if (raw instanceof Map<?, ?> map) {
            if (map.get(key) instanceof Number value && value.intValue() == expected) return true;
            for (var value : map.values()) if (hasNumber(value, key, expected)) return true;
        } else if (raw instanceof List<?> list)
            for (var value : list) if (hasNumber(value, key, expected)) return true;
        return false;
    }

    private static Values unitNode(String id, List<String> dependencies, int value) {
        return Values.copyOf(
                Map.of(
                        "id",
                        id,
                        "dependsOn",
                        dependencies,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        UNIT.type(),
                                        "version",
                                        UNIT.version(),
                                        "config",
                                        Map.of("value", value)))));
    }

    private void sevenOperations() throws Exception {
        long began = System.nanoTime(), nonce = ++sequence;
        var generated = new AtomicInteger();
        var delivered = new AtomicInteger();
        var proposal = new AtomicReference<GraphEvolutionRequest>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                config ->
                                        context -> {
                                            generated.incrementAndGet();
                                            context.setOutput(
                                                    "value",
                                                    config.require("value", Integer.class));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.seven.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        java.util.function.Supplier<Task> old =
                () -> {
                    throw new AssertionError("An atomically removed factory ran");
                };
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "seed",
                                List.of(),
                                () ->
                                        context ->
                                                context.setOutput(
                                                        "value",
                                                        context.parameters()
                                                                .require("value", Integer.class)))
                        .evolvingNode(
                                "planner",
                                List.of("seed"),
                                policy,
                                () ->
                                        context -> {
                                            int value =
                                                    context.input("seed")
                                                            .require("value", Integer.class);
                                            var patch =
                                                    GraphPatch.builder()
                                                            .addNode(
                                                                    unitNode(
                                                                            "review",
                                                                            List.of("planner"),
                                                                            value))
                                                            .replaceNode(
                                                                    unitNode(
                                                                            "replace",
                                                                            List.of("planner"),
                                                                            value + 1))
                                                            .removeNode("discard")
                                                            .addEdge("review", "replace")
                                                            .removeEdge("planner", "replace")
                                                            .replaceRegion(
                                                                    Set.of("draft"),
                                                                    List.of(
                                                                            unitNode(
                                                                                    "compose",
                                                                                    List.of(
                                                                                            "replace"),
                                                                                    value + 2)),
                                                                    Map.of(
                                                                            "deliver",
                                                                            Values.of(
                                                                                    "dependsOn",
                                                                                    List.of(
                                                                                            "compose"))))
                                                            .updateBindings(
                                                                    "deliver",
                                                                    Values.of(
                                                                            "inputBindings",
                                                                            Map.of(
                                                                                    "answer",
                                                                                    Map.of(
                                                                                            "from",
                                                                                            "output",
                                                                                            "node",
                                                                                            "compose",
                                                                                            "key",
                                                                                            "value"))))
                                                            .build();
                                            check(
                                                    patch.operationCount() == 7,
                                                    "Seven-operation matrix changed");
                                            var request =
                                                    GraphEvolutionRequest.patch(
                                                            "seven." + nonce, 0, patch);
                                            proposal.set(request);
                                            context.requestGraphEvolution(request);
                                        })
                        .node("replace", List.of("planner"), old)
                        .node("discard", List.of("planner"), old)
                        .node("draft", List.of("replace"), old)
                        .node(
                                "deliver",
                                List.of("draft"),
                                () ->
                                        context -> {
                                            delivered.incrementAndGet();
                                            context.setResult(
                                                    "answer",
                                                    context.boundInputs()
                                                            .require("answer", Integer.class));
                                        })
                        .build();
        var handle =
                engine.submit(
                        MerakJob.of("qualification.patch.seven", graph)
                                .withParameters(Values.of("value", 40)));
        var result = await(handle.completion());
        check(
                result.isSucceed()
                        && result.result().require("answer", Integer.class) == 42
                        && generated.get() == 3
                        && delivered.get() == 1,
                "Seven operations did not execute their final bound graph");
        var topology = handle.topologySnapshots().get("/");
        check(
                topology.revision() == 1
                        && topology.active()
                                .keySet()
                                .equals(
                                        Set.of(
                                                "seed", "planner", "review", "replace", "compose",
                                                "deliver"))
                        && topology.active().get("replace").node().identity().generation() == 1
                        && topology.retired().size() == 4,
                "Patch did not preserve generations and tombstones");
        record("patch.seven-operations", handle, proposal.get().contentHash(), began);
        runs++;
    }

    private void repeatedEvolution(GraphEvolutionMode mode, int count) throws Exception {
        long began = System.nanoTime(), nonce = ++sequence;
        var generated = new AtomicInteger();
        var hashes = new ArrayList<String>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                config ->
                                        context -> {
                                            check(
                                                    generated.getAndIncrement()
                                                            == config.require(
                                                                    "value", Integer.class),
                                                    "Loop reordered generated work");
                                            context.setOutput("value", generated.get());
                                            if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH) {
                                                int next = generated.get();
                                                var step =
                                                        next == count
                                                                ? LoopStep.finish(
                                                                        Values.of("round", next),
                                                                        Values.of("answer", next))
                                                                : LoopStep.next(
                                                                        Values.of("round", next));
                                                step.toValues().asMap().forEach(context::setResult);
                                            }
                                        });
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxOperationsPerRun(128)
                        .maxValidationAttempts(256)
                        .maxSegments(128)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.repeated.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(limits)
                        .build();
        var bodyBuilder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            int round =
                                                    context.parameters()
                                                            .require("round", Integer.class);
                                            var node =
                                                    unitNode(
                                                            "leaf." + nonce + "." + round,
                                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                                    ? List.of("planner")
                                                                    : List.of(),
                                                            round);
                                            GraphEvolutionRequest request;
                                            if (mode == GraphEvolutionMode.PATCH_SCOPE)
                                                request =
                                                        GraphEvolutionRequest.patch(
                                                                "step." + round,
                                                                0,
                                                                GraphPatch.builder()
                                                                        .addNode(node)
                                                                        .updateBindings(
                                                                                "after",
                                                                                Values.of(
                                                                                        "dependsOn",
                                                                                        List.of(
                                                                                                node
                                                                                                        .require(
                                                                                                                "id",
                                                                                                                String
                                                                                                                        .class))))
                                                                        .build());
                                            else
                                                request =
                                                        new GraphEvolutionRequest(
                                                                "step." + round,
                                                                mode,
                                                                0,
                                                                GraphDocument.of(
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "schemaVersion",
                                                                                        1,
                                                                                        "nodes",
                                                                                        List.of(
                                                                                                node
                                                                                                        .asMap())))),
                                                                Values.empty(),
                                                                null,
                                                                null,
                                                                merak.api.GraphEvolutionRequest
                                                                        .FailurePolicy.FAIL_NODE,
                                                                null);
                                            hashes.add(request.contentHash());
                                            context.requestGraphEvolution(request);
                                        });
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            bodyBuilder.node(
                    "after",
                    List.of("planner"),
                    () ->
                            context -> {
                                int next = context.parameters().require("round", Integer.class) + 1;
                                check(
                                        generated.get() == next,
                                        "Loop advanced before its generated child finished");
                                var step =
                                        next == count
                                                ? LoopStep.finish(
                                                        Values.of("round", next),
                                                        Values.of("answer", next))
                                                : LoopStep.next(Values.of("round", next));
                                step.toValues().asMap().forEach(context::setResult);
                            });
        var body = bodyBuilder.build();
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "rounds",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("round", 0),
                                                                java.util.Optional.empty())))
                        .build();
        var handle = engine.submit(MerakJob.of("qualification.repeated." + mode.name(), graph));
        var result = await(handle.completion());
        check(
                result.isSucceed()
                        && LoopResult.from(result.outputs().get("rounds"))
                                        .output()
                                        .require("answer", Integer.class)
                                == count,
                "Repeated evolution failed: " + result.cause());
        var usage = handle.graphEvolutionUsage().orElseThrow();
        check(
                generated.get() == count
                        && hashes.size() == count
                        && new HashSet<>(hashes).size() == count
                        && usage.appliedOperations() == count
                        && usage.proposedOperations() == count
                        && usage.validationAttempts() == count
                        && usage.documentBytes() > 0,
                "Repeated evolution reset its original cumulative ledger");
        record(
                "repeated." + mode.name() + "." + count,
                handle,
                hashes.get(hashes.size() - 1),
                began);
        runs++;
    }

    private void futureHold() throws Exception {
        long began = System.nanoTime();
        var oldCalls = new AtomicInteger();
        var freshCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                config ->
                                        context -> {
                                            freshCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.hold.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(unitNode("target", List.of("planner"), 42))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), () -> context -> oldCalls.incrementAndGet())
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        context.evolution()
                                                                .prepareEvolution(
                                                                        PrepareEvolutionRequest
                                                                                .region(
                                                                                        0,
                                                                                        "future"))
                                                                .thenApply(
                                                                        hold ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "held",
                                                                                                                hold,
                                                                                                                patch))))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "future",
                                        "planner",
                                        Set.of("target"),
                                        Duration.ofSeconds(10)))
                        .build();
        var handle = engine.submit(MerakJob.of("qualification.future.hold", graph));
        var result = await(handle.completion());
        check(
                result.isSucceed() && oldCalls.get() == 0 && freshCalls.get() == 1,
                "Independent held region escaped its owner");
        var topology = handle.topologySnapshots().get("/");
        check(
                topology.revision() == 1
                        && topology.holds().isEmpty()
                        && topology.barriers().isEmpty(),
                "Future hold leaked");
        record("patch.future-held", handle, patch.contentHash(), began);
        runs++;
    }

    private void queuedRevocation() throws Exception {
        long began = System.nanoTime();
        var original = new CompletableFuture<ScopeTopologySnapshot.Instance>();
        var oldCalls = new AtomicInteger();
        var freshCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(UNIT),
                                config ->
                                        context -> {
                                            freshCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.queued.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(unitNode("target", List.of("planner"), 42))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            var access = context.evolution();
                                            var hold =
                                                    await(
                                                            access.prepareEvolution(
                                                                    PrepareEvolutionRequest.region(
                                                                            0, "future")));
                                            workers.pauseDispatch();
                                            check(
                                                    await(access.release(hold.leaseId())),
                                                    "Future gate release rejected");
                                            ScopeTopologySnapshot snapshot;
                                            long until =
                                                    System.nanoTime()
                                                            + TimeUnit.SECONDS.toNanos(15);
                                            do {
                                                snapshot = await(access.snapshot());
                                                check(
                                                        System.nanoTime() < until,
                                                        "Target did not enter the unclaimed worker queue");
                                            } while (snapshot.active().get("target").node().state()
                                                    != NodeState.QUEUED);
                                            original.complete(snapshot.active().get("target"));
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            "queued", 0, patch));
                                        })
                        .node("target", List.of(), () -> context -> oldCalls.incrementAndGet())
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "future",
                                        "planner",
                                        Set.of("target"),
                                        Duration.ofSeconds(10)))
                        .build();
        var handle =
                engine.submit(
                        MerakJob.of("qualification.queued.revoke", graph),
                        merak.api.RunOptions.builder().executionProfile("platform").build());
        try {
            var before = await(original);
            check(oldCalls.get() == 0, "Queued factory already ran");
            until(() -> handle.topologySnapshots().get("/").revision() == 1);
            var changed = handle.topologySnapshots().get("/");
            var replacement = changed.active().get("target");
            check(
                    !before.instanceId().equals(replacement.instanceId())
                            && replacement.node().identity().generation() == 1
                            && changed.retired().containsKey(before.instanceId())
                            && oldCalls.get() == 0
                            && freshCalls.get() == 0,
                    "Revocation did not wait for the unclaimed dispatch proof");
            workers.resumeDispatch();
            var result = await(handle.completion());
            check(
                    result.isSucceed() && oldCalls.get() == 0 && freshCalls.get() == 1,
                    "Revoked work entered a factory after the worker queue resumed");
            record("patch.queued-revocation", handle, patch.contentHash(), began);
            runs++;
        } finally {
            workers.resumeDispatch();
        }
    }

    private void cancelRun() throws Exception {
        long began = System.nanoTime();
        var entered = new CompletableFuture<Void>();
        var stopped = new CompletableFuture<Void>();
        var late = new CompletableFuture<TaskOutcome>();
        var leaf = new TaskReference("qualification.evolution.cancel", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    context.onCancellation(
                                                            () -> {
                                                                context.acknowledgeCancellation();
                                                                stopped.complete(null);
                                                            });
                                                    entered.complete(null);
                                                    return late;
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.evolution.handlers")
                        .allowTask(leaf)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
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
                                                        "sdk." + ++sequence,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        leaf.type(),
                                                                        "version",
                                                                        "1")))))));
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "cancel",
                                                                document,
                                                                Values.empty())))
                        .build();
        var handle = engine.submit(MerakJob.of("qualification.cancel.plan", graph));
        await(entered);
        check(
                handle.graphEvolutionUsage().orElseThrow().appliedOperations() == 1,
                "No generated scope to cancel");
        check(handle.cancel(), "Cancellation rejected");
        check(
                await(handle.completion()).status() == MerakJobResult.Status.CANCELLED,
                "Cancellation status changed");
        await(stopped);
        late.complete(TaskOutcome.result(Values.of("late", -1)));
        check(
                handle.snapshot().orElseThrow().state() == RunState.CANCELLED,
                "Late generation resurrected the run");
        record("cancel.generated", handle, document.contentHash(), began);
        cancellations++;
    }

    private void stopRun(boolean conflict) throws Exception {
        long began = System.nanoTime();
        var entered = new CompletableFuture<Void>();
        var cancellation = new CompletableFuture<Void>();
        var control = new AtomicReference<AsyncTaskControl>();
        var late = new CompletableFuture<TaskOutcome>();
        var other = new CompletableFuture<TaskOutcome>();
        var newCalls = new AtomicInteger();
        TaskReference old = new TaskReference("qualification.evolution.old", "1"),
                fresh = new TaskReference("qualification.evolution.next", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    control.set(context.control());
                                                    context.onCancellation(
                                                            () -> cancellation.complete(null));
                                                    entered.complete(null);
                                                    return late;
                                                })
                        .registerVersion(
                                pure(fresh),
                                ignored ->
                                        context -> {
                                            newCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.evolution.handlers")
                        .allowTask(fresh)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "target",
                                "dependsOn",
                                List.of("planner"),
                                "tasks",
                                List.of(Map.of("type", fresh.type(), "version", "1"))));
        var patch = GraphPatch.builder().replaceNode(node).build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(old, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        entered.thenCompose(
                                                                        ignored ->
                                                                                context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .stopping(
                                                                                                                0,
                                                                                                                Set
                                                                                                                        .of(
                                                                                                                                "target"),
                                                                                                                Duration
                                                                                                                        .ofSeconds(
                                                                                                                                10))))
                                                                .thenApply(
                                                                        hold ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "stopped",
                                                                                                                hold,
                                                                                                                patch))))
                        .evolvingNode(
                                "other", List.of(), policy, () -> (AsyncTask) context -> other)
                        .build();
        var handle = engine.submit(MerakJob.of("qualification.stop.plan", graph));
        try {
            await(cancellation);
            check(
                    handle.topologySnapshots().get("/").revision() == 0 && newCalls.get() == 0,
                    "Replaced before actual SDK acknowledgement");
            if (conflict) {
                var extra =
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "extra",
                                        "dependsOn",
                                        List.of("planner", "other"),
                                        "tasks",
                                        List.of(Map.of("type", fresh.type(), "version", "1"))));
                other.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch(
                                        "other", 0, GraphPatch.builder().addNode(extra).build())));
                until(() -> handle.topologySnapshots().get("/").revision() == 1);
            } else other.complete(TaskOutcome.empty());
            check(control.get().acknowledgeCancellation(), "SDK acknowledgement lost");
            var result = await(handle.completion());
            if (conflict)
                check(
                        result.status() == MerakJobResult.Status.FAILED
                                && result.cause() instanceof GraphEvolutionException failure
                                && failure.reason()
                                        == GraphEvolutionException.Reason.REVISION_CONFLICT
                                && newCalls.get() == 0,
                        "Stop conflict reason changed");
            else
                check(
                        result.isSucceed()
                                && newCalls.get() == 1
                                && handle.topologySnapshots()
                                                .get("/")
                                                .active()
                                                .get("target")
                                                .node()
                                                .identity()
                                                .generation()
                                        == 1,
                        "Stopped replacement did not run once");
            late.complete(TaskOutcome.result(Values.of("answer", -1)));
            record(
                    conflict ? "patch.stop.conflict" : "patch.stop.confirmed",
                    handle,
                    patch.contentHash(),
                    began);
            runs++;
        } finally {
            if (control.get() != null) control.get().acknowledgeCancellation();
            late.complete(TaskOutcome.empty());
            other.complete(TaskOutcome.empty());
        }
    }

    private WaitSnapshot waiting(JobHandle handle) throws Exception {
        try {
            until(
                    () ->
                            handle.snapshot().orElseThrow().state().terminal()
                                    || handle.waitSnapshots().values().stream()
                                            .anyMatch(
                                                    wait ->
                                                            wait.phase()
                                                                    == WaitSnapshot.Phase.WAITING));
        } catch (Exception failure) {
            var diagnosis = new LinkedHashMap<String, Object>();
            diagnosis.put("run", handle.id().toString());
            diagnosis.put("snapshot", handle.snapshot().orElseThrow().toString());
            diagnosis.put("nodes", handle.nodeSnapshots().toString());
            diagnosis.put("waits", handle.waitSnapshots().toString());
            diagnosis.put("evolutions", handle.graphEvolutions(16, 65536).toString());
            diagnosis.put("models", durableModels.get());
            diagnosis.put("tools", durableTools.get());
            diagnosis.put("resources", durableEngine.resourceStatistics());
            diagnosis.put("storage", durableEngine.storageStatistics());
            diagnosis.put("async", durableEngine.asyncOperationStatistics());
            JSON.writerWithDefaultPrettyPrinter()
                    .writeValue(
                            output.resolve("wait-failure-" + handle.id() + ".json").toFile(),
                            diagnosis);
            var threads =
                    new ProcessBuilder(
                                    Path.of(System.getProperty("java.home"), "bin", "jcmd")
                                            .toString(),
                                    Long.toString(ProcessHandle.current().pid()),
                                    "Thread.print",
                                    "-l")
                            .redirectErrorStream(true)
                            .redirectOutput(output.resolve("wait-failure-threads.txt").toFile())
                            .start();
            if (!threads.waitFor(30, TimeUnit.SECONDS)) threads.destroyForcibly();
            throw failure;
        }
        if (handle.snapshot().orElseThrow().state().terminal()) {
            var result = await(handle.completion());
            throw new IllegalStateException(
                    "Expected a live durable wait, got " + result.status(), result.cause());
        }
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private DurableGraphs buildDurableGraphs(GraphEvolutionMode mode) {
        TaskReference seed = new TaskReference("qualification.durable.seed", "1"),
                planner = new TaskReference("qualification.durable.planner", "1"),
                leaf = new TaskReference("qualification.durable.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(seed),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    durableSeeds.incrementAndGet();
                                                    context.setOutput(
                                                            "name",
                                                            context.parameters()
                                                                    .require("name", String.class));
                                                })
                        .registerVersion(
                                pure(leaf),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    durableTasks.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "qualification.continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofHours(3),
                                                                    1024));
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.evolution.handlers")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        tasks.registerVersion(
                pure(planner),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    durablePlans.incrementAndGet();
                                    var node = new LinkedHashMap<String, Object>();
                                    node.put(
                                            "id",
                                            context.input("seed").require("name", String.class));
                                    node.put(
                                            "tasks",
                                            List.of(Map.of("type", leaf.type(), "version", "1")));
                                    if (mode == GraphEvolutionMode.PATCH_SCOPE)
                                        node.put("dependsOn", List.of("planner"));
                                    var request =
                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                    ? GraphEvolutionRequest.patch(
                                                            "durable",
                                                            0,
                                                            GraphPatch.builder()
                                                                    .addNode(Values.copyOf(node))
                                                                    .build())
                                                    : new GraphEvolutionRequest(
                                                            "durable",
                                                            mode,
                                                            0,
                                                            GraphDocument.of(
                                                                    Values.copyOf(
                                                                            Map.of(
                                                                                    "schemaVersion",
                                                                                    1,
                                                                                    "nodes",
                                                                                    List.of(
                                                                                            node)))),
                                                            Values.empty(),
                                                            null,
                                                            null,
                                                            merak.api.GraphEvolutionRequest
                                                                    .FailurePolicy.FAIL_NODE,
                                                            null);
                                    context.requestGraphEvolution(request);
                                });
        var graph =
                ActorAgentGraph.builder()
                        .node("seed", List.of(), tasks.bind(seed, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of("seed"),
                                policy,
                                tasks.bind(planner, Values.empty()))
                        .build();
        var published =
                graphs.publish(
                        "qualification.evolution.durable." + mode.name(),
                        "1",
                        "qualification.evolution.handlers",
                        graph,
                        null);
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "lookup",
                        2,
                        3,
                        Set.of("read"),
                        false,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var tools =
                new ToolRegistry()
                        .register(
                                descriptor,
                                (call, context) -> {
                                    int value = call.arguments().require("value", Integer.class);
                                    check(
                                            value == durableTools.getAndIncrement(),
                                            "Durable tool inputs changed");
                                    return CompletableFuture.completedStage(
                                            Values.of("value", value + 1));
                                });
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("qualification.durable.model.recovery", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = durableModels.incrementAndGet();
                        check(turn <= 3, "Committed durable model was called again");
                        if (turn == 2)
                            check(
                                    request.usage().toolCalls() == 3
                                            && request.context().stream()
                                                    .anyMatch(
                                                            message ->
                                                                    hasNumber(
                                                                            message.content()
                                                                                    .asMap(),
                                                                            "value",
                                                                            3)),
                                    "Durable model lost real generated tool feedback");
                        AgentAction action =
                                turn == 1
                                        ? new AgentAction.EvolveGraph(toolPlan(mode, 3, 0))
                                        : turn == 2
                                                ? new AgentAction.AwaitEvent(
                                                        "qualification.agent.continue",
                                                        List.of(),
                                                        Duration.ofHours(3))
                                                : new AgentAction.Finish(Values.of("answer", 3));
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new IllegalStateException(
                                "Committed model response unexpectedly required reconciliation");
                    }
                };
        var agentPolicy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "qualification.evolution.handlers")
                        .modes(Set.of(mode))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("qualification.durable.model", "1"),
                                model,
                                Values.empty(),
                                "Return a tool graph, then wait, then finish",
                                tools,
                                Set.of(TOOL),
                                Set.of("read"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .deadline(Duration.ofHours(3))
                                        .maxApprovalWait(Duration.ofHours(3))
                                        .build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(agentPolicy, Map.of(EXPOSED, TOOL)));
        var agentGraph =
                graphs.publish(
                        "qualification.evolution.agent." + mode.name(),
                        "1",
                        "qualification.evolution.handlers",
                        AgentJobs.graph(definition),
                        null);
        return new DurableGraphs(published, agentGraph);
    }

    private void startDurable(GraphEvolutionMode mode) throws Exception {
        check(
                durable == null && durableAgent == null && durableEngine == null,
                "Previous durable pair is still live");
        durableMode = mode;
        durableSeeds.set(0);
        durablePlans.set(0);
        durableTasks.set(0);
        durableModels.set(0);
        durableTools.set(0);
        var definitions = durableGraphs.computeIfAbsent(mode, this::buildDurableGraphs);
        check(
                graphs.versions().size() == durableGraphs.size() * 2
                        && graphs.versions().size() <= 8,
                "Durable registry grew beyond four exact pairs");
        durableEngine =
                MerakEngine.createAndStart(
                        configuration().toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(DurabilityOptions.using(store, graphs))
                                .build());
        durable =
                await(
                        durableEngine.submitDurable(
                                MerakJob.published("qualification.durable", definitions.task())
                                        .withParameters(Values.of("name", "runtime.generated.wait"))
                                        .withTimeout(Duration.ofHours(3))));
        waiting(durable);
        durableAgent =
                await(
                        durableEngine.submitDurable(
                                AgentJobs.job(
                                        "qualification.durable.agent",
                                        definitions.agent(),
                                        AgentInput.goal("three increments"))));
        waiting(durableAgent);
        durableNodes = durableEngine.resourceStatistics().admittedNodes();
        durableAttempts = durableEngine.resourceStatistics().retainedAttemptRecords();
    }

    private Map<String, Object> durableFacts(JobHandle handle) {
        var operations = handle.graphEvolutions(2, 65536).operations();
        check(
                operations.size() == 1 && operations.get(0).mode() == durableMode,
                "Stored run did not execute its selected evolution mode");
        return Map.of(
                "evolution_mode",
                operations.get(0).mode().name(),
                "operation_hash",
                operations.get(0).contentHash(),
                "owner_epoch",
                store.load(handle.id()).orElseThrow().ownerEpoch());
    }

    private RunArchiveReceipt retireDurable(JobHandle handle) {
        acknowledge(handle.id());
        var terminal = store.load(handle.id()).orElseThrow();
        check(terminal.state() == RunState.SUCCEEDED, "Durable pair was not successfully settled");
        var archive =
                store.prepareArchive(handle.id(), terminal.revision(), terminal.ownerEpoch())
                        .orElseThrow();
        check(
                RunArchive.read(
                                archive.encoded(),
                                archive.receipt().archiveSha256(),
                                StoreLimits.defaults().maxCheckpointBytes())
                        .run()
                        .equals(terminal),
                "Durable archive changed the final frame");
        int pages = 0;
        RunRetirement step;
        do {
            step = store.retire(archive.receipt(), Instant.now().plusSeconds(1), 128);
            check(
                    step.removedEntries() <= 128 && ++pages < 1024,
                    "Retirement exceeded its page bound");
        } while (step.status() == RunRetirement.Status.IN_PROGRESS);
        check(
                step.status() == RunRetirement.Status.PURGED
                        && store.isRetired(handle.id())
                        && store.load(handle.id()).isEmpty(),
                "Closed durable run remained in the store");
        return archive.receipt();
    }

    private void finishDurablePair() throws Exception {
        long began = System.nanoTime();
        var wait = waiting(durable);
        check(
                await(durable.signal(wait.event(UUID.randomUUID(), Values.empty()))).status()
                        == EventReceipt.Status.ACCEPTED,
                "Final durable signal rejected");
        check(await(durable.completion()).isSucceed(), "Durable generated scope failed");
        var agentWait = waiting(durableAgent);
        check(
                await(durableAgent.signal(agentWait.event(UUID.randomUUID(), Values.empty())))
                                .status()
                        == EventReceipt.Status.ACCEPTED,
                "Final Agent signal rejected");
        var result = await(durableAgent.completion());
        check(
                result.isSucceed()
                        && AgentResult.from(result.result())
                                        .output()
                                        .require("answer", Integer.class)
                                == 3,
                "Durable Agent did not consume restored feedback");
        var usage = AgentResult.from(result.result()).usage();
        check(
                usage.modelCalls() == 3
                        && usage.toolCalls() == 3
                        && usage.spentTokens().intValueExact() == 6
                        && usage.spentEstimatedCostMicros().intValueExact() == 9
                        && usage.reservedTokens().signum() == 0
                        && usage.reservedEstimatedCostMicros().signum() == 0
                        && usage.uncertainRequests() == 0
                        && usage.sealed(),
                "Final durable Agent budget changed");
        check(
                durableSeeds.get() == 1
                        && durablePlans.get() == 1
                        && durableTasks.get() == 1
                        && durableModels.get() == 3
                        && durableTools.get() == 3,
                "Durable pair replayed saved work");
        var facts = new LinkedHashMap<String, Object>(durableFacts(durable));
        facts.put("agent_run", durableAgent.id());
        var taskArchive = retireDurable(durable);
        var agentArchive = retireDurable(durableAgent);
        facts.put("task_archive", taskArchive.archiveSha256());
        facts.put("agent_archive", agentArchive.archiveSha256());
        facts.put("model_calls", durableModels.get());
        facts.put("tool_calls", durableTools.get());
        record("durable.file.jdbc.retired-pair", durable, "", began, facts);
        retiredPairs++;
        durableEngine.close();
        durableEngine = null;
        durable = null;
        durableAgent = null;
    }

    private void recoverDurable() throws Exception {
        long began = System.nanoTime();
        var previous = durable;
        var wait = waiting(previous);
        var usage = previous.graphEvolutionUsage().orElseThrow();
        var deadline = store.load(previous.id()).orElseThrow().deadline();
        var previousAgent = durableAgent;
        var agentWait = waiting(previousAgent);
        var agentStates = previousAgent.taskStateSnapshots();
        var agentGraphUsage = previousAgent.graphEvolutionUsage().orElseThrow();
        var agentDeadline = store.load(previousAgent.id()).orElseThrow().deadline();
        await(durableEngine.suspend(previous.id()));
        await(durableEngine.suspend(previousAgent.id()));
        durableEngine.close();
        durableEngine =
                MerakEngine.createAndStart(
                        configuration().toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(DurabilityOptions.using(store, graphs))
                                .build());
        durable = await(durableEngine.resume(previous.id()));
        var restored = waiting(durable);
        durableAgent = resumeAgent(previousAgent.id());
        var restoredAgent = waiting(durableAgent);
        check(
                restored.waitId().equals(wait.waitId())
                        && restored.expiresAt().equals(wait.expiresAt()),
                "Wait identity/deadline changed");
        check(
                restored.attempt().ownerEpoch() == wait.attempt().ownerEpoch() + 1
                        && restored.attempt().id().equals(wait.attempt().id()),
                "Wrong restored attempt");
        check(
                durable.graphEvolutionUsage().orElseThrow().equals(usage)
                        && store.load(durable.id()).orElseThrow().deadline().equals(deadline),
                "Restored budget/deadline changed");
        check(
                !previous.cancel()
                        && await(durable.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status()
                                == EventReceipt.Status.WRONG_IDENTITY,
                "Old owner remains active");
        check(
                durableSeeds.get() == 1 && durablePlans.get() == 1 && durableTasks.get() == 1,
                "Recovery regenerated committed structure");
        check(
                restoredAgent.waitId().equals(agentWait.waitId())
                        && restoredAgent.expiresAt().equals(agentWait.expiresAt())
                        && restoredAgent.attempt().id().equals(agentWait.attempt().id()),
                "Durable Agent wait changed");
        check(
                restoredAgent.attempt().ownerEpoch() == agentWait.attempt().ownerEpoch() + 1
                        && !previousAgent.cancel(),
                "Durable Agent old owner remains active");
        check(
                await(durableAgent.signal(agentWait.event(UUID.randomUUID(), Values.empty())))
                                .status()
                        == EventReceipt.Status.WRONG_IDENTITY,
                "Old Agent event accepted");
        check(
                durableAgent.taskStateSnapshots().equals(agentStates)
                        && durableAgent.graphEvolutionUsage().orElseThrow().equals(agentGraphUsage)
                        && store.load(durableAgent.id())
                                .orElseThrow()
                                .deadline()
                                .equals(agentDeadline),
                "Durable Agent budget/deadline changed");
        check(
                durableModels.get() == 2 && durableTools.get() == 3,
                "Durable Agent regenerated committed model or tools");
        acknowledge(durable.id());
        acknowledge(durableAgent.id());
        record("durable.file.jdbc.takeover", durable, "", began, durableFacts(durable));
        record(
                "durable.file.jdbc.agent-tools",
                durableAgent,
                "",
                began,
                durableFacts(durableAgent));
        recoveries++;
    }

    private JobHandle resumeAgent(UUID id) throws Exception {
        if (!Boolean.getBoolean("evolution.diagnostics")) return await(durableEngine.resume(id));
        try (var recording = new jdk.jfr.Recording()) {
            recording.enable("jdk.JavaExceptionThrow").withStackTrace();
            recording.start();
            try {
                return await(durableEngine.resume(id));
            } catch (Exception failure) {
                recording.stop();
                recording.dump(output.resolve("resume-failure.jfr"));
                throw failure;
            }
        }
    }

    private void acknowledge(UUID id) {
        long through = 0;
        for (; ; ) {
            var events = store.pendingEvents(id, 0, 128);
            if (events.isEmpty()) break;
            var owner = store.load(id).orElseThrow().ownerEpoch();
            for (var event : events) {
                check(
                        store.acknowledge(id, owner, event.eventId()),
                        "Outbox acknowledgement rejected");
                through = event.sequence();
            }
        }
        if (through > 0)
            while (store.pruneAcknowledged(
                            id, store.load(id).orElseThrow().ownerEpoch(), through, 128)
                    > 0) {}
    }

    private void quiet() throws Exception {
        until(
                () ->
                        empty(engine, 0, 0, 0)
                                && (durableEngine == null
                                        || empty(
                                                durableEngine,
                                                durable == null ? 0 : 2,
                                                durable == null ? 0 : durableNodes,
                                                durable == null ? 0 : durableAttempts)));
        check(
                engine.resourceStatistics().materializationGrants()
                        == engine.resourceStatistics().materializationReleases(),
                "Actor grants leaked");
        if (durableEngine != null)
            check(
                    durableEngine.resourceStatistics().materializationGrants()
                            == durableEngine.resourceStatistics().materializationReleases(),
                    "Durable actor grants leaked");
        journal.flush();
    }

    private static boolean empty(MerakEngine runtime, int waiting, int nodes, int attempts) {
        var resources = runtime.resourceStatistics();
        return runtime.activeJobCount() == waiting
                && runtime.runningTaskCount() == 0
                && runtime.queuedTaskCount() == 0
                && runtime.runningCompilationCount() == 0
                && runtime.queuedCompilationCount() == 0
                && resources.reservedNodeCells() == 0
                && resources.materializedNodeCells() == 0
                && resources.activeEventWaits() == waiting
                && runtime.asyncOperationStatistics().inFlight() == 0
                && runtime.storageStatistics().reserved() == 0
                && runtime.asyncStatistics().liveOperations() == 0
                && runtime.observationStatistics().callbacks().reserved() == 0
                && runtime.observationStatistics().completions().reserved() == waiting
                && resources.admittedNodes() == nodes
                && resources.retainedAttemptRecords() == attempts
                && resources.reservedRunCells() == waiting
                && resources.waitingRuns() == 0;
    }

    private Map<String, Long> histogram() throws Exception {
        var path = output.resolve("histogram-" + histograms++ + ".txt");
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                                Long.toString(ProcessHandle.current().pid()),
                                "GC.class_histogram")
                        .redirectErrorStream(true)
                        .redirectOutput(path.toFile())
                        .start();
        check(
                process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0,
                "Histogram failed");
        var counts = new LinkedHashMap<String, Long>();
        for (String name :
                List.of(
                        "futures",
                        "actor_cells",
                        "control_cells",
                        "executor_carriers",
                        "handles",
                        "metadata")) counts.put(name, 0L);
        var pattern = Pattern.compile("\\s*\\d+:\\s+(\\d+)\\s+\\d+\\s+(\\S+).*");
        for (var line : Files.readAllLines(path)) {
            var match = pattern.matcher(line);
            if (!match.matches()) continue;
            long count = Long.parseLong(match.group(1));
            String name = match.group(2);
            if (name.equals("java.util.concurrent.CompletableFuture")
                    || name.equals("java.util.concurrent.FutureTask")
                    || name.equals("merak.internal.CallbackFuture"))
                counts.merge("futures", count, Long::sum);
            if (name.equals("akka.actor.ActorCell")
                    || name.equals("akka.actor.UnstartedCell")
                    || name.equals("akka.actor.typed.internal.adapter.ActorAdapter"))
                counts.merge("actor_cells", count, Long::sum);
            if (name.equals("merak.runtime.control.ControlCells$Cell"))
                counts.merge("control_cells", count, Long::sum);
            if (name.equals("merak.runtime.executor.ExecutorBackend$BackendSystem$Carrier"))
                counts.merge("executor_carriers", count, Long::sum);
            if (name.equals("merak.internal.DefaultJobHandle"))
                counts.merge("handles", count, Long::sum);
            if (name.startsWith("merak.api.")
                    || name.startsWith("merak.graph.GraphPlan")
                    || name.startsWith("merak.internal.NodeSnapshotIndex"))
                counts.merge("metadata", count, Long::sum);
        }
        counts.put("heap_used", ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        return counts;
    }

    private void sample(String phase, boolean collect) throws Exception {
        quiet();
        var row = new LinkedHashMap<String, Object>();
        row.put("phase", phase);
        row.put("at", Instant.now().toString());
        row.put("runs", runs);
        row.put("cancellations", cancellations);
        row.put("recoveries", recoveries);
        // 证据保存普通JSON数据，避免采集器长持API快照而污染自己的metadata直方图。
        row.put("resources", JSON.convertValue(engine.resourceStatistics(), Map.class));
        row.put("runtime", JSON.convertValue(engine.runtimeStatistics(), Map.class));
        row.put(
                "durable_resources",
                durableEngine == null
                        ? null
                        : JSON.convertValue(durableEngine.resourceStatistics(), Map.class));
        if (collect) {
            var counts = histogram();
            row.put("histogram", counts);
            if (baseline == null) baseline = counts;
            else
                for (var bound :
                        Map.of(
                                        "heap_used",
                                        32L * 1048576,
                                        "futures",
                                        256L,
                                        "actor_cells",
                                        64L,
                                        "control_cells",
                                        64L,
                                        "executor_carriers",
                                        64L,
                                        "handles",
                                        16L,
                                        "metadata",
                                        1024L)
                                .entrySet())
                    check(
                            counts.get(bound.getKey())
                                    <= baseline.get(bound.getKey()) + bound.getValue(),
                            "Retained " + bound.getKey() + " exceeded fixed threshold");
        }
        row.put("process_rss_bytes", QualificationRuntime.residentBytes());
        samples.add(row);
        JSON.writerWithDefaultPrettyPrinter()
                .writeValue(output.resolve("progress.json").toFile(), report);
        System.out.println(
                phase
                        + " runs="
                        + runs
                        + " cancellations="
                        + cancellations
                        + " recoveries="
                        + recoveries);
    }

    private void cycle(int count) throws Exception {
        for (int i = 0; i < count; i++) {
            var mode = GraphEvolutionMode.values()[(int) (runs % 4)];
            graphRun(mode, runs % 8 >= 4);
        }
        sevenOperations();
        futureHold();
        queuedRevocation();
        stopRun(false);
        stopRun(true);
        cancelRun();
        recoverDurable();
        if (recoveries % 2 == 0) {
            var next =
                    GraphEvolutionMode.values()[
                            (durableMode.ordinal() + 1) % GraphEvolutionMode.values().length];
            finishDurablePair();
            startDurable(next);
        }
    }

    private void execute(long seconds, int shortRuns, int cancelledRuns) throws Exception {
        report.put(
                "requested",
                Map.of(
                        "seconds",
                        seconds,
                        "short_runs",
                        shortRuns,
                        "cancellations",
                        cancelledRuns));
        startDurable(GraphEvolutionMode.EXECUTE_SUBGRAPH);
        for (int index = 0; index < 8; index++) cycle(16);
        for (var mode : GraphEvolutionMode.values()) {
            graphRun(mode, false, 99);
            graphRun(mode, false, 999);
        }
        for (var mode : GraphEvolutionMode.values())
            for (int count : new int[] {1, 10, 100}) repeatedEvolution(mode, count);
        sample("baseline", true);
        long before = runs;
        for (int i = 0; i < shortRuns; i++)
            graphRun(GraphEvolutionMode.values()[i % 4], i % 8 >= 4);
        report.put("short_runs_measured", runs - before);
        sample("short-runs-finished", true);
        before = cancellations;
        for (int i = 0; i < cancelledRuns; i++) {
            cancelRun();
            if ((i + 1) % 100 == 0) sample("cancellation-batch-" + (i + 1), false);
        }
        report.put("cancellations_measured", cancellations - before);
        sample("cancellations-finished", true);
        long began = System.nanoTime(),
                end = began + TimeUnit.SECONDS.toNanos(seconds),
                next = began;
        int minute = 0;
        do {
            cycle(16);
            if (System.nanoTime() >= next) {
                sample("soak-minute-" + minute, minute % 5 == 0);
                minute++;
                next = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            }
        } while (System.nanoTime() < end);
        report.put("soak_elapsed_seconds", (System.nanoTime() - began) / 1e9);
        sample("soak-finished", true);
        finishDurablePair();
        sample("all-runs-settled", true);
        report.put(
                "acceptance_complete",
                seconds >= 3600 && shortRuns >= 10000 && cancelledRuns >= 2000);
        report.put("success", true);
    }

    @FunctionalInterface
    private interface MeasuredOperation {
        void run() throws Exception;
    }

    private void measure(
            String name,
            MeasuredOperation operation,
            int warmup,
            int count,
            List<Map<String, Object>> measurements)
            throws Exception {
        for (int index = 0; index < warmup; index++) operation.run();
        quiet();
        var cpu =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        long beforeCpu = cpu.getProcessCpuTime();
        var latency = new long[count];
        for (int index = 0; index < count; index++) {
            long before = System.nanoTime();
            operation.run();
            latency[index] = System.nanoTime() - before;
        }
        long processCpu = cpu.getProcessCpuTime() - beforeCpu;
        var sorted = latency.clone();
        Arrays.sort(sorted);
        var row = new LinkedHashMap<String, Object>();
        row.put("fixture", name);
        row.put("latency_ns", latency);
        row.put("process_cpu_ns", processCpu);
        for (int percentile : new int[] {50, 95, 99})
            row.put(
                    "p" + percentile + "_ns",
                    sorted[(int) ((sorted.length - 1) * percentile / 100.0)]);
        row.put("runs_per_second", count * 1e9 / Arrays.stream(latency).sum());
        measurements.add(row);
        sample("benchmark-" + name, true);
    }

    private void benchmark(int warmup, int count) throws Exception {
        report.put("requested", Map.of("warmup", warmup, "runs", count));
        report.put("mode", "benchmark");
        report.put(
                "measurement_limits",
                List.of(
                        "Each latency includes producing and executing its actual runtime plan",
                        "Process CPU includes all JVM threads; samples are never filtered",
                        "Fixed resource thresholds are qualification gates; local latency is not a production capacity promise"));
        var measurements = new ArrayList<Map<String, Object>>();
        report.put("measurements", measurements);
        startDurable(GraphEvolutionMode.EXECUTE_SUBGRAPH);
        for (int index = 0; index < 8; index++) {
            recoverDurable();
            if (recoveries % 2 == 0) {
                var next =
                        GraphEvolutionMode.values()[
                                (durableMode.ordinal() + 1) % GraphEvolutionMode.values().length];
                finishDurablePair();
                startDurable(next);
            }
        }
        sample("benchmark-baseline", true);
        for (var mode : GraphEvolutionMode.values()) {
            for (int repeated : new int[] {1, 10, 100})
                measure(
                        "repeated." + mode.name() + "." + repeated,
                        () -> repeatedEvolution(mode, repeated),
                        warmup,
                        count,
                        measurements);
            for (int size : new int[] {99, 999})
                measure(
                        "nodes." + mode.name() + "." + (size + 1),
                        () -> graphRun(mode, false, size),
                        warmup,
                        count,
                        measurements);
        }
        measure("patch.seven-operations", this::sevenOperations, warmup, count, measurements);
        measure("patch.future-held", this::futureHold, warmup, count, measurements);
        measure("patch.queued-revocation", this::queuedRevocation, warmup, count, measurements);
        measure("patch.stop.conflict", () -> stopRun(true), warmup, count, measurements);
        for (var mode : GraphEvolutionMode.values()) {
            if (mode != durableMode) {
                finishDurablePair();
                startDurable(mode);
            }
            measure(
                    "recovery.two-active-runs." + mode.name(),
                    this::recoverDurable,
                    warmup,
                    count,
                    measurements);
        }
        report.put("acceptance_complete", false);
        report.put("success", true);
    }

    private void finish() throws Exception {
        try {
            workers.resumeDispatch();
            if (durableEngine != null) durableEngine.close();
            engine.close();
            workers.shutdown();
            check(
                    workers.awaitTermination(15, TimeUnit.SECONDS),
                    "Borrowed worker executor did not close");
            store.close();
            databaseConnection.close();
        } finally {
            QualificationRuntime.closeDiagnostics();
            journal.close();
            until(
                    () ->
                            Thread.getAllStackTraces().keySet().stream()
                                    .noneMatch(
                                            thread ->
                                                    thread.isAlive()
                                                            && thread.getName()
                                                                    .startsWith("merak-")));
            report.put("closed_merak_threads", 0);
            report.put("total_runs", runs);
            report.put("total_cancellations", cancellations);
            report.put("total_recoveries", recoveries);
            report.put("retired_durable_pairs", retiredPairs);
            report.put("durable_graph_versions", graphs.versions().size());
            report.put("finished_at", Instant.now().toString());
            JSON.writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }

    public static void main(String[] args) throws Exception {
        var qualification = new EvolutionQualification(Path.of(args[0]));
        try {
            if (args[1].equals("benchmark"))
                qualification.benchmark(Integer.parseInt(args[2]), Integer.parseInt(args[3]));
            else
                qualification.execute(
                        Long.parseLong(args[1]),
                        Integer.parseInt(args[2]),
                        Integer.parseInt(args[3]));
        } catch (Exception | Error failure) {
            qualification.report.put("error", failure.toString());
            throw failure;
        } finally {
            qualification.finish();
        }
    }
}
