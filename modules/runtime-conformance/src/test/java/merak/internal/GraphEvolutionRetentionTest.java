package merak.internal;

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
import javax.sql.DataSource;
import java.io.*;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 真实运行产生的冻结图正文归档与有界退休；维护事务前后由独立JVM强杀。 */
@Timeout(45)
public class GraphEvolutionRetentionTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(32).build();
    private static final TaskReference LEAF = new TaskReference("retention.leaf", "1");
    private static final TaskReference EXPOSED = new TaskReference("retention.tool", "1"),
            TOOL = new TaskReference("host.retention.read", "1");
    private static final String OPERATION = "retention.plan", SESSION = "merak.agent.session.v1";

    private static String url(Path path) {
        return "jdbc:h2:file:"
                + path.resolve("run")
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static JdbcDataSource source(Path path) {
        var source = new JdbcDataSource();
        source.setURL(url(path));
        return source;
    }

    private static JdbcRunStore open(DataSource source) {
        var store = new JdbcRunStore(source);
        store.initialize();
        return store;
    }

    private static Values owner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            AtomicInteger plans,
            AtomicInteger factories,
            AtomicInteger leaves,
            AtomicInteger models,
            AtomicInteger old,
            AtomicInteger sdk) {
        List<Integer> counts() {
            return List.of(
                    plans.get(), factories.get(), leaves.get(), models.get(), old.get(), sdk.get());
        }
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, boolean agent, int count) {
        var nodes = new ArrayList<Object>();
        var patch = GraphPatch.builder();
        for (int i = 0; i < count; i++) {
            String id =
                    !agent && mode == GraphEvolutionMode.PATCH_SCOPE && i == 0 ? "future" : "g" + i;
            String prior =
                    !agent && mode == GraphEvolutionMode.PATCH_SCOPE && i == 1
                            ? "future"
                            : "g" + (i - 1);
            List<String> dependencies =
                    i == 0
                            ? mode == GraphEvolutionMode.PATCH_SCOPE
                                    ? List.of(agent ? "execute" : "planner")
                                    : List.of()
                            : List.of(prior);
            if (agent) {
                var tool =
                        Values.copyOf(
                                Map.of(
                                        "id",
                                        "sdk" + i,
                                        "dependsOn",
                                        dependencies,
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
                                                                Map.of("ordinal", i))))));
                nodes.add(tool.asMap());
                patch.addNode(tool);
                dependencies = List.of("sdk" + i);
            }
            var node =
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    id,
                                    "dependsOn",
                                    dependencies,
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    LEAF.type(),
                                                    "version",
                                                    LEAF.version(),
                                                    "config",
                                                    Map.of(
                                                            "ordinal",
                                                            i,
                                                            "last",
                                                            i == count - 1)))));
            nodes.add(node.asMap());
            if (!agent && i == 0) patch.replaceNode(node);
            else patch.addNode(node);
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            if (!agent) patch.addEdge("g" + (count - 1), "done");
            return GraphEvolutionRequest.patch(OPERATION, 0, patch.build());
        }
        return new GraphEvolutionRequest(
                OPERATION,
                mode,
                0,
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes))),
                Values.of("count", count),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    private static Fixture fixture(GraphEvolutionMode mode, boolean agent) {
        var plans = new AtomicInteger();
        var factories = new AtomicInteger();
        var leaves = new AtomicInteger();
        var models = new AtomicInteger();
        var old = new AtomicInteger();
        var sdk = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(LEAF),
                                (ResumableTaskFactory)
                                        configuration -> {
                                            factories.incrementAndGet();
                                            return context -> {
                                                leaves.incrementAndGet();
                                                context.setOutput(
                                                        "ordinal",
                                                        configuration.require(
                                                                "ordinal", Integer.class));
                                                context.setResult("answer", 42);
                                                if (configuration.require("last", Boolean.class))
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "retention.finish",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(25),
                                                                    1024));
                                            };
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(LEAF)
                        .modes(Set.of(mode))
                        .effects(
                                Set.of(TaskDescriptor.Effect.PURE, TaskDescriptor.Effect.READ_ONLY))
                        .build();
        ActorAgentGraph graph;
        AgentDefinition definition = null;
        if (agent) {
            var descriptor =
                    new ToolDescriptor(
                            TOOL,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.RECONCILE,
                            Duration.ofSeconds(5),
                            "retention.read",
                            1,
                            2,
                            Set.of("read"),
                            false,
                            merak.agent.CancellationCapability.REQUEST_ONLY);
            ReconcilingToolClient client =
                    new ReconcilingToolClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("retention.tool.query", "1");
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<Values>> reconcile(
                                ToolCall call, AgentCallContext context) {
                            throw new AssertionError("Maintenance cannot query a tool");
                        }

                        @Override
                        public CompletionStage<Values> invoke(
                                ToolCall call, AgentCallContext context) {
                            assertEquals(
                                    sdk.getAndIncrement(),
                                    call.arguments().require("ordinal", Integer.class));
                            return CompletableFuture.completedStage(Values.of("sdkAnswer", 42));
                        }
                    };
            ReconcilingModelClient model =
                    new ReconcilingModelClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("retention.model.query", "1");
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                                ModelRequest request, AgentCallContext context) {
                            throw new AssertionError("Maintenance cannot query a model");
                        }

                        @Override
                        public CompletionStage<ModelResponse> complete(
                                ModelRequest request, AgentCallContext context) {
                            AgentAction action;
                            if (models.incrementAndGet() == 1) {
                                plans.incrementAndGet();
                                action = new AgentAction.EvolveGraph(plan(mode, true, 3));
                            } else {
                                var feedback =
                                        request.context().stream()
                                                .filter(
                                                        message ->
                                                                message.source()
                                                                                == AgentMessage
                                                                                        .Source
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
                                assertEquals(mode.name(), feedback.require("mode", String.class));
                                action = new AgentAction.Finish(Values.of("answer", 42));
                            }
                            return CompletableFuture.completedStage(
                                    new ModelResponse(action, new ModelResponse.Usage(2, 3, 0)));
                        }
                    };
            definition =
                    new AgentDefinition(
                                    new TaskReference("retention.model", "1"),
                                    model,
                                    Values.empty(),
                                    "rules",
                                    new ToolRegistry().register(descriptor, client),
                                    Set.of(TOOL),
                                    Set.of("read"),
                                    ConfigurationSchema.anyObject(),
                                    AgentLimits.defaults(),
                                    merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                    java.util.Optional.empty())
                            .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
            graph = AgentJobs.graph(definition);
        } else {
            var planner = new TaskReference("retention.planner", "1");
            var done = new TaskReference("retention.done", "1");
            tasks.registerVersion(
                    pure(planner),
                    (ResumableTaskFactory)
                            ignored ->
                                    context -> {
                                        plans.incrementAndGet();
                                        context.requestGraphEvolution(
                                                plan(
                                                        mode,
                                                        false,
                                                        context.parameters()
                                                                .require("count", Integer.class)));
                                    });
            tasks.registerVersion(
                    pure(done),
                    (ResumableTaskFactory) ignored -> context -> context.setResult("answer", 42));
            var builder =
                    ActorAgentGraph.builder()
                            .evolvingNode(
                                    "planner",
                                    List.of(),
                                    policy,
                                    tasks.bind(planner, Values.empty()));
            if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                var retired = new TaskReference("retention.old", "1");
                tasks.registerVersion(
                        pure(retired),
                        (ResumableTaskFactory) ignored -> context -> old.incrementAndGet());
                builder.node("future", List.of("planner"), tasks.bind(retired, Values.empty()));
            }
            if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                builder.node(
                        "done",
                        List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                        tasks.bind(done, Values.empty()));
            graph = builder.build();
        }
        var graphs = new GraphRegistry();
        var published = graphs.publish("retention", "1", "handlers.1", graph, null);
        var job =
                agent
                        ? AgentJobs.job(
                                "retention", published, AgentInput.goal("generate then inspect"))
                        : MerakJob.of("retention", published.graph())
                                .withParameters(Values.of("count", 3));
        return new Fixture(
                graphs,
                job.withTimeout(Duration.ofSeconds(35)),
                plans,
                factories,
                leaves,
                models,
                old,
                sdk);
    }

    private record Completed(
            Fixture fixture,
            StoredRun run,
            RunArchive archive,
            WaitEvent signal,
            JobHandle handle) {}

    private Completed execute(GraphEvolutionMode mode, boolean agent) throws Exception {
        var fixture = fixture(mode, agent);
        var data = source(directory);
        try (var database = data.getConnection();
                var store = open(data);
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle =
                    engine.submitDurable(fixture.job())
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            var completion = handle.completion().toCompletableFuture();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(8),
                    () -> {
                        while (handle.waitSnapshots().values().stream()
                                        .noneMatch(
                                                wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                                && !completion.isDone()) Thread.sleep(1);
                    });
            assertFalse(completion.isDone(), () -> String.valueOf(completion.join().cause()));
            var waiting = store.load(handle.id()).orElseThrow();
            assertFalse(waiting.state().terminal());
            assertTrue(
                    store.prepareArchive(handle.id(), waiting.revision(), waiting.ownerEpoch())
                            .isEmpty());
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst()
                            .orElseThrow();
            var signal = wait.event(UUID.randomUUID(), Values.empty());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(signal).toCompletableFuture().get(8, TimeUnit.SECONDS).status());
            var result = completion.get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            if (agent) {
                var output = AgentResult.from(result.result());
                assertEquals(42, output.output().require("answer", Integer.class));
                assertEquals(2, output.usage().modelCalls());
                assertEquals(BigInteger.TEN, output.usage().spentTokens());
                assertEquals(BigInteger.ZERO, output.usage().reservedTokens());
                assertTrue(output.usage().sealed());
                assertEquals(3, output.usage().toolCalls());
                assertEquals(BigInteger.valueOf(6), output.usage().spentEstimatedCostMicros());
            } else assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(List.of(1, 3, 3, agent ? 2 : 0, 0, agent ? 3 : 0), fixture.counts());
            var usage = handle.graphEvolutionUsage().orElseThrow();
            assertEquals(1, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            assertEquals(1, handle.graphEvolutions(8, 65536).operations().size());
            assertEquals(
                    GraphEvolutionSnapshot.Phase.COMPLETED,
                    handle.graphEvolutions(8, 65536).operations().get(0).phase());
            var terminal = store.load(handle.id()).orElseThrow();
            assertEquals(RunState.SUCCEEDED, terminal.state());
            assertEquals(fixture.job().graphReference().orElseThrow(), terminal.graph());
            assertTrue(store.hasReceived(handle.id(), signal.eventId()));
            assertTrue(
                    store.prepareArchive(handle.id(), terminal.revision(), terminal.ownerEpoch())
                            .isEmpty());
            long sequence = 0;
            List<StoredEvent> page;
            do {
                page = store.pendingEvents(handle.id(), sequence, 3);
                for (var event : page) {
                    assertEquals(sequence + 1, event.sequence());
                    sequence = event.sequence();
                    assertTrue(
                            store.acknowledge(handle.id(), terminal.ownerEpoch(), event.eventId()));
                }
            } while (page.size() == 3);
            assertEquals(
                    CheckpointValues.number(
                            CheckpointValues.object(
                                    CheckpointValues.get(owner(terminal), "journal")),
                            "sequence"),
                    sequence);
            assertTrue(
                    store.prepareArchive(
                                    handle.id(), terminal.revision() - 1, terminal.ownerEpoch())
                            .isEmpty());
            assertTrue(
                    store.prepareArchive(
                                    handle.id(), terminal.revision(), terminal.ownerEpoch() + 1)
                            .isEmpty());
            var archive =
                    store.prepareArchive(handle.id(), terminal.revision(), terminal.ownerEpoch())
                            .orElseThrow();
            assertEquals(sequence, archive.lastSequence());
            Files.write(
                    directory.resolve("archive.zip"),
                    archive.encoded(),
                    StandardOpenOption.CREATE_NEW);
            verifyArchive(archive, terminal, mode, agent);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(8),
                    () -> {
                        while (engine.activeJobCount() != 0
                                || engine.resourceStatistics().admittedNodes() != 0
                                || engine.resourceStatistics().reservedNodeCells() != 0
                                || engine.resourceStatistics().activeEventWaits() != 0)
                            Thread.sleep(1);
                    });
            return new Completed(fixture, terminal, archive, signal, handle);
        }
    }

    private static void verifyArchive(
            RunArchive expected, StoredRun terminal, GraphEvolutionMode mode, boolean agent) {
        var read =
                RunArchive.read(
                        expected.encoded(),
                        expected.receipt().archiveSha256(),
                        StoreLimits.defaults().maxCheckpointBytes());
        assertEquals(terminal, read.run());
        assertEquals(expected.receipt(), read.receipt());
        assertEquals(expected.touchedAt(), read.touchedAt());
        var body = owner(read.run());
        var evolution = CheckpointValues.object(CheckpointValues.get(body, "evolution"));
        var operations = CheckpointValues.object(CheckpointValues.get(evolution, "operations"));
        var rows = CheckpointValues.list(operations, "operations");
        assertEquals(1, rows.size());
        var operation = CheckpointValues.object(rows.get(0));
        var request = EvolutionRequestCheckpoint.decode(CheckpointValues.get(operation, "request"));
        var original = plan(mode, agent, 3);
        if (agent)
            original =
                    original.withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        assertEquals(original.proposalHash(), request.proposalHash());
        assertEquals(original.contentHash(), request.contentHash());
        assertEquals("COMPLETED", CheckpointValues.text(operation, "state"));
        assertTrue(CheckpointValues.flag(operation, "accepted"));
        var admission =
                CheckpointValues.object(CheckpointValues.list(operation, "admission").get(0));
        var manifest =
                GraphBindingManifest.fromValues(
                        CheckpointValues.object(CheckpointValues.get(admission, "manifest")));
        assertEquals(request.contentHash(), manifest.documentHash());
        assertEquals(CheckpointValues.text(operation, "policyHash"), manifest.policyHash());
        var receipt =
                GraphEvolutionResult.from(
                        CheckpointValues.object(
                                CheckpointValues.list(operation, "receipt").get(0)));
        assertEquals(OPERATION, receipt.operationId());
        assertTrue(receipt.succeeded());
        assertEquals(mode, receipt.mode());
        var scopes =
                CheckpointValues.list(
                        CheckpointValues.object(CheckpointValues.get(body, "scopeHistory")),
                        "scopes");
        assertEquals(
                (agent ? 7 : 1) + (mode == GraphEvolutionMode.PATCH_SCOPE ? 0 : 1), scopes.size());
        for (var raw : scopes) {
            var scope = CheckpointValues.object(raw);
            assertTrue(CheckpointValues.text(scope, "initialHash").matches("[a-f0-9]{64}"));
            assertTrue(CheckpointValues.text(scope, "effectiveHash").matches("[a-f0-9]{64}"));
            var topology =
                    TopologyCheckpoint.decode(
                            CheckpointValues.object(CheckpointValues.get(scope, "topology")));
            assertFalse(topology.active().isEmpty());
            var origin = CheckpointValues.object(CheckpointValues.get(scope, "origin"));
            if (mode == GraphEvolutionMode.PATCH_SCOPE
                    && CheckpointValues.text(origin, "path")
                            .equals(CheckpointValues.text(operation, "scope"))) {
                assertEquals(1, topology.revision());
                assertEquals(agent ? 0 : 2, topology.retired().size());
                if (!agent) {
                    assertEquals(1, topology.active().get("future").generation());
                    assertEquals(1, topology.active().get("done").generation());
                }
            } else assertEquals(0, topology.revision());
        }
        var resources = CheckpointValues.object(CheckpointValues.get(body, "resources"));
        var usage =
                EvolutionBudget.restore(
                                CheckpointValues.object(
                                        CheckpointValues.get(resources, "evolution")))
                        .snapshot(terminal.runId(), 0, 0, 0, false);
        assertEquals(1, usage.proposedOperations());
        assertEquals(1, usage.appliedOperations());
        assertTrue(usage.generatedNodes() >= 3);
        var effects =
                AttemptEffectCheckpoint.decode(
                        CheckpointValues.object(CheckpointValues.get(body, "effectHistory")),
                        CONFIG.maxRetainedAttemptRecords());
        assertFalse(effects.entries().isEmpty());
        assertTrue(
                effects.entries().keySet().stream()
                        .allMatch(attempt -> attempt.node().runId().equals(terminal.runId())));
        if (agent) {
            var states = CheckpointValues.object(CheckpointValues.get(body, "taskStates"));
            var session =
                    CheckpointValues.object(
                            CheckpointValues.get(
                                    CheckpointValues.object(CheckpointValues.get(states, SESSION)),
                                    "data"));
            assertEquals(
                    1,
                    CheckpointValues.object(CheckpointValues.get(session, "planFeedback")).size());
            assertEquals(5, CheckpointValues.list(session, "operations").size());
        }
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(mode -> Stream.of(false, true).map(agent -> Arguments.of(mode, agent)));
    }

    private static Stream<Arguments> crashCases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(false, true)
                                        .flatMap(
                                                agent ->
                                                        Stream.of("prepare", "begin", "finish")
                                                                .flatMap(
                                                                        action ->
                                                                                Stream.of(
                                                                                                "before",
                                                                                                "after")
                                                                                        .map(
                                                                                                boundary ->
                                                                                                        Arguments
                                                                                                                .of(
                                                                                                                        mode,
                                                                                                                        agent,
                                                                                                                        action,
                                                                                                                        boundary)))));
    }

    private static long count(JdbcDataSource source, String table) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static String phase(JdbcDataSource source) throws SQLException {
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT phase FROM merak_lifecycle")) {
            assertTrue(rows.next());
            var phase = rows.getString(1);
            assertFalse(rows.next());
            return phase;
        }
    }

    private static StoredRun revision(StoredRun run, long revision) {
        return new StoredRun(
                run.runId(),
                revision,
                run.ownerEpoch(),
                run.graph(),
                run.codec(),
                run.createdAt(),
                run.deadline(),
                run.state(),
                run.suspended(),
                run.checkpoint());
    }

    private static void rejectOldWrites(JdbcRunStore store, Completed completed) {
        var run = completed.run();
        var late = revision(run, run.revision() + 1);
        var event =
                new StoredEvent(
                        UUID.randomUUID(),
                        run.runId(),
                        completed.archive().lastSequence() + 1,
                        late.revision(),
                        "LATE",
                        Values.empty());
        assertTrue(store.claim(run.runId(), run.revision(), run.ownerEpoch()).isEmpty());
        assertEquals(
                RunStore.WriteResult.CONFLICT,
                store.commit(
                        new StoreCommit(
                                run.revision(),
                                late,
                                List.of(event),
                                Set.of(completed.signal().eventId()))));
        var reconciliation =
                new StateReconciliation(
                        new StoreCommit(run.revision(), late, List.of(event), Set.of()),
                        SESSION,
                        1);
        if (store.isRetired(run.runId()))
            assertEquals(RunStore.WriteResult.CONFLICT, store.reconcile(reconciliation));
        else assertThrows(IllegalArgumentException.class, () -> store.reconcile(reconciliation));
        assertFalse(store.create(revision(run, 0)));
        assertEquals(
                RunStore.WriteResult.CONFLICT,
                store.commit(
                        StoreCommit.initial(
                                revision(run, 0),
                                List.of(),
                                Set.of(completed.signal().eventId()))));
    }

    private void finish(
            JdbcRunStore store,
            JdbcDataSource data,
            Completed completed,
            GraphEvolutionMode mode,
            boolean agent,
            int pageSize)
            throws Exception {
        var receipt = completed.archive().receipt();
        int pages = 0;
        RunRetirement step;
        do {
            long before = count(data, "merak_outbox") + count(data, "merak_received");
            step = store.retire(receipt, Instant.now().plusSeconds(1), pageSize);
            pages++;
            long after = count(data, "merak_outbox") + count(data, "merak_received");
            assertEquals(before - after, step.removedEntries());
            assertTrue(step.removedEntries() <= pageSize);
            assertTrue(store.isRetired(receipt.runId()));
            if (pages == 1 || step.status() == RunRetirement.Status.PURGED)
                rejectOldWrites(store, completed);
            assertTrue(pages < 1024);
        } while (step.status() == RunRetirement.Status.IN_PROGRESS);
        assertEquals(RunRetirement.Status.PURGED, step.status());
        assertEquals("PURGED", phase(data));
        assertTrue(store.load(receipt.runId()).isEmpty());
        assertTrue(store.scanRuns(Optional.empty(), 8).isEmpty());
        assertEquals(0, count(data, "merak_run"));
        assertEquals(0, count(data, "merak_outbox"));
        assertEquals(0, count(data, "merak_received"));
        assertEquals(1, count(data, "merak_lifecycle"));
        assertEquals(
                new RunRetirement(RunRetirement.Status.PURGED, 0),
                store.retire(receipt, Instant.now(), 1));
        var signal = completed.signal();
        assertEquals(
                EventReceipt.Status.DUPLICATE,
                completed
                        .handle()
                        .signal(signal)
                        .toCompletableFuture()
                        .get(8, TimeUnit.SECONDS)
                        .status());
        var lateSignal =
                new WaitEvent(
                        UUID.randomUUID(),
                        signal.waitId(),
                        signal.attempt(),
                        signal.key(),
                        signal.expiresAt(),
                        signal.payload());
        assertEquals(
                EventReceipt.Status.TERMINAL,
                completed
                        .handle()
                        .signal(lateSignal)
                        .toCompletableFuture()
                        .get(8, TimeUnit.SECONDS)
                        .status());
        assertTrue(store.load(receipt.runId()).isEmpty());
        try (var engine =
                MerakEngine.createAndStart(
                        CONFIG.toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(
                                        DurabilityOptions.using(
                                                store, completed.fixture().graphs()))
                                .build())) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.resume(receipt.runId())
                                            .toCompletableFuture()
                                            .get(8, TimeUnit.SECONDS));
            assertEquals(
                    DurabilityException.Reason.MISSING_RUN,
                    assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
        }
        verifyArchive(
                RunArchive.read(
                        Files.readAllBytes(directory.resolve("archive.zip")),
                        receipt.archiveSha256(),
                        StoreLimits.defaults().maxCheckpointBytes()),
                completed.run(),
                mode,
                agent);
        assertEquals(
                List.of(1, 3, 3, agent ? 2 : 0, 0, agent ? 3 : 0), completed.fixture().counts());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void generatedBodyAndAgentSessionRoundTripAndRetireWithoutResurrection(
            GraphEvolutionMode mode, boolean agent) throws Exception {
        var completed = execute(mode, agent);
        var data = source(directory);
        try (var database = data.getConnection();
                var store = open(data)) {
            var receipt = completed.archive().receipt();
            assertEquals("ACTIVE", phase(data));
            rejectOldWrites(store, completed);
            assertEquals(
                    RunRetirement.Status.NOT_ELIGIBLE,
                    store.retire(receipt, completed.archive().touchedAt().minusMillis(1), 1)
                            .status());
            var wrong =
                    new RunArchiveReceipt(
                            receipt.runId(),
                            receipt.revision(),
                            receipt.ownerEpoch(),
                            receipt.lastSequence(),
                            receipt.payloadSha256(),
                            "0".repeat(64));
            assertEquals(
                    RunRetirement.Status.CONFLICT,
                    store.retire(wrong, Instant.now().plusSeconds(1), 1).status());
            assertEquals("ACTIVE", phase(data));
            finish(store, data, completed, mode, agent, 1);
        }
        try (var database = data.getConnection();
                var reopened = open(data)) {
            assertTrue(reopened.isRetired(completed.run().runId()));
            rejectOldWrites(reopened, completed);
        }
        System.out.println(
                "EVOLUTION_RETENTION mode="
                        + mode
                        + " agent="
                        + agent
                        + " run="
                        + completed.run().runId()
                        + " archive="
                        + completed.archive().receipt().archiveSha256());
    }

    @ParameterizedTest
    @MethodSource("crashCases")
    void generatedArchivesSurviveKilledMaintenanceTransactions(
            GraphEvolutionMode mode, boolean agent, String action, String boundary)
            throws Exception {
        var completed = execute(mode, agent);
        var data = source(directory);
        long beforeEvents, beforeReceipts;
        try (var database = data.getConnection();
                var store = open(data)) {
            if (action.equals("finish")) {
                long remaining;
                while ((remaining = count(data, "merak_outbox") + count(data, "merak_received"))
                        > 1) {
                    int pageSize = (int) Math.min(3, remaining - 1);
                    var step =
                            store.retire(
                                    completed.archive().receipt(),
                                    Instant.now().plusSeconds(1),
                                    pageSize);
                    assertEquals(RunRetirement.Status.IN_PROGRESS, step.status());
                    assertTrue(step.removedEntries() <= pageSize);
                }
                assertEquals("RETIRING", phase(data));
            }
            beforeEvents = count(data, "merak_outbox");
            beforeReceipts = count(data, "merak_received");
        }
        var nonce = UUID.randomUUID().toString();
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString(),
                                action,
                                boundary,
                                completed.archive().receipt().archiveSha256(),
                                nonce)
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var marker = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(marker) && process.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(marker),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var mark = Files.readAllLines(marker);
            assertEquals(nonce, mark.get(0));
            assertEquals(process.pid(), Long.parseLong(mark.get(1)));
            assertEquals(process.info().startInstant().orElseThrow().toString(), mark.get(2));
            assertEquals(action + "/" + boundary, mark.get(3));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            assertFalse(process.isAlive());
            try (var database = data.getConnection();
                    var store = open(data)) {
                boolean after = boundary.equals("after");
                assertEquals(
                        action.equals("prepare") || action.equals("begin") && !after
                                ? "ACTIVE"
                                : action.equals("finish") && after ? "PURGED" : "RETIRING",
                        phase(data));
                assertEquals(
                        beforeEvents - (after && action.equals("begin") ? 1 : 0),
                        count(data, "merak_outbox"));
                assertEquals(
                        beforeReceipts - (after && action.equals("finish") ? 1 : 0),
                        count(data, "merak_received"));
                if (action.equals("finish") && after)
                    assertTrue(store.load(completed.run().runId()).isEmpty());
                else
                    assertEquals(
                            completed.run(), store.load(completed.run().runId()).orElseThrow());
                finish(store, data, completed, mode, agent, 3);
            }
            System.out.println(
                    "EVOLUTION_RETENTION_CRASH mode="
                            + mode
                            + " agent="
                            + agent
                            + " boundary="
                            + action
                            + "/"
                            + boundary
                            + " run="
                            + completed.run().runId()
                            + " pid="
                            + mark.get(1)
                            + " started="
                            + mark.get(2)
                            + " nonce="
                            + nonce);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var source = source(directory);
        var armed = new AtomicBoolean();
        String action = args[1], boundary = args[2];
        var gated =
                (DataSource)
                        Proxy.newProxyInstance(
                                GraphEvolutionRetentionTest.class.getClassLoader(),
                                new Class<?>[] {DataSource.class},
                                (proxy, method, arguments) -> {
                                    Object result = invoke(source, method, arguments);
                                    if (!(result instanceof Connection connection)) return result;
                                    return Proxy.newProxyInstance(
                                            GraphEvolutionRetentionTest.class.getClassLoader(),
                                            new Class<?>[] {Connection.class},
                                            (unused, operation, values) -> {
                                                if (armed.get()
                                                        && operation.getName().equals("commit")) {
                                                    if (boundary.equals("after"))
                                                        invoke(connection, operation, values);
                                                    var process = ProcessHandle.current();
                                                    Files.write(
                                                            directory.resolve("boundary.tmp"),
                                                            List.of(
                                                                    args[4],
                                                                    Long.toString(process.pid()),
                                                                    process.info()
                                                                            .startInstant()
                                                                            .orElseThrow()
                                                                            .toString(),
                                                                    action + "/" + boundary));
                                                    Files.move(
                                                            directory.resolve("boundary.tmp"),
                                                            directory.resolve("boundary"),
                                                            StandardCopyOption.ATOMIC_MOVE);
                                                    new CountDownLatch(1).await();
                                                }
                                                return invoke(connection, operation, values);
                                            });
                                });
        try (var database = source.getConnection();
                var store = open(gated)) {
            var archive =
                    RunArchive.read(
                            Files.readAllBytes(directory.resolve("archive.zip")),
                            args[3],
                            StoreLimits.defaults().maxCheckpointBytes());
            var receipt = archive.receipt();
            armed.set(true);
            if (action.equals("prepare"))
                store.prepareArchive(receipt.runId(), receipt.revision(), receipt.ownerEpoch());
            else store.retire(receipt, Instant.now().plusSeconds(1), 1);
        }
    }

    private static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
