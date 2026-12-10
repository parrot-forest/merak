package example;

import merak.*;
import merak.agent.*;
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
class DurableEvolutionBudgetConsumerTest {
    @TempDir Path directory;
    private static final TaskReference UNIT = new TaskReference("consumer.budget.unit", "1");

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

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, int number) {
        var nodes = new ArrayList<Values>();
        for (int index = 0; index < 2; index++)
            nodes.add(
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    "unit." + index,
                                    "dependsOn",
                                    index == 1
                                            ? List.of("unit.0")
                                            : mode == GraphEvolutionMode.PATCH_SCOPE
                                                    ? List.of("execute")
                                                    : List.of(),
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    UNIT.type(),
                                                    "version",
                                                    UNIT.version(),
                                                    "config",
                                                    Map.of(
                                                            "gate",
                                                            index == 0,
                                                            "padding",
                                                            "x".repeat(4096)))))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            return GraphEvolutionRequest.patch("plan." + number, 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "plan." + number,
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

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of("nodes", "edges", "bytes", "operations")
                                        .map(dimension -> Arguments.of(mode, dimension)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarCannotRefreshCumulativeGraphLimitsByTakingOverBeforeTheNextModelPlan(
            GraphEvolutionMode mode, String dimension) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var calls = new AtomicInteger();
        var models = new AtomicInteger();
        var queries = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        configuration ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.setOutput("answer", 42);
                                                    context.setResult("answer", 42);
                                                    if (configuration.require(
                                                            "gate", Boolean.class))
                                                        context.requestEventWait(
                                                                new WaitRequest(
                                                                        "continue",
                                                                        Values.empty(),
                                                                        ConfigurationSchema
                                                                                .anyObject(),
                                                                        Duration.ofSeconds(30),
                                                                        1024));
                                                });
        var first = plan(mode, 1);
        var second = plan(mode, 2);
        int bytes = first.documentBytes();
        assertEquals(bytes, second.documentBytes());
        int edges = mode == GraphEvolutionMode.PATCH_SCOPE ? 2 : 1;
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxNodesPerProposal(2)
                        .maxEdgesPerProposal(edges)
                        .maxDocumentBytes(bytes)
                        .maxTotalDocumentBytes(
                                dimension.equals("bytes") ? 2 * bytes - 1 : 2 * bytes)
                        .maxTotalNodes(dimension.equals("nodes") ? 2 : 4)
                        .maxTotalEdges(dimension.equals("edges") ? edges : 2 * edges)
                        .maxOperationsPerRun(dimension.equals("operations") ? 1 : 2)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.budget.handlers")
                        .allowTask(UNIT)
                        .modes(Set.of(mode))
                        .limits(limits)
                        .build();
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.budget.model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError(
                                "The committed model plan must not be queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        assertTrue(turn <= 2);
                        assertEquals(turn, request.usage().modelCalls());
                        if (turn == 2) {
                            assertEquals(2, calls.get());
                            assertEquals(2, request.usage().spentTokens().intValueExact());
                            assertTrue(
                                    request.context().stream()
                                            .anyMatch(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("status")
                                                                            .equals(
                                                                                    Optional.of(
                                                                                            "COMPLETED"))));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.EvolveGraph(turn == 1 ? first : second),
                                        new ModelResponse.Usage(1, 1, 0)));
                    }
                };
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.budget.model", "1"),
                                model,
                                Values.empty(),
                                "two plans share one budget",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.budget.agent",
                        "1",
                        "consumer.budget.handlers",
                        AgentJobs.graph(definition),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:" + directory.resolve("budget").toAbsolutePath() + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot original;
            GraphEvolutionUsage usage;
            Optional<java.time.Instant> deadline;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        AgentJobs.job(
                                                "consumer.budget",
                                                graph,
                                                AgentInput.goal("plan twice"))));
                id = handle.id();
                original = waiting(handle);
                usage = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, usage.appliedOperations());
                assertEquals(2, usage.generatedNodes());
                assertEquals(edges, usage.generatedEdges());
                assertEquals(bytes, usage.documentBytes());
                assertEquals(1, calls.get());
                assertEquals(1, models.get());
                deadline = store.load(id).orElseThrow().deadline();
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
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.expiresAt(), wait.expiresAt());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(takeover + 2, wait.attempt().ownerEpoch());
                    assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    assertEquals(1, calls.get());
                    assertEquals(1, models.get());
                    assertEquals(0, queries.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (takeover == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isFailed());
                        assertEquals(
                                GraphEvolutionException.Reason.LIMIT,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                        var end = handle.graphEvolutionUsage().orElseThrow();
                        boolean early = dimension.equals("bytes") || dimension.equals("operations");
                        assertEquals(early ? 1 : 2, end.proposedOperations());
                        assertEquals(end.proposedOperations(), end.validationAttempts());
                        assertEquals(1, end.appliedOperations());
                        assertEquals(2, end.generatedNodes());
                        assertEquals(edges, end.generatedEdges());
                        assertEquals(early ? bytes : 2 * bytes, end.documentBytes());
                        assertEquals(0, end.reservedCandidateNodes());
                        assertEquals(2, calls.get());
                        assertEquals(2, models.get());
                        assertEquals(0, queries.get());
                        assertTimeoutPreemptively(
                                Duration.ofSeconds(5),
                                () -> {
                                    while (!handle.graphEvolutionUsage().orElseThrow().sealed()
                                            || engine.resourceStatistics().admittedNodes() != 0
                                            || engine.resourceStatistics().retainedAttemptRecords()
                                                    != 0) Thread.sleep(1);
                                });
                        var agent = AgentEvent.latestUsage(handle).orElseThrow();
                        assertTrue(agent.sealed());
                        assertEquals(4, agent.spentTokens().intValueExact());
                        assertEquals(0, agent.toolCalls());
                        assertEquals(deadline, store.load(id).orElseThrow().deadline());
                    }
                }
        }
    }
}
