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
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(35)
class DurableAgentGraphToolRecoveryConsumerTest {
    @TempDir Path directory;
    private static final TaskReference TOOL = new TaskReference("consumer.recovery.tool", "1"),
            EXPOSED = new TaskReference("consumer.recovery.exposed", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(value -> value.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(handle.snapshot().orElseThrow().state().terminal());
                        Thread.sleep(1);
                    }
                });
        return handle.waitSnapshots().values().stream()
                .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode, int count) {
        var nodes = new ArrayList<Values>();
        for (int index = 0; index < count; index++) {
            var node = new LinkedHashMap<String, Object>();
            node.put("id", "runtime.tool." + index);
            node.put(
                    "tasks",
                    List.of(
                            Map.of(
                                    "type",
                                    EXPOSED.type(),
                                    "version",
                                    "1",
                                    "config",
                                    Map.of(
                                            "arguments",
                                            index == 0 ? Map.of("value", 0) : Map.of()))));
            if (index > 0)
                node.put(
                        "inputBindings",
                        Map.of(
                                "arguments",
                                Map.of(
                                        "from",
                                        "output",
                                        "node",
                                        "runtime.tool." + (index - 1),
                                        "key",
                                        "value")));
            else if (mode == GraphEvolutionMode.PATCH_SCOPE)
                node.put("dependsOn", List.of("execute"));
            nodes.add(Values.copyOf(node));
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            return GraphEvolutionRequest.patch("tools", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "tools",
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

    private static Stream<Arguments> pendingTools() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Arrays.stream(AgentOperationResolution.Status.values())
                                        .map(status -> Arguments.of(mode, status)));
    }

    private static List<Object> structuralUsage(GraphEvolutionUsage usage) {
        return List.of(
                usage.validationAttempts(),
                usage.proposedOperations(),
                usage.appliedOperations(),
                usage.documentBytes(),
                usage.generatedNodes(),
                usage.generatedEdges(),
                usage.continuationSegments(),
                usage.selfRewrites(),
                usage.deepestScope(),
                usage.deepestTemplate(),
                usage.maxNodeGeneration());
    }

    @ParameterizedTest
    @MethodSource("pendingTools")
    void installedJarReconcilesAnInFlightGeneratedToolUsingOnlyProviderFactsAndItsOriginalLedger(
            GraphEvolutionMode mode, AgentOperationResolution.Status status) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var models = new AtomicInteger();
        var invokes = new AtomicInteger();
        var queries = new AtomicInteger();
        var effects = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var lost = new CompletableFuture<Values>();
        var original = new AtomicReference<AgentCallContext>();
        var response = Values.of("value", 1);
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.generated.tool.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
                        assertEquals(Values.of("value", 0), call.arguments());
                        if (invokes.incrementAndGet() == 1) {
                            original.set(context);
                            if (status != AgentOperationResolution.Status.NOT_STARTED)
                                effects.incrementAndGet();
                            entered.countDown();
                            return lost;
                        }
                        assertEquals(status, AgentOperationResolution.Status.NOT_STARTED);
                        assertEquals(original.get().operationKey(), context.operationKey());
                        effects.incrementAndGet();
                        return CompletableFuture.completedStage(response);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) {
                        assertTrue(Thread.currentThread().getName().startsWith("merak-worker-"));
                        queries.incrementAndGet();
                        assertEquals(original.get().operationKey(), context.operationKey());
                        assertEquals(original.get().attempt().id(), context.attempt().id());
                        assertEquals(2, context.attempt().ownerEpoch());
                        assertEquals(Values.of("value", 0), call.arguments());
                        return CompletableFuture.completedStage(
                                switch (status) {
                                    case COMPLETED -> AgentOperationResolution.completed(response);
                                    case NOT_STARTED -> AgentOperationResolution.notStarted();
                                    case UNKNOWN -> AgentOperationResolution.unknown();
                                });
                    }
                };
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(20),
                        "lookup",
                        2,
                        3,
                        Set.of("read"),
                        false,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var registry = new ToolRegistry().register(descriptor, client);
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.generated.model.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        AgentAction action;
                        if (turn == 1) action = new AgentAction.EvolveGraph(plan(mode, 1));
                        else {
                            assertEquals(1, request.usage().toolCalls());
                            assertEquals(
                                    3, request.usage().spentEstimatedCostMicros().intValueExact());
                            action =
                                    turn == 2
                                            ? new AgentAction.AwaitEvent(
                                                    "continue", List.of(), Duration.ofSeconds(30))
                                            : new AgentAction.Finish(Values.of("answer", 1));
                            assertTrue(turn <= 3);
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError(
                                "Committed graph plan was queried or generated again");
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "consumer.generated.handlers")
                        .modes(Set.of(mode))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.generated.model", "1"),
                                model,
                                Values.empty(),
                                "Generate one tool call then wait",
                                registry,
                                Set.of(TOOL),
                                Set.of("read"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.generated.agent",
                        "1",
                        "consumer.generated.handlers",
                        AgentJobs.graph(definition),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:" + directory.resolve("pending").toAbsolutePath() + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            UUID id;
            GraphEvolutionUsage evolution;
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
                                                "consumer.generated.agent",
                                                graph,
                                                AgentInput.goal("1"))));
                id = handle.id();
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                evolution = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(1, models.get());
                await(engine.suspend(id));
            }
            WaitSnapshot savedWait = null;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = await(engine.resume(id));
                if (status == AgentOperationResolution.Status.UNKNOWN) {
                    var result = await(handle.completion());
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(1, models.get());
                    var usage = AgentEvent.latestUsage(handle).orElseThrow();
                    assertTrue(usage.sealed());
                    assertEquals(1, usage.toolCalls());
                    assertEquals(1, usage.uncertainRequests());
                    assertEquals(3, usage.reservedEstimatedCostMicros().intValueExact());
                } else {
                    savedWait = waiting(handle);
                    assertEquals(2, models.get());
                    var progressed = handle.graphEvolutionUsage().orElseThrow();
                    assertEquals(structuralUsage(evolution), structuralUsage(progressed));
                    assertTrue(progressed.admittedNodes() > evolution.admittedNodes());
                    assertTrue(progressed.attemptRecords() > evolution.attemptRecords());
                    assertEquals(0, progressed.reservedCandidateNodes());
                    evolution = progressed;
                    await(engine.suspend(id));
                }
            }
            if (savedWait != null)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    assertEquals(savedWait.waitId(), wait.waitId());
                    assertEquals(savedWait.expiresAt(), wait.expiresAt());
                    assertEquals(evolution, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(2, models.get());
                    assertEquals(1, queries.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(savedWait.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    var result = await(handle.completion());
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    var agent = AgentResult.from(result.result());
                    assertEquals(1, agent.output().require("answer", Integer.class));
                    assertEquals(1, agent.usage().toolCalls());
                    assertEquals(3, agent.usage().spentEstimatedCostMicros().intValueExact());
                    assertEquals(6, agent.usage().spentTokens().intValueExact());
                    assertTrue(agent.usage().sealed());
                }
            assertEquals(1, queries.get());
            assertEquals(
                    status == AgentOperationResolution.Status.NOT_STARTED ? 2 : 1, invokes.get());
            assertEquals(1, effects.get());
            var terminal = store.load(id).orElseThrow();
            lost.complete(response);
            assertEquals(terminal, store.load(id).orElseThrow());
        }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void
            installedJarRestoresCommittedGeneratedToolBatchesAcrossTwoPublicOwnersWithoutRepeatingTheirCalls(
                    GraphEvolutionMode mode) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var models = new AtomicInteger();
        var tools = new AtomicInteger();
        var operationKeys = ConcurrentHashMap.<String>newKeySet();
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
        var registry =
                new ToolRegistry()
                        .register(
                                descriptor,
                                (call, context) -> {
                                    int value = call.arguments().require("value", Integer.class);
                                    assertEquals(tools.getAndIncrement(), value);
                                    assertTrue(operationKeys.add(context.operationKey()));
                                    return CompletableFuture.completedStage(
                                            Values.of("value", value + 1));
                                });
        ReconcilingModelClient client =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.recovery.model.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        AgentAction action;
                        if (turn == 1)
                            action =
                                    new AgentAction.EvolveGraph(
                                            plan(mode, Integer.parseInt(request.goal())));
                        else if (turn == 2) {
                            assertEquals(3, request.usage().toolCalls());
                            action =
                                    new AgentAction.AwaitEvent(
                                            "continue", List.of(), Duration.ofSeconds(30));
                        } else {
                            assertEquals(3, turn);
                            assertEquals(3, request.usage().toolCalls());
                            action = new AgentAction.Finish(Values.of("answer", 3));
                        }
                        return CompletableFuture.completedStage(
                                new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Committed model response was queried again");
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "consumer.recovery.handlers")
                        .modes(Set.of(mode))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.recovery.model", "1"),
                                client,
                                Values.empty(),
                                "Return a new tool plan then wait",
                                registry,
                                Set.of(TOOL),
                                Set.of("read"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.recovery.agent",
                        "1",
                        "consumer.recovery.handlers",
                        AgentJobs.graph(definition),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:" + directory.resolve("agent").toAbsolutePath() + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(2).maxMaterializedNodes(3).build();
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data)) {
            UUID id;
            WaitSnapshot original;
            AgentUsage usage;
            GraphEvolutionUsage evolution;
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
                                                "consumer.recovery.agent",
                                                graph,
                                                AgentInput.goal("3"))));
                id = handle.id();
                original = waiting(handle);
                usage = AgentEvent.latestUsage(handle).orElseThrow();
                evolution = handle.graphEvolutionUsage().orElseThrow();
                assertEquals(2, models.get());
                assertEquals(3, tools.get());
                await(engine.suspend(id));
            }
            for (int turn = 0; turn < 2; turn++)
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
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(usage, AgentEvent.latestUsage(handle).orElseThrow());
                    assertEquals(evolution, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(2, models.get());
                    assertEquals(3, tools.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (turn == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        var agent = AgentResult.from(result.result());
                        assertEquals(3, agent.output().require("answer", Integer.class));
                        assertEquals(3, models.get());
                        assertEquals(3, tools.get());
                        assertEquals(3, operationKeys.size());
                        assertTrue(agent.usage().sealed());
                        assertEquals(3, agent.usage().toolCalls());
                        assertEquals(6, agent.usage().spentTokens().intValueExact());
                        assertEquals(9, agent.usage().spentEstimatedCostMicros().intValueExact());
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                    }
                }
        }
    }
}
