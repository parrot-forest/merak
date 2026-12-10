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

@Timeout(50)
class DurableGeneratedToolApprovalConsumerTest {
    @TempDir Path directory;
    private static final String SESSION = "merak.agent.session.v1";
    private static final TaskReference TOOL = new TaskReference("consumer.approval.write", "7"),
            PUBLIC = new TaskReference("consumer.approval.task", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(
                                handle.snapshot().orElseThrow().state().terminal(),
                                () ->
                                        String.valueOf(
                                                handle.completion()
                                                        .toCompletableFuture()
                                                        .getNow(null)));
                        Thread.sleep(1);
                    }
                });
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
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
                                    PUBLIC.type(),
                                    "version",
                                    PUBLIC.version(),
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
            return GraphEvolutionRequest.patch("writes", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "writes",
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

    private static final class Owners implements AutoCloseable {
        final JdbcRunStore store;
        final GraphRegistry graphs;
        final MerakConfigurator config =
                MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        MerakEngine engine;
        JobHandle handle;

        Owners(JdbcRunStore store, GraphRegistry graphs, PublishedGraph graph) throws Exception {
            this.store = store;
            this.graphs = graphs;
            engine = create();
            try {
                handle =
                        await(
                                engine.submitDurable(
                                        AgentJobs.job(
                                                "consumer.approval",
                                                graph,
                                                AgentInput.goal("two writes"))));
            } catch (Throwable failure) {
                engine.close();
                throw failure;
            }
        }

        MerakEngine create() {
            return MerakEngine.createAndStart(
                    config.toBuilder()
                            .extensions(new ExtensionRegistry())
                            .durability(DurabilityOptions.using(store, graphs))
                            .build());
        }

        WaitSnapshot takeOverTwice() throws Exception {
            var original = waiting(handle);
            var session = handle.taskStateSnapshots().get(SESSION);
            var evolution = handle.graphEvolutionUsage();
            var deadline = store.load(handle.id()).orElseThrow().deadline();
            for (int index = 0; index < 2; index++) {
                var previous = handle;
                await(engine.suspend(handle.id()));
                engine.close();
                engine = create();
                handle = await(engine.resume(previous.id()));
                var restored = waiting(handle);
                assertEquals(original.waitId(), restored.waitId());
                assertEquals(original.expiresAt(), restored.expiresAt());
                assertEquals(original.attempt().id(), restored.attempt().id());
                assertEquals(
                        original.attempt().ownerEpoch() + index + 1,
                        restored.attempt().ownerEpoch());
                assertEquals(original.request().metadata(), restored.request().metadata());
                assertEquals(session, handle.taskStateSnapshots().get(SESSION));
                assertEquals(evolution, handle.graphEvolutionUsage());
                assertEquals(deadline, store.load(handle.id()).orElseThrow().deadline());
                assertFalse(previous.cancel());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                .status());
            }
            return waiting(handle);
        }

        void approve(WaitSnapshot wait, boolean approved, String hash) throws Exception {
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    await(
                                    handle.signal(
                                            wait.event(
                                                    UUID.randomUUID(),
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "approved",
                                                                    approved,
                                                                    "contentHash",
                                                                    hash)))))
                            .status());
        }

        @Override
        public void close() {
            engine.close();
        }
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(
                                                "allow",
                                                "deny",
                                                "wrongHash",
                                                "revoke",
                                                "cancel",
                                                "expire")
                                        .map(ending -> Arguments.of(mode, ending)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void installedJarRestoresPlanAndEachActualWriteApprovalWithoutRenewingAuthorityOrChargingAgain(
            GraphEvolutionMode mode, String ending) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var models = new AtomicInteger();
        var tools = new AtomicInteger();
        var queries = new AtomicInteger();
        var allowed = new AtomicBoolean(true);
        var keys = ConcurrentHashMap.<String>newKeySet();
        var checks = new CopyOnWriteArrayList<ToolAuthorizationRequest>();
        var descriptor =
                new ToolDescriptor(
                        TOOL,
                        ConfigurationSchema.of(
                                "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"integer\"}},\"additionalProperties\":false}"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(10),
                        "write",
                        1,
                        3,
                        Set.of("write"),
                        true,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var client =
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.approval.tool.query", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
                        assertTrue(keys.add(context.operationKey()));
                        assertEquals(
                                Values.of("value", 40 + tools.getAndIncrement()), call.arguments());
                        return CompletableFuture.completedStage(
                                Values.of(
                                        "value",
                                        call.arguments().require("value", Integer.class) + 1));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError(
                                "Completed writes cannot be invoked or queried again");
                    }
                };
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.approval.model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError(
                                "The committed model plan cannot be queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        assertEquals(turn, request.usage().modelCalls());
                        if (turn == 2) {
                            assertEquals("allow", ending);
                            assertEquals(2, tools.get());
                            assertEquals(2, request.usage().toolCalls());
                            assertEquals(
                                    6, request.usage().spentEstimatedCostMicros().intValueExact());
                        }
                        assertTrue(turn <= 2);
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        turn == 1
                                                ? new AgentAction.EvolveGraph(plan(mode))
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(1, 1, 0)));
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "consumer.approval.handlers")
                        .modes(Set.of(mode))
                        .effects(
                                Set.of(
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Effect.WRITE))
                        .build();
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.approval.model", "1"),
                                model,
                                Values.empty(),
                                "fixed host rules",
                                new ToolRegistry().register(descriptor, client),
                                Set.of(TOOL),
                                Set.of("write"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .maxApprovalWait(
                                                Duration.ofSeconds(
                                                        ending.equals("expire") ? 4 : 30))
                                        .build(),
                                new ToolAuthorizationPolicy(
                                        new TaskReference("consumer.approval.authorizer", "1"),
                                        request -> {
                                            checks.add(request);
                                            return allowed.get();
                                        }),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                AgentGraphPolicy.of(policy, Map.of(PUBLIC, TOOL))
                                        .withAuthorization(
                                                new AgentGraphAuthorizationPolicy(
                                                        new TaskReference(
                                                                "consumer.approval.plan.authorizer",
                                                                "1"),
                                                        Set.of("write"),
                                                        true,
                                                        request -> true)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "consumer.approval.agent",
                        "1",
                        "consumer.approval.handlers",
                        AgentJobs.graph(definition),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("approval").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        try (var connection = data.getConnection();
                var store = new JdbcRunStore(data);
                var owners = new Owners(store, graphs, graph)) {
            var planApproval = owners.takeOverTwice();
            assertEquals(
                    "graphEvolutionApproval",
                    planApproval.request().metadata().require("kind", String.class));
            assertEquals(0, tools.get());
            assertEquals(1, models.get());
            owners.approve(
                    planApproval,
                    true,
                    planApproval.request().metadata().require("contentHash", String.class));
            String firstHash = null;
            for (int index = 0; index < 2; index++) {
                var wait = owners.takeOverTwice();
                var metadata = wait.request().metadata();
                assertEquals("approval", metadata.require("kind", String.class));
                var action =
                        (AgentAction.CallTools)
                                AgentActionCodec.fromValues(
                                        Values.copyOf(
                                                (Map<String, Object>)
                                                        metadata.get("action").orElseThrow()));
                assertEquals(List.of(TOOL), action.calls().stream().map(ToolCall::tool).toList());
                assertEquals(Values.of("value", 40 + index), action.calls().get(0).arguments());
                assertEquals(index, tools.get());
                assertEquals(1, models.get());
                assertEquals(0, queries.get());
                var usage = AgentEvent.latestUsage(owners.handle).orElseThrow();
                assertEquals(index, usage.toolCalls());
                assertEquals(3 * index, usage.spentEstimatedCostMicros().intValueExact());
                assertEquals(0, usage.reservedEstimatedCostMicros().signum());
                assertEquals(2, usage.spentTokens().intValueExact());
                String hash = metadata.require("contentHash", String.class);
                if (index == 0) {
                    firstHash = hash;
                    owners.approve(wait, true, hash);
                } else {
                    assertNotEquals(firstHash, hash);
                    if (ending.equals("cancel")) assertTrue(owners.handle.cancel());
                    else if (ending.equals("expire")) {
                        /* The restored wait must expire at its original deadline. */
                    } else {
                        if (ending.equals("revoke")) allowed.set(false);
                        owners.approve(
                                wait,
                                !ending.equals("deny"),
                                ending.equals("wrongHash") ? firstHash : hash);
                    }
                }
            }
            var result = await(owners.handle.completion());
            var usage = AgentEvent.latestUsage(owners.handle).orElseThrow();
            if (ending.equals("allow")) {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
            } else
                assertEquals(
                        ending.equals("cancel")
                                ? MerakJobResult.Status.CANCELLED
                                : MerakJobResult.Status.FAILED,
                        result.status());
            int expectedTools = ending.equals("allow") ? 2 : 1;
            assertEquals(expectedTools, tools.get());
            assertEquals(expectedTools, keys.size());
            assertEquals(expectedTools, usage.toolCalls());
            assertEquals(3 * expectedTools, usage.spentEstimatedCostMicros().intValueExact());
            assertEquals(ending.equals("allow") ? 4 : 2, usage.spentTokens().intValueExact());
            assertTrue(usage.sealed());
            assertEquals(0, usage.reservedEstimatedCostMicros().signum());
            assertEquals(0, usage.uncertainRequests());
            assertEquals(ending.equals("allow") ? 2 : 1, models.get());
            assertEquals(0, queries.get());
            assertTrue(
                    checks.stream()
                            .anyMatch(
                                    request ->
                                            request.stage()
                                                            == ToolAuthorizationRequest.Stage
                                                                    .BEFORE_INVOKE
                                                    && request.attempt().ownerEpoch() >= 5));
            if (ending.equals("revoke"))
                assertTrue(
                        checks.stream()
                                .anyMatch(
                                        request ->
                                                request.stage()
                                                                == ToolAuthorizationRequest.Stage
                                                                        .AFTER_APPROVAL
                                                        && request.call()
                                                                .arguments()
                                                                .equals(Values.of("value", 41))));
        }
    }
}
