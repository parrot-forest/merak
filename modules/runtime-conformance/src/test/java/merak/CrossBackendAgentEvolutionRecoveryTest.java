package merak;

import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.runtime.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/** 同一真实JDBC运行跨两次接管：Agent四模式新图、子任务等待、精确写工具审批及预算账本。 */
@Timeout(45)
class CrossBackendAgentEvolutionRecoveryTest {
    private static final TaskReference GENERATED = new TaskReference("cross.generated", "1");
    private static final TaskReference WRITE = new TaskReference("cross.write", "1");

    private static Stream<Arguments> combinations() {
        return Arrays.stream(BackendId.values())
                .flatMap(
                        source ->
                                Arrays.stream(BackendId.values())
                                        .flatMap(
                                                target ->
                                                        Arrays.stream(GraphEvolutionMode.values())
                                                                .map(
                                                                        mode ->
                                                                                Arguments.of(
                                                                                        source,
                                                                                        target,
                                                                                        mode))));
    }

    private static MerakEngine engine(BackendId backend, JdbcRunStore store, GraphRegistry graphs) {
        var original = RuntimeConfiguration.defaults();
        return MerakEngine.createAndStart(
                RuntimeTestConfiguration.builder()
                        .workerThreads(2)
                        .queueCapacity(32)
                        .maxMaterializedNodes(2)
                        .runtime(
                                new RuntimeConfiguration(
                                        backend,
                                        Set.of(backend),
                                        2,
                                        original.mailboxCapacity(),
                                        original.controlCellCapacity(),
                                        original.eventsPerTurn()))
                        .durability(DurabilityOptions.using(store, graphs))
                        .build());
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (true) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                });
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode) {
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "generated",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                GENERATED.type(),
                                                "version",
                                                GENERATED.version()))));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            return GraphEvolutionRequest.patch(
                    "cross.plan", 0, GraphPatch.builder().addNode(node).build());
        }
        return new GraphEvolutionRequest(
                "cross.plan",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node.asMap())))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    @ParameterizedTest
    @MethodSource("combinations")
    void generatedPlanAndWriteApprovalSurviveRoundTripWithoutReplayingEffectsOrRefundingBudget(
            BackendId source, BackendId target, GraphEvolutionMode mode) throws Exception {
        var generatedCalls = new AtomicInteger();
        var modelCalls = new AtomicInteger();
        var writeCalls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        GENERATED,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    generatedCalls.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "generated.continue",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "cross.handlers.1")
                        .allowTask(GENERATED)
                        .modes(Set.of(mode))
                        .build();
        var tool =
                new ToolDescriptor(
                        WRITE,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(10),
                        "write",
                        1,
                        2,
                        Set.of("write"),
                        true,
                        CancellationCapability.REQUEST_ONLY);
        var tools =
                new ToolRegistry()
                        .register(
                                tool,
                                new ReconcilingToolClient() {
                                    @Override
                                    public TaskReference recoveryReference() {
                                        return new TaskReference("cross.write.query", "1");
                                    }

                                    @Override
                                    public CompletionStage<Values> invoke(
                                            ToolCall call, AgentCallContext context) {
                                        assertEquals(
                                                42,
                                                call.arguments().require("answer", Integer.class));
                                        writeCalls.incrementAndGet();
                                        return CompletableFuture.completedStage(
                                                Values.of("answer", 42));
                                    }

                                    @Override
                                    public CompletionStage<AgentOperationResolution<Values>>
                                            reconcile(ToolCall call, AgentCallContext context) {
                                        throw new AssertionError(
                                                "An unstarted approved tool must not require reconciliation");
                                    }
                                });
        var definition =
                new AgentDefinition(
                                new TaskReference("cross.model", "1"),
                                new ReconcilingModelClient() {
                                    @Override
                                    public TaskReference recoveryReference() {
                                        return new TaskReference("cross.model.query", "1");
                                    }

                                    @Override
                                    public CompletionStage<ModelResponse> complete(
                                            ModelRequest request, AgentCallContext context) {

                                        int turn = modelCalls.incrementAndGet();
                                        AgentAction action =
                                                switch (turn) {
                                                    case 1 ->
                                                            new AgentAction.EvolveGraph(plan(mode));
                                                    case 2 ->
                                                            new AgentAction.CallTools(
                                                                    List.of(
                                                                            new ToolCall(
                                                                                    "write",
                                                                                    WRITE,
                                                                                    Values.of(
                                                                                            "answer",
                                                                                            42))));
                                                    case 3 ->
                                                            new AgentAction.Finish(
                                                                    Values.of("answer", 42));
                                                    default ->
                                                            throw new AssertionError(
                                                                    "A committed model response was replayed");
                                                };
                                        return CompletableFuture.completedStage(
                                                new ModelResponse(
                                                        action, new ModelResponse.Usage(1, 1, 1)));
                                    }

                                    @Override
                                    public CompletionStage<AgentOperationResolution<ModelResponse>>
                                            reconcile(
                                                    ModelRequest request,
                                                    AgentCallContext context) {
                                        throw new AssertionError(
                                                "A committed model response must not be queried or replayed");
                                    }
                                },
                                Values.empty(),
                                "host rules",
                                tools,
                                Set.of(WRITE),
                                Set.of("write"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults().toBuilder()
                                        .maxTurns(4)
                                        .deadline(Duration.ofSeconds(40))
                                        .build(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "cross.agent", "1", "cross.handlers.1", AgentJobs.graph(definition), null);
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            JobHandle first;
            WaitSnapshot generatedWait;
            StoredRun paused;
            try (var runtime = engine(source, store, graphs)) {
                first =
                        runtime.submitDurable(
                                        AgentJobs.job(
                                                "cross.agent",
                                                graph,
                                                AgentInput.goal("write answer")))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                generatedWait = waiting(first);
                assertEquals("generated.continue", generatedWait.request().key());
                assertEquals(1, generatedCalls.get());
                assertEquals(1, modelCalls.get());
                assertEquals(
                        BigInteger.valueOf(2),
                        AgentEvent.latestUsage(first).orElseThrow().spentTokens());
                runtime.suspend(first.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                paused = store.load(first.id()).orElseThrow();
            }
            WaitSnapshot approval;
            AgentUsage beforeApproval;
            try (var runtime = engine(target, store, graphs)) {
                var second =
                        runtime.resume(first.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertEquals(target, second.executionDescriptor().backend());
                var active = waiting(second);
                assertEquals(generatedWait.waitId(), active.waitId());
                assertEquals(generatedWait.attempt().id(), active.attempt().id());
                assertEquals(generatedWait.expiresAt(), active.expiresAt());
                assertEquals(paused.ownerEpoch() + 1, active.attempt().ownerEpoch());
                assertFalse(first.cancel());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        second.signal(generatedWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        second.signal(active.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                approval = waiting(second);
                assertTrue(approval.request().metadata().get("contentHash").isPresent());
                assertEquals(0, writeCalls.get());
                assertEquals(2, modelCalls.get());
                beforeApproval = AgentEvent.latestUsage(second).orElseThrow();
                assertEquals(BigInteger.valueOf(4), beforeApproval.spentTokens());
                runtime.suspend(second.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            try (var runtime = engine(source, store, graphs)) {
                var third =
                        runtime.resume(first.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertEquals(source, third.executionDescriptor().backend());
                var active = waiting(third);
                assertEquals(approval.waitId(), active.waitId());
                assertEquals(approval.attempt().id(), active.attempt().id());
                assertEquals(approval.expiresAt(), active.expiresAt());
                assertEquals(beforeApproval, AgentEvent.latestUsage(third).orElseThrow());
                var payload =
                        Values.copyOf(
                                Map.of(
                                        "approved",
                                        true,
                                        "contentHash",
                                        active.request()
                                                .metadata()
                                                .require("contentHash", String.class)));
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        third.signal(approval.event(UUID.randomUUID(), payload))
                                .toCompletableFuture()
                                .get()
                                .status());
                var event = active.event(UUID.randomUUID(), payload);
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        third.signal(event).toCompletableFuture().get().status());
                var result = third.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
                assertEquals(
                        EventReceipt.Status.DUPLICATE,
                        third.signal(event).toCompletableFuture().get().status());
                assertEquals(1, generatedCalls.get());
                assertEquals(1, writeCalls.get());
                assertEquals(3, modelCalls.get());
                var usage = AgentEvent.latestUsage(third).orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(3, usage.modelCalls());
                assertEquals(1, usage.toolCalls());
                assertEquals(BigInteger.valueOf(6), usage.spentTokens());
                assertEquals(BigInteger.valueOf(5), usage.spentEstimatedCostMicros());
                assertEquals(0, usage.uncertainRequests());
                assertEquals(0, usage.inFlightRequests());
                assertEquals(BigInteger.ZERO, usage.reservedTokens());
                var finished = store.load(first.id()).orElseThrow();
                assertEquals(paused.deadline(), finished.deadline());
                assertEquals(paused.ownerEpoch() + 2, finished.ownerEpoch());
            }
        }
    }

    private enum LostOperation {
        MODEL,
        TOOL
    }

    private static Stream<Arguments> lostOperations() {
        return Arrays.stream(BackendId.values())
                .flatMap(
                        source ->
                                Arrays.stream(BackendId.values())
                                        .flatMap(
                                                target ->
                                                        Arrays.stream(LostOperation.values())
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        source,
                                                                                        target,
                                                                                        kind))));
    }

    /** 供应商保留真实效果及按键查询；丢失的是首个响应，不是远端效果。 */
    private static final class LostResponseProvider
            implements ReconcilingModelClient, ReconcilingToolClient {
        private final LostOperation kind;
        private final AtomicInteger modelCalls = new AtomicInteger();
        private final AtomicInteger effects = new AtomicInteger();
        private final AtomicInteger queries = new AtomicInteger();
        private final CountDownLatch invoked = new CountDownLatch(1);
        private final CompletableFuture<ModelResponse> pendingModel = new CompletableFuture<>();
        private final CompletableFuture<Values> pendingTool = new CompletableFuture<>();
        private volatile AgentCallContext original;
        private volatile long epoch;

        private LostResponseProvider(LostOperation kind) {
            this.kind = kind;
        }

        @Override
        public TaskReference recoveryReference() {
            return new TaskReference("cross.provider.query", "1");
        }

        private ModelResponse finish() {
            return new ModelResponse(
                    new AgentAction.Finish(Values.of("answer", 42)),
                    new ModelResponse.Usage(1, 1, 1));
        }

        @Override
        public CompletionStage<ModelResponse> complete(
                ModelRequest request, AgentCallContext context) {
            modelCalls.incrementAndGet();
            if (kind == LostOperation.MODEL) {
                commit(context);
                return pendingModel;
            }
            return CompletableFuture.completedStage(
                    context.attempt().node().iteration() == 1
                            ? new ModelResponse(
                                    new AgentAction.CallTools(
                                            List.of(
                                                    new ToolCall(
                                                            "write",
                                                            WRITE,
                                                            Values.of("answer", 42)))),
                                    new ModelResponse.Usage(1, 1, 1))
                            : finish());
        }

        @Override
        public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
            commit(context);
            return pendingTool;
        }

        private void commit(AgentCallContext context) {
            guard(context);
            assertNull(original, "The remote effect was invoked more than once");
            original = context;
            effects.incrementAndGet();
            invoked.countDown();
        }

        private void guard(AgentCallContext context) {
            if (context.attempt().ownerEpoch() < epoch)
                throw new IllegalStateException("Stale remote owner");
        }

        private void query(AgentCallContext context) {
            assertEquals(original.operationKey(), context.operationKey());
            assertEquals(original.attempt().id(), context.attempt().id());
            assertEquals(original.attempt().node(), context.attempt().node());
            assertTrue(context.attempt().ownerEpoch() > original.attempt().ownerEpoch());
            epoch = context.attempt().ownerEpoch();
            queries.incrementAndGet();
        }

        @Override
        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                ModelRequest request, AgentCallContext context) {
            query(context);
            return CompletableFuture.completedStage(AgentOperationResolution.completed(finish()));
        }

        @Override
        public CompletionStage<AgentOperationResolution<Values>> reconcile(
                ToolCall call, AgentCallContext context) {
            query(context);
            return CompletableFuture.completedStage(
                    AgentOperationResolution.completed(Values.of("answer", 42)));
        }
    }

    @ParameterizedTest
    @MethodSource("lostOperations")
    void remoteCommittedEffectIsQueriedAfterTakeoverAndOldResponseCannotReplayOrChangeStoredResult(
            BackendId source, BackendId target, LostOperation kind) throws Exception {
        var provider = new LostResponseProvider(kind);
        var tool =
                new ToolDescriptor(
                        WRITE,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(30),
                        "write",
                        1,
                        2,
                        Set.of("write"),
                        false,
                        CancellationCapability.REQUEST_ONLY);
        var definition =
                new AgentDefinition(
                        new TaskReference("cross.model", "1"),
                        provider,
                        Values.empty(),
                        "host rules",
                        new ToolRegistry().register(tool, provider),
                        Set.of(WRITE),
                        Set.of("write"),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults().toBuilder()
                                .maxTurns(3)
                                .modelTimeout(Duration.ofSeconds(30))
                                .deadline(Duration.ofSeconds(40))
                                .build(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                        "cross.lost", "1", "cross.handlers.1", AgentJobs.graph(definition), null);
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            JobHandle original;
            StoredRun suspended;
            try (var runtime = engine(source, store, graphs)) {
                original =
                        runtime.submitDurable(
                                        AgentJobs.job(
                                                "cross.lost",
                                                graph,
                                                AgentInput.goal("write answer")))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                assertTrue(provider.invoked.await(8, TimeUnit.SECONDS));
                runtime.suspend(original.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                suspended = store.load(original.id()).orElseThrow();
                assertEquals(1, provider.effects.get());
            }
            try (var runtime = engine(target, store, graphs)) {
                var resumed =
                        runtime.resume(original.id())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                assertEquals(target, resumed.executionDescriptor().backend());
                var result = resumed.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
                assertEquals(1, provider.effects.get());
                assertEquals(1, provider.queries.get());
                assertEquals(kind == LostOperation.MODEL ? 1 : 2, provider.modelCalls.get());
                var usage = AgentEvent.latestUsage(resumed).orElseThrow();
                assertTrue(usage.sealed());
                assertEquals(kind == LostOperation.MODEL ? 1 : 2, usage.modelCalls());
                assertEquals(kind == LostOperation.MODEL ? 0 : 1, usage.toolCalls());
                assertEquals(
                        BigInteger.valueOf(kind == LostOperation.MODEL ? 2 : 4),
                        usage.spentTokens());
                assertEquals(
                        BigInteger.valueOf(kind == LostOperation.MODEL ? 1 : 4),
                        usage.spentEstimatedCostMicros());
                assertEquals(BigInteger.ZERO, usage.reservedTokens());
                assertEquals(0, usage.uncertainRequests());
                var before = store.load(original.id()).orElseThrow();
                assertEquals(suspended.ownerEpoch() + 1, before.ownerEpoch());
                assertEquals(suspended.deadline(), before.deadline());
                assertFalse(original.cancel());
                assertThrows(IllegalStateException.class, () -> provider.guard(provider.original));
                provider.pendingModel.complete(provider.finish());
                provider.pendingTool.complete(Values.of("answer", 99));
                assertEquals(before, store.load(original.id()).orElseThrow());
                assertSame(result, resumed.await());
                assertEquals(usage, AgentEvent.latestUsage(resumed).orElseThrow());
                assertEquals(1, provider.effects.get());
            }
        }
    }
}
