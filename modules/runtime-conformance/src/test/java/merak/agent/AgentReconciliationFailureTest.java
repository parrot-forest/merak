package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

/** 通过实际AgentJobs及持久接管验证供应商故障，不以组件异常代替用户流程。 */
@Timeout(30)
class AgentReconciliationFailureTest {
    enum Kind {
        MODEL,
        TOOL
    }

    enum QueryEnd {
        CANCEL,
        TIMEOUT,
        CLOSE
    }

    enum Fault {
        THROW,
        FAILED,
        NULL_STAGE,
        NULL_RESOLUTION,
        RETRYABLE,
        REGISTER_THROWS,
        MULTI_OWNER,
        INVALID_RESULT
    }

    private static final ConfigurationSchema ANSWER =
            ConfigurationSchema.of(
                    "{\"type\":\"object\",\"required\":[\"answer\"],\"properties\":{\"answer\":{\"type\":\"integer\"}},\"additionalProperties\":false}");
    private static final TaskReference TOOL = new TaskReference("write", "1");
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(1)
                    .maxMaterializedNodes(1)
                    .maxInFlightAsyncOperations(1)
                    .build();
    private static final ModelResponse.Usage USAGE = new ModelResponse.Usage(2, 3, 1);

    private static ModelResponse finish() {
        return new ModelResponse(new AgentAction.Finish(Values.of("answer", 42)), USAGE);
    }

    private static void eventually(BooleanSupplier ready) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(6),
                () -> {
                    while (!ready.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static JdbcRunStore store() {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(data);
    }

    private static void worker() {
        assertTrue(
                Thread.currentThread()
                        .getName()
                        .startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
    }

    private static final class Provider implements ReconcilingModelClient, ReconcilingToolClient {
        final Kind kind;
        final Fault fault;
        final boolean failInitial;
        final TaskDescriptor.Effect effect;
        final AtomicInteger invokes = new AtomicInteger(),
                queries = new AtomicInteger(),
                models = new AtomicInteger(),
                effects = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(1), queryStarted = new CountDownLatch(1);
        final CompletableFuture<ModelResponse> lostModel = new CompletableFuture<>();
        final CompletableFuture<Values> lostTool = new CompletableFuture<>();
        final CompletableFuture<AgentOperationResolution<ModelResponse>> pendingModel =
                new CompletableFuture<>();
        final CompletableFuture<AgentOperationResolution<Values>> pendingTool =
                new CompletableFuture<>();
        final AtomicLong fence = new AtomicLong();
        volatile AgentCallContext original, previousQuery;
        volatile ModelRequest lastModel;

        Provider(Kind kind, Fault fault, boolean failInitial) {
            this(kind, fault, failInitial, TaskDescriptor.Effect.WRITE);
        }

        Provider(Kind kind, Fault fault, boolean failInitial, TaskDescriptor.Effect effect) {
            this.kind = kind;
            this.fault = fault;
            this.failInitial = failInitial;
            this.effect = effect;
        }

        @Override
        public TaskReference recoveryReference() {
            return new TaskReference("provider.query", "1");
        }

        private void invoke(AgentCallContext context) {
            worker();
            invokes.incrementAndGet();
            checkFence(context);
            if (original == null) {
                original = context;
                effects.incrementAndGet();
            }
            started.countDown();
        }

        private void checkFence(AgentCallContext context) {
            if (context.attempt().ownerEpoch() < fence.get())
                throw new IllegalStateException("Stale provider owner");
        }

        @Override
        public CompletionStage<ModelResponse> complete(
                ModelRequest request, AgentCallContext context) {
            worker();
            models.incrementAndGet();
            lastModel = request;
            if (kind == Kind.MODEL) {
                invoke(context);
                return failInitial ? invocationFailure() : lostModel;
            }
            return CompletableFuture.completedStage(
                    context.attempt().node().iteration() == 1
                            ? new ModelResponse(
                                    new AgentAction.CallTools(
                                            List.of(
                                                    new ToolCall(
                                                            "one", TOOL, Values.of("value", 42)))),
                                    USAGE)
                            : finish());
        }

        @Override
        public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
            invoke(context);
            return failInitial ? invocationFailure() : lostTool;
        }

        private <T> CompletionStage<T> invocationFailure() {
            return CompletableFuture.failedStage(
                    fault == Fault.RETRYABLE
                            ? new RetryableTaskException("provider_private")
                            : new IllegalStateException("provider_private"));
        }

        private int query(AgentCallContext context) {
            worker();
            assertEquals(original.operationKey(), context.operationKey());
            assertEquals(original.attempt().id(), context.attempt().id());
            assertTrue(context.attempt().ownerEpoch() > original.attempt().ownerEpoch());
            fence.accumulateAndGet(context.attempt().ownerEpoch(), Math::max);
            previousQuery = context;
            int number = queries.incrementAndGet();
            queryStarted.countDown();
            return number;
        }

        @Override
        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                ModelRequest request, AgentCallContext context) {
            if (kind != Kind.MODEL)
                throw new AssertionError("Committed model must not be queried again");
            int number = query(context);
            if (fault == Fault.INVALID_RESULT)
                return CompletableFuture.completedStage(
                        AgentOperationResolution.completed(
                                new ModelResponse(
                                        new AgentAction.Finish(Values.of("answer", "wrong")),
                                        USAGE)));
            return fault == Fault.MULTI_OWNER
                    ? number == 1
                            ? pendingModel
                            : CompletableFuture.completedStage(
                                    AgentOperationResolution.completed(finish()))
                    : broken();
        }

        @Override
        public CompletionStage<AgentOperationResolution<Values>> reconcile(
                ToolCall call, AgentCallContext context) {
            int number = query(context);
            if (fault == Fault.INVALID_RESULT)
                return CompletableFuture.completedStage(
                        AgentOperationResolution.completed(Values.of("answer", "wrong")));
            return fault == Fault.MULTI_OWNER
                    ? number == 1
                            ? pendingTool
                            : CompletableFuture.completedStage(
                                    AgentOperationResolution.completed(Values.of("answer", 42)))
                    : broken();
        }

        private <T> CompletionStage<AgentOperationResolution<T>> broken() {
            return switch (fault) {
                case THROW -> throw new IllegalStateException("provider_private");
                case FAILED ->
                        CompletableFuture.failedStage(
                                new IllegalStateException("provider_private"));
                case NULL_STAGE -> null;
                case NULL_RESOLUTION -> CompletableFuture.completedStage(null);
                case RETRYABLE ->
                        CompletableFuture.failedStage(
                                new RetryableTaskException("provider_private"));
                case REGISTER_THROWS ->
                        new CompletableFuture<>() {
                            @Override
                            public CompletableFuture<AgentOperationResolution<T>> whenComplete(
                                    BiConsumer<
                                                    ? super AgentOperationResolution<T>,
                                                    ? super Throwable>
                                            action) {
                                throw new IllegalStateException("provider_private");
                            }
                        };
                default -> throw new AssertionError();
            };
        }
    }

    private static AgentDefinition definition(Provider provider) {
        return definition(provider, Duration.ofSeconds(20));
    }

    private static AgentDefinition definition(Provider provider, Duration timeout) {
        var tools = new ToolRegistry();
        if (provider.kind == Kind.TOOL)
            tools.register(
                    new ToolDescriptor(
                            TOOL,
                            ConfigurationSchema.anyObject(),
                            provider.fault == Fault.INVALID_RESULT
                                    ? ANSWER
                                    : ConfigurationSchema.anyObject(),
                            provider.effect,
                            provider.effect == TaskDescriptor.Effect.WRITE
                                    ? TaskDescriptor.Recovery.RECONCILE
                                    : TaskDescriptor.Recovery.REPLAY_SAFE,
                            timeout,
                            "write",
                            1,
                            2,
                            Set.of("write"),
                            false,
                            merak.agent.CancellationCapability.REQUEST_ONLY),
                    provider);
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxTurns(4)
                        .maxTokens(1000)
                        .maxEstimatedCostMicros(1000)
                        .modelTokenReservation(20)
                        .modelCostReservationMicros(5)
                        .modelTimeout(timeout)
                        .deadline(Duration.ofSeconds(25))
                        .build();
        return new AgentDefinition(
                new TaskReference("model", "1"),
                provider,
                Values.empty(),
                "rules",
                tools,
                provider.kind == Kind.TOOL ? Set.of(TOOL) : Set.of(),
                Set.of("write"),
                provider.fault == Fault.INVALID_RESULT ? ANSWER : ConfigurationSchema.anyObject(),
                limits,
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static GraphRegistry graphs(AgentDefinition definition) {
        var graphs = new GraphRegistry();
        graphs.publish("agent", "1", "handlers.1", AgentJobs.graph(definition), null);
        return graphs;
    }

    private static MerakEngine engine(JdbcRunStore store, AgentDefinition definition) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, graphs(definition)))
                        .build());
    }

    private static JobHandle start(MerakEngine engine, AgentDefinition definition)
            throws Exception {
        var graph = graphs(definition).resolveVersion("agent", "1");
        return engine.submitDurable(AgentJobs.job("recover", graph, AgentInput.goal("answer")))
                .toCompletableFuture()
                .get(6, TimeUnit.SECONDS);
    }

    private static UUID suspended(JdbcRunStore store, AgentDefinition definition, Provider provider)
            throws Exception {
        try (var first = engine(store, definition)) {
            var handle = start(first, definition);
            assertTrue(provider.started.await(6, TimeUnit.SECONDS));
            eventually(
                    () ->
                            handle.nodeSnapshots().values().stream()
                                    .anyMatch(
                                            node ->
                                                    node.identity()
                                                                    .nodeId()
                                                                    .equals(
                                                                            provider.kind
                                                                                            == Kind
                                                                                                    .MODEL
                                                                                    ? "model"
                                                                                    : "tool.0")
                                                            && node.state()
                                                                    == NodeState.ASYNC_WAIT));
            first.suspend(handle.id()).toCompletableFuture().get(6, TimeUnit.SECONDS);
            return handle.id();
        }
    }

    private static AgentSessionState state(
            MerakEngine engine, UUID id, long epoch, AgentDefinition definition) throws Exception {
        var saved =
                engine.terminalTaskState(id, epoch)
                        .read(AgentSessionAccess.KEY)
                        .toCompletableFuture()
                        .get(6, TimeUnit.SECONDS)
                        .data();
        return AgentSessionState.restore(
                saved.require("contract", String.class),
                definition.limits(),
                definition.tools().descriptors(),
                saved);
    }

    private static void unknownUsage(AgentUsage usage, Kind kind) {
        assertTrue(usage.sealed());
        assertEquals(1, usage.modelCalls());
        assertEquals(kind == Kind.TOOL ? 1 : 0, usage.toolCalls());
        assertEquals(1, usage.uncertainRequests());
        assertEquals(
                kind == Kind.MODEL ? BigInteger.valueOf(20) : BigInteger.ZERO,
                usage.reservedTokens());
        assertEquals(
                kind == Kind.MODEL ? BigInteger.valueOf(5) : BigInteger.valueOf(2),
                usage.reservedEstimatedCostMicros());
    }

    static Stream<Arguments> failures() {
        return Arrays.stream(Kind.values())
                .flatMap(
                        kind ->
                                Arrays.stream(Fault.values())
                                        .filter(
                                                fault ->
                                                        fault != Fault.MULTI_OWNER
                                                                && fault != Fault.INVALID_RESULT)
                                        .map(fault -> Arguments.of(kind, fault)));
    }

    static Stream<Arguments> invocationFailures() {
        return Arrays.stream(Kind.values())
                .flatMap(
                        kind ->
                                Stream.of(Fault.RETRYABLE, Fault.FAILED)
                                        .map(fault -> Arguments.of(kind, fault)));
    }

    static Stream<Arguments> queryEndings() {
        return Arrays.stream(Kind.values())
                .flatMap(
                        kind ->
                                Arrays.stream(QueryEnd.values())
                                        .map(end -> Arguments.of(kind, end)));
    }

    private static JobHandle takeOverConcurrent(MerakEngine engine, JdbcRunStore store, UUID id)
            throws Exception {
        for (int attempt = 0; attempt < 16; attempt++) {
            try {
                return engine.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof DurabilityException conflict)
                        || conflict.reason() != DurabilityException.Reason.CONFLICT) throw failure;
                assertEquals(
                        2,
                        store.load(id).orElseThrow().ownerEpoch(),
                        "Only pre-claim metadata conflicts may retry");
            }
        }
        throw new AssertionError(
                "Concurrent metadata did not settle within the bounded claim attempts");
    }

    @ParameterizedTest
    @MethodSource("failures")
    void queryFailuresAreNotProofOfNoEffectAndNeverCreateAnotherAttempt(Kind kind, Fault fault)
            throws Exception {
        var provider = new Provider(kind, fault, false);
        var definition = definition(provider);
        try (var store = store()) {
            var id = suspended(store, definition, provider);
            try (var resumed = engine(store, definition)) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
                assertEquals(1, provider.invokes.get());
                assertEquals(1, provider.effects.get());
                assertEquals(1, provider.queries.get());
                assertEquals(1, provider.models.get());
                var node =
                        handle.nodeSnapshots().values().stream()
                                .filter(
                                        value ->
                                                value.identity()
                                                        .nodeId()
                                                        .equals(
                                                                kind == Kind.MODEL
                                                                        ? "model"
                                                                        : "tool.0"))
                                .findFirst()
                                .orElseThrow();
                assertEquals(1, node.attemptsStarted());
                unknownUsage(state(resumed, id, 2, definition).usage(), kind);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("invocationFailures")
    void providerFailureDuringInvocationDoesNotAuthorizeAnotherAttempt(Kind kind, Fault fault)
            throws Exception {
        var provider = new Provider(kind, fault, true);
        var definition = definition(provider);
        try (var store = store();
                var engine = engine(store, definition)) {
            var handle = start(engine, definition);
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
            var node =
                    handle.nodeSnapshots().values().stream()
                            .filter(
                                    value ->
                                            value.identity()
                                                    .nodeId()
                                                    .equals(
                                                            kind == Kind.MODEL
                                                                    ? "model"
                                                                    : "tool.0"))
                            .findFirst()
                            .orElseThrow();
            assertEquals(1, node.attemptsStarted());
            assertEquals(1, provider.invokes.get());
            assertEquals(0, provider.queries.get());
            unknownUsage(state(engine, handle.id(), 1, definition).usage(), kind);
        }
    }

    @Test
    void readOnlyToolFailureRemainsExplicitModelInputWithoutAutomaticRetry() throws Exception {
        var provider =
                new Provider(Kind.TOOL, Fault.RETRYABLE, true, TaskDescriptor.Effect.READ_ONLY);
        var definition = definition(provider);
        try (var store = store();
                var engine = engine(store, definition)) {
            var handle = start(engine, definition);
            assertTrue(handle.await().isSucceed());
            assertEquals(1, provider.invokes.get());
            assertEquals(2, provider.models.get());
            var message =
                    provider.lastModel.context().stream()
                            .filter(item -> item.source() == AgentMessage.Source.TOOL)
                            .findFirst()
                            .orElseThrow();
            assertEquals("failed", message.content().require("status", String.class));
            assertTrue(message.content().get("value").isEmpty());
            var usage = state(engine, handle.id(), 1, definition).usage();
            assertEquals(1, usage.uncertainRequests());
            assertEquals(BigInteger.valueOf(2), usage.reservedEstimatedCostMicros());
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void invalidCompletedResponseChargesActualUsageAndSavesOnlyExplicitFailureData(Kind kind)
            throws Exception {
        var provider = new Provider(kind, Fault.INVALID_RESULT, false);
        var definition = definition(provider);
        try (var store = store()) {
            var id = suspended(store, definition, provider);
            try (var resumed = engine(store, definition)) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var result = handle.await();
                assertEquals(
                        kind == Kind.MODEL
                                ? MerakJobResult.Status.FAILED
                                : MerakJobResult.Status.SUCCEEDED,
                        result.status());
                assertEquals(1, provider.invokes.get());
                assertEquals(1, provider.queries.get());
                assertEquals(1, provider.effects.get());
                var saved = state(resumed, id, 2, definition);
                assertTrue(saved.usage().sealed());
                assertEquals(0, saved.usage().uncertainRequests());
                assertEquals(BigInteger.ZERO, saved.usage().reservedEstimatedCostMicros());
                assertEquals(
                        kind == Kind.MODEL ? BigInteger.valueOf(5) : BigInteger.TEN,
                        saved.usage().spentTokens());
                var operation =
                        saved.operations().stream()
                                .filter(value -> value.call().isPresent() == (kind == Kind.TOOL))
                                .findFirst()
                                .orElseThrow();
                assertEquals(AgentSessionState.Phase.SUCCEEDED, operation.phase());
                assertEquals(Set.of("failureType"), operation.result().asMap().keySet());
                if (kind == Kind.TOOL)
                    assertEquals(
                            "failed",
                            provider.lastModel.context().stream()
                                    .filter(item -> item.source() == AgentMessage.Source.TOOL)
                                    .findFirst()
                                    .orElseThrow()
                                    .content()
                                    .require("status", String.class));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void repeatedTakeoverQueriesSameIntentAndLatePriorQueryCannotRefundOrRewrite(Kind kind)
            throws Exception {
        var provider = new Provider(kind, Fault.MULTI_OWNER, false);
        var definition = definition(provider);
        try (var store = store()) {
            var id = suspended(store, definition, provider);
            AgentCallContext prior;
            try (var second = engine(store, definition)) {
                var handle = second.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertTrue(provider.queryStarted.await(6, TimeUnit.SECONDS));
                eventually(
                        () ->
                                handle.nodeSnapshots().values().stream()
                                        .anyMatch(value -> value.state() == NodeState.ASYNC_WAIT));
                prior = provider.previousQuery;
                second.suspend(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
            }
            try (var third = engine(store, definition)) {
                var handle = third.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(
                        42,
                        AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class));
                assertEquals(1, provider.invokes.get());
                assertEquals(1, provider.effects.get());
                assertEquals(2, provider.queries.get());
                assertEquals(2, prior.attempt().ownerEpoch());
                assertEquals(3, provider.previousQuery.attempt().ownerEpoch());
                assertEquals(prior.attempt().id(), provider.previousQuery.attempt().id());
                var saved = state(third, id, 3, definition);
                assertTrue(saved.usage().sealed());
                assertEquals(0, saved.usage().uncertainRequests());
                var before = store.load(id).orElseThrow();
                if (kind == Kind.MODEL) {
                    provider.pendingModel.complete(AgentOperationResolution.notStarted());
                    provider.lostModel.complete(finish());
                } else {
                    provider.pendingTool.complete(AgentOperationResolution.notStarted());
                    provider.lostTool.complete(Values.of("answer", 99));
                }
                assertEquals(before, store.load(id).orElseThrow());
                assertEquals(saved.checkpoint(), state(third, id, 3, definition).checkpoint());
                assertThrows(IllegalStateException.class, () -> provider.checkFence(prior));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("queryEndings")
    void queryInFlightTerminationPreservesUnknownFeesAndLateFactsCannotChangeExecution(
            Kind kind, QueryEnd end) throws Exception {
        var provider = new Provider(kind, Fault.MULTI_OWNER, false);
        var definition = definition(provider, Duration.ofSeconds(3));
        try (var store = store()) {
            var id = suspended(store, definition, provider);
            try (var resumed = engine(store, definition)) {
                var handle = resumed.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertTrue(provider.queryStarted.await(6, TimeUnit.SECONDS));
                if (end == QueryEnd.CANCEL) handle.cancel();
                else if (end == QueryEnd.CLOSE) resumed.close();
                var result = handle.completion().toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertEquals(
                        end == QueryEnd.TIMEOUT
                                ? MerakJobResult.Status.FAILED
                                : MerakJobResult.Status.CANCELLED,
                        result.status());
                unknownUsage(AgentEvent.latestUsage(handle).orElseThrow(), kind);
                var nodes = handle.nodeSnapshots();
                var events = handle.events();
                var before = store.load(id).orElseThrow();
                if (kind == Kind.MODEL)
                    provider.pendingModel.complete(AgentOperationResolution.completed(finish()));
                else
                    provider.pendingTool.complete(
                            AgentOperationResolution.completed(Values.of("answer", 42)));
                if (end == QueryEnd.CLOSE) {
                    try (var reader = engine(store, definition)) {
                        unknownUsage(state(reader, id, 2, definition).usage(), kind);
                        assertEquals(before, store.load(id).orElseThrow());
                    }
                } else {
                    eventually(
                            () ->
                                    AgentEvent.latestUsage(handle)
                                            .map(usage -> usage.uncertainRequests() == 0)
                                            .orElse(false));
                    var usage = state(resumed, id, 2, definition).usage();
                    assertTrue(usage.sealed());
                    assertEquals(0, usage.uncertainRequests());
                    assertEquals(BigInteger.ZERO, usage.reservedEstimatedCostMicros());
                    assertEquals(BigInteger.valueOf(5), usage.spentTokens());
                    assertEquals(
                            kind == Kind.MODEL ? BigInteger.ONE : BigInteger.valueOf(3),
                            usage.spentEstimatedCostMicros());
                }
                assertSame(result, handle.await());
                assertEquals(nodes, handle.nodeSnapshots());
                assertEquals(events, handle.events());
                assertEquals(1, provider.invokes.get());
                assertEquals(1, provider.queries.get());
                assertEquals(1, provider.models.get());
                assertEquals(before.state(), store.load(id).orElseThrow().state());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void livePriorOwnerCannotCommitLateQueryFactsAfterAnotherEngineTakesOver(Kind kind)
            throws Exception {
        var provider = new Provider(kind, Fault.MULTI_OWNER, false);
        var definition = definition(provider);
        try (var store = store()) {
            var id = suspended(store, definition, provider);
            try (var second = engine(store, definition)) {
                var old = second.resume(id).toCompletableFuture().get(6, TimeUnit.SECONDS);
                assertTrue(provider.queryStarted.await(6, TimeUnit.SECONDS));
                eventually(
                        () ->
                                old.nodeSnapshots().values().stream()
                                                .anyMatch(
                                                        node ->
                                                                node.identity()
                                                                                .nodeId()
                                                                                .equals(
                                                                                        kind
                                                                                                        == Kind
                                                                                                                .MODEL
                                                                                                ? "model"
                                                                                                : "tool.0")
                                                                        && node.state()
                                                                                == NodeState
                                                                                        .ASYNC_WAIT)
                                        && old.events().events().stream()
                                                .map(AgentEvent::from)
                                                .flatMap(Optional::stream)
                                                .anyMatch(
                                                        event ->
                                                                event.type()
                                                                        == AgentEvent.Type
                                                                                .RECONCILIATION_REQUESTED));
                assertFalse(old.completion().toCompletableFuture().isDone());
                try (var third = engine(store, definition)) {
                    var current = takeOverConcurrent(third, store, id);
                    assertTrue(current.await().isSucceed());
                    var before = store.load(id).orElseThrow();
                    assertEquals(3, before.ownerEpoch());
                    if (kind == Kind.MODEL)
                        provider.pendingModel.complete(
                                AgentOperationResolution.completed(finish()));
                    else
                        provider.pendingTool.complete(
                                AgentOperationResolution.completed(Values.of("answer", 42)));
                    var rejected =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            old.completion()
                                                    .toCompletableFuture()
                                                    .get(6, TimeUnit.SECONDS));
                    assertEquals(
                            DurabilityException.Reason.CONFLICT,
                            assertInstanceOf(DurabilityException.class, rejected.getCause())
                                    .reason());
                    assertEquals(before, store.load(id).orElseThrow());
                    var usage = state(third, id, 3, definition).usage();
                    assertTrue(usage.sealed());
                    assertEquals(0, usage.uncertainRequests());
                    assertEquals(1, provider.invokes.get());
                    assertEquals(1, provider.effects.get());
                    assertEquals(2, provider.queries.get());
                }
            }
        }
    }
}
