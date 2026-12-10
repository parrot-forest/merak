package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.BigInteger;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;

/** 会话转换运行于原公开JobActor/状态CAS；没有另建Agent调度器。 */
@Timeout(30)
class AgentSessionRuntimeTest {
    @Test
    void transferDuringSettlementRecomputesSealingWithoutChargingReportedUsageTwice()
            throws Exception {
        var session = AgentSessionStateTest.session();
        session.reserveModel("model", AgentSessionStateTest.REQUEST);
        session.start("model");
        var current = new AtomicReference<>(new TaskStateSnapshot(1, session.checkpoint()));
        var terminal = new AtomicBoolean();
        var writes = new AtomicInteger();
        TaskStateAccess access =
                new TaskStateAccess() {
                    @Override
                    public boolean isTerminalReconciliation() {
                        return terminal.get();
                    }

                    @Override
                    public boolean isSettlementOnly() {
                        return true;
                    }

                    @Override
                    public CompletionStage<TaskStateSnapshot> read(String key) {
                        return CompletableFuture.completedStage(current.get());
                    }

                    @Override
                    public CompletionStage<Update> compareAndSet(
                            String key, long revision, Values next) {
                        assertEquals(current.get().revision(), revision);
                        var saved = new TaskStateSnapshot(revision + 1, next);
                        current.set(saved);
                        writes.incrementAndGet();
                        terminal.set(true);
                        return CompletableFuture.completedStage(new Update(true, saved));
                    }
                };
        var ledger =
                new AgentSessionAccess(
                        access,
                        AgentSessionStateTest.CONTRACT,
                        AgentSessionStateTest.limits(),
                        List.of(AgentSessionStateTest.tool()));
        var receipt =
                ledger.update(
                                state ->
                                        state.complete(
                                                "model",
                                                new ModelResponse.Usage(7, 4, 5),
                                                Values.of("answer", 42)))
                        .toCompletableFuture()
                        .get();
        assertTrue(receipt.usage().sealed());
        assertEquals(BigInteger.valueOf(11), receipt.usage().spentTokens());
        assertEquals(1, receipt.usage().modelCalls());
        assertEquals(2, writes.get());
        assertEquals(receipt.usage(), AgentSessionStateTest.restore(current.get().data()).usage());
    }

    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .queueCapacity(64)
                    .maxActiveJobs(8)
                    .build();

    private static AgentSessionAccess access(AsyncTaskContext context) {
        return new AgentSessionAccess(
                context.state(),
                AgentSessionStateTest.CONTRACT,
                AgentSessionStateTest.limits(),
                List.of(AgentSessionStateTest.tool()));
    }

    private static TaskBinding task(String name, Supplier<? extends Task> factory) {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference(name, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        return new TaskRegistry()
                .registerVersion(descriptor, ignored -> factory.get())
                .bind(descriptor.reference(), Values.empty());
    }

    private static MerakJob job(GraphRegistry graphs, ActorAgentGraph graph) {
        return MerakJob.of(
                        "session",
                        graphs.publish("session", "1", "handlers.1", graph, null).graph())
                .withTimeout(Duration.ofSeconds(20));
    }

    private static void eventually(BooleanSupplier predicate) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!predicate.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static WaitRequest request() {
        return new WaitRequest(
                "continue",
                Values.empty(),
                ConfigurationSchema.anyObject(),
                Duration.ofSeconds(15),
                1024);
    }

    private static AgentSessionState state(JobHandle handle) {
        return AgentSessionStateTest.restore(
                handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data());
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<Predicate<StoreCommit>> block = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        final AtomicBoolean fail = new AtomicBoolean();

        Store() {
            var source = new JdbcDataSource();
            source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(source);
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun run) {
            return delegate.create(run);
        }

        @Override
        public Optional<StoredRun> load(UUID id) {
            return delegate.load(id);
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            var selector = block.get();
            if (selector != null && selector.test(commit) && block.compareAndSet(selector, null)) {
                entered.countDown();
                try {
                    if (!release.await(8, TimeUnit.SECONDS))
                        throw new IllegalStateException("Session test gate expired");
                } catch (InterruptedException failure) {
                    throw new IllegalStateException(failure);
                }
                if (fail.get()) throw new IllegalStateException("private_session_commit_failure");
            }
            return delegate.commit(commit);
        }

        @Override
        public boolean hasReceived(UUID id, UUID event) {
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long after, int limit) {
            return delegate.pendingEvents(id, after, limit);
        }

        @Override
        public boolean acknowledge(UUID id, long epoch, UUID event) {
            return delegate.acknowledge(id, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID id, long epoch, long through, int limit) {
            return delegate.pruneAcknowledged(id, epoch, through, limit);
        }

        @Override
        public void close() {
            release.countDown();
            delegate.close();
        }
    }

    private static boolean hasSession(StoreCommit commit) {
        var owner = commit.next().checkpoint().require("owner", Map.class);
        return !((Map<?, ?>) owner.get("taskStates")).isEmpty();
    }

    @Test
    void pausedPlannedModelAndToolBatchReuseTheSameReservationsOnOriginalOwnerAfterResume()
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = List.of(AgentSessionStateTest.call("one"), AgentSessionStateTest.call("two"));
        var external = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "reserve",
                                List.of(),
                                task(
                                        "reserve",
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                access(context)
                                                                        .update(
                                                                                session -> {
                                                                                    session
                                                                                            .reserveModel(
                                                                                                    "model",
                                                                                                    AgentSessionStateTest
                                                                                                            .REQUEST);
                                                                                    return session
                                                                                            .reserveTools(
                                                                                                    "batch",
                                                                                                    calls);
                                                                                })
                                                                        .thenApply(
                                                                                saved ->
                                                                                        TaskOutcome
                                                                                                .waiting(
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        request()))))
                        .node(
                                "execute",
                                List.of("reserve"),
                                task(
                                        "execute",
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            var session = access(context);
                                                            return session.update(
                                                                            state -> {
                                                                                assertEquals(
                                                                                        1,
                                                                                        state.reserveModel(
                                                                                                        "model",
                                                                                                        AgentSessionStateTest
                                                                                                                .REQUEST)
                                                                                                .reservationId());
                                                                                assertEquals(
                                                                                        2,
                                                                                        state.reserveTools(
                                                                                                        "batch",
                                                                                                        calls)
                                                                                                .size());
                                                                                return state.start(
                                                                                        "model");
                                                                            })
                                                                    .thenCompose(
                                                                            started -> {
                                                                                external
                                                                                        .incrementAndGet();
                                                                                return session
                                                                                        .update(
                                                                                                state ->
                                                                                                        state
                                                                                                                .complete(
                                                                                                                        "model",
                                                                                                                        new ModelResponse
                                                                                                                                .Usage(
                                                                                                                                7,
                                                                                                                                4,
                                                                                                                                5),
                                                                                                                        Values
                                                                                                                                .of(
                                                                                                                                        "answer",
                                                                                                                                        42)));
                                                                            })
                                                                    .thenApply(
                                                                            completed ->
                                                                                    TaskOutcome
                                                                                            .result(
                                                                                                    completed
                                                                                                            .value()
                                                                                                            .result()));
                                                        }))
                        .build();
        var job = job(graphs, graph);
        try (var store = new Store()) {
            UUID id;
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
                waiting(handle);
                id = handle.id();
                assertEquals(1, state(handle).usage().modelCalls());
                assertEquals(2, state(handle).usage().toolCalls());
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(0, external.get());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                assertEquals(1, external.get());
                assertEquals(1, state(handle).usage().modelCalls());
                assertEquals(2, state(handle).usage().toolCalls());
                assertEquals(BigInteger.valueOf(11), state(handle).usage().spentTokens());
                assertEquals(
                        BigInteger.valueOf(6), state(handle).usage().reservedEstimatedCostMicros());
            }
        }
    }

    @Test
    void resultCommittedBeforeRetryIsReusedWithoutAnotherExternalCallOrReservation()
            throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var attempts = new AtomicInteger();
        var retry =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(10),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "model",
                                List.of(),
                                retry,
                                task(
                                        "model",
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            attempts.incrementAndGet();
                                                            var access = access(context);
                                                            var key =
                                                                    AgentCallContext.operationKey(
                                                                            context.attemptIdentity()
                                                                                    .node());
                                                            return access.update(
                                                                            state ->
                                                                                    state
                                                                                            .reserveModel(
                                                                                                    key,
                                                                                                    AgentSessionStateTest
                                                                                                            .REQUEST))
                                                                    .thenCompose(
                                                                            reserved -> {
                                                                                if (reserved.value()
                                                                                                .phase()
                                                                                        == AgentSessionState
                                                                                                .Phase
                                                                                                .SUCCEEDED)
                                                                                    return CompletableFuture
                                                                                            .completedStage(
                                                                                                    TaskOutcome
                                                                                                            .result(
                                                                                                                    reserved.value()
                                                                                                                            .result()));
                                                                                return access.update(
                                                                                                state ->
                                                                                                        state
                                                                                                                .start(
                                                                                                                        key))
                                                                                        .thenCompose(
                                                                                                started -> {
                                                                                                    external
                                                                                                            .incrementAndGet();
                                                                                                    return access
                                                                                                            .update(
                                                                                                                    state ->
                                                                                                                            state
                                                                                                                                    .complete(
                                                                                                                                            key,
                                                                                                                                            new ModelResponse
                                                                                                                                                    .Usage(
                                                                                                                                                    3,
                                                                                                                                                    2,
                                                                                                                                                    4),
                                                                                                                                            Values
                                                                                                                                                    .of(
                                                                                                                                                            "answer",
                                                                                                                                                            42)));
                                                                                                })
                                                                                        .thenCompose(
                                                                                                completed ->
                                                                                                        CompletableFuture
                                                                                                                .failedStage(
                                                                                                                        new RetryableTaskException(
                                                                                                                                "Fail after session result commit, before NodeCompleted")));
                                                                            });
                                                        }))
                        .build();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(job(graphs, graph))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(2, attempts.get());
            assertEquals(1, external.get());
            assertEquals(1, state(handle).usage().modelCalls());
            assertEquals(BigInteger.valueOf(5), state(handle).usage().spentTokens());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedOrCancelledReservationCommitCannotStartExternalWork(boolean cancel)
            throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var receipt = new AtomicReference<CompletionStage<?>>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "reserve",
                                List.of(),
                                task(
                                        "reserve",
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            var update =
                                                                    access(context)
                                                                            .update(
                                                                                    session ->
                                                                                            session
                                                                                                    .reserveModel(
                                                                                                            "model",
                                                                                                            AgentSessionStateTest
                                                                                                                    .REQUEST));
                                                            receipt.set(update);
                                                            return update.thenApply(
                                                                    saved -> {
                                                                        external.incrementAndGet();
                                                                        return TaskOutcome.result(
                                                                                Values.empty());
                                                                    });
                                                        }))
                        .build();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            store.block.set(AgentSessionRuntimeTest::hasSession);
            var handle =
                    engine.submitDurable(job(graphs, graph))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            assertTrue(store.entered.await(7, TimeUnit.SECONDS));
            assertEquals(0, external.get());
            assertTrue(handle.taskStateSnapshots().isEmpty());
            assertFalse(receipt.get().toCompletableFuture().isDone());
            if (cancel) {
                assertTrue(handle.cancel());
                eventually(() -> receipt.get().toCompletableFuture().isDone());
            } else store.fail.set(true);
            store.release.countDown();
            assertThrows(
                    ExecutionException.class,
                    () -> receipt.get().toCompletableFuture().get(7, TimeUnit.SECONDS));
            if (cancel) assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            else
                assertThrows(
                        ExecutionException.class,
                        () -> handle.completion().toCompletableFuture().get(7, TimeUnit.SECONDS));
            assertEquals(0, external.get());
        }
    }

    @Test
    void concurrentFanOutChildrenSettleThroughOneSessionCasWithoutLostUpdates() throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var limits =
                AgentSessionStateTest.limits().toBuilder()
                        .maxTurns(16)
                        .maxInFlightRequests(16)
                        .maxTokens(1000)
                        .maxEstimatedCostMicros(1000)
                        .build();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "model",
                                List.of(),
                                task(
                                        "model",
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            var access =
                                                                    new AgentSessionAccess(
                                                                            context.state(),
                                                                            AgentSessionStateTest
                                                                                    .CONTRACT,
                                                                            limits,
                                                                            List.of(
                                                                                    AgentSessionStateTest
                                                                                            .tool()));
                                                            var key =
                                                                    AgentCallContext.operationKey(
                                                                            context.attemptIdentity()
                                                                                    .node());
                                                            return access.update(
                                                                            state ->
                                                                                    state
                                                                                            .reserveModel(
                                                                                                    key,
                                                                                                    AgentSessionStateTest
                                                                                                            .REQUEST))
                                                                    .thenCompose(
                                                                            reserved ->
                                                                                    access.update(
                                                                                            state ->
                                                                                                    state
                                                                                                            .start(
                                                                                                                    key)))
                                                                    .thenCompose(
                                                                            started -> {
                                                                                external
                                                                                        .incrementAndGet();
                                                                                return access
                                                                                        .update(
                                                                                                state ->
                                                                                                        state
                                                                                                                .complete(
                                                                                                                        key,
                                                                                                                        new ModelResponse
                                                                                                                                .Usage(
                                                                                                                                1,
                                                                                                                                0,
                                                                                                                                1),
                                                                                                                        Values
                                                                                                                                .of(
                                                                                                                                        "answer",
                                                                                                                                        42)));
                                                                            })
                                                                    .thenApply(
                                                                            completed ->
                                                                                    TaskOutcome
                                                                                            .result(
                                                                                                    completed
                                                                                                            .value()
                                                                                                            .result()));
                                                        }))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        leaf,
                                        new FanOutLimits(8, 8, 2, 8, 64000, 64000),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                task(
                                        "scatter",
                                        () ->
                                                context ->
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        java.util.stream.IntStream
                                                                                .range(0, 8)
                                                                                .mapToObj(
                                                                                        i ->
                                                                                                new FanOutItem(
                                                                                                        "k"
                                                                                                                + i,
                                                                                                        Values
                                                                                                                .empty()))
                                                                                .toList()))))
                        .build();
        try (var engine = MerakEngine.createAndStart(CONFIG)) {
            var handle = engine.submit(job(graphs, graph));
            assertTrue(handle.await().isSucceed());
            assertEquals(8, external.get());
            var restored =
                    AgentSessionState.restore(
                            AgentSessionStateTest.CONTRACT,
                            limits,
                            List.of(AgentSessionStateTest.tool()),
                            handle.taskStateSnapshots().get(AgentSessionAccess.KEY).data());
            assertEquals(8, restored.usage().modelCalls());
            assertEquals(0, restored.usage().inFlightRequests());
            assertEquals(BigInteger.valueOf(8), restored.usage().spentTokens());
            assertEquals(BigInteger.valueOf(8), restored.usage().spentEstimatedCostMicros());
        }
    }

    @Test
    void existingAgentModelReceivesStableSdkOperationKeyAndSeparateRunsRemainDistinct()
            throws Exception {
        var seen = new HashSet<String>();
        var definition = AgentContractTest.definition(AgentSessionStateTest.limits());
        var agent =
                new AgentDefinition(
                        definition.model(),
                        (request, context) -> {
                            assertTrue(seen.add(context.operationKey()));
                            assertEquals(
                                    AgentCallContext.operationKey(context.attempt().node()),
                                    context.operationKey());
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("answer", 42)),
                                            new ModelResponse.Usage(1, 0, 1)));
                        },
                        definition.modelConfiguration(),
                        definition.systemInstructions(),
                        definition.tools(),
                        definition.allowedTools(),
                        definition.grantedScopes(),
                        definition.outputSchema(),
                        definition.limits(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        try (var engine = MerakEngine.createAndStart(CONFIG)) {
            var job = AgentJobs.job("sdk-key", agent, AgentInput.goal("answer"));
            for (int i = 0; i < 2; i++) assertTrue(engine.submit(job).await().isSucceed());
        }
        assertEquals(2, seen.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancelledSessionRetainsLateActualUsageThroughExplicitTerminalReconciliation(
            boolean overreported) throws Exception {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var started = new AtomicBoolean();
        var oldAccess = new AtomicReference<TaskStateAccess>();
        var outstanding = new CompletableFuture<TaskOutcome>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("pending-model", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var task =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    oldAccess.set(context.state());
                                                    var access = access(context);
                                                    return access.update(
                                                                    session ->
                                                                            session.reserveModel(
                                                                                    "model",
                                                                                    AgentSessionStateTest
                                                                                            .REQUEST))
                                                            .thenCompose(
                                                                    reserved ->
                                                                            access.update(
                                                                                    session ->
                                                                                            session
                                                                                                    .start(
                                                                                                            "model")))
                                                            .thenCompose(
                                                                    intent -> {
                                                                        started.set(true);
                                                                        return outstanding;
                                                                    });
                                                })
                        .bind(descriptor.reference(), Values.empty());
        var job = job(graphs, ActorAgentGraph.builder().node("model", List.of(), task).build());
        UUID id;
        try (var store = new JdbcRunStore(data)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
                eventually(started::get);
                id = handle.id();
                assertTrue(handle.cancel());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                var oldFailure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        oldAccess
                                                .get()
                                                .read(AgentSessionAccess.KEY)
                                                .toCompletableFuture()
                                                .get());
                assertInstanceOf(TaskStateException.class, oldFailure.getCause());
                var terminal = engine.terminalTaskState(id, 1);
                assertTrue(terminal.isTerminalReconciliation());
                var reconciliation =
                        new AgentSessionAccess(
                                terminal,
                                AgentSessionStateTest.CONTRACT,
                                AgentSessionStateTest.limits(),
                                List.of(AgentSessionStateTest.tool()));
                var usage =
                        overreported
                                ? new ModelResponse.Usage(
                                        Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE)
                                : new ModelResponse.Usage(7, 4, 5);
                var receipt =
                        reconciliation
                                .update(
                                        session ->
                                                session.complete(
                                                        "model", usage, Values.of("answer", 42)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                assertEquals(overreported, receipt.value().budgetExceeded());
                assertTrue(receipt.usage().sealed());
                assertEquals(0, receipt.usage().uncertainRequests());
                assertEquals(0, receipt.usage().inFlightRequests());
                assertEquals(BigInteger.ZERO, receipt.usage().reservedTokens());
                assertEquals(
                        overreported
                                ? BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO)
                                : BigInteger.valueOf(11),
                        receipt.usage().spentTokens());
                assertThrows(
                        ExecutionException.class,
                        () ->
                                reconciliation
                                        .update(
                                                session ->
                                                        session.reserveModel(
                                                                "new-model",
                                                                AgentSessionStateTest.REQUEST))
                                        .toCompletableFuture()
                                        .get());
                var duplicate =
                        reconciliation
                                .update(
                                        session ->
                                                session.complete(
                                                        "model", usage, Values.of("answer", 42)))
                                .toCompletableFuture()
                                .get();
                assertEquals(receipt.usage(), duplicate.usage());
                assertEquals(RunState.CANCELLED, store.load(id).orElseThrow().state());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                outstanding.completeExceptionally(new CancellationException());
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, new GraphRegistry()))
                                    .build())) {
                var saved =
                        engine.terminalTaskState(id, 1)
                                .read(AgentSessionAccess.KEY)
                                .toCompletableFuture()
                                .get();
                var restored = AgentSessionStateTest.restore(saved.data());
                assertEquals(1, restored.usage().modelCalls());
                assertEquals(
                        overreported ? BigInteger.valueOf(Long.MAX_VALUE) : BigInteger.valueOf(5),
                        restored.usage().spentEstimatedCostMicros());
                assertTrue(restored.usage().sealed());
                assertEquals(0, restored.usage().uncertainRequests());
            }
        }
    }
}
