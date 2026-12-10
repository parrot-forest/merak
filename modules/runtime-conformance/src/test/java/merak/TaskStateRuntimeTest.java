package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TaskStateRuntimeTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .queueCapacity(64)
                    .maxActiveJobs(8)
                    .build();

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
        return MerakJob.of("state", graphs.publish("state", "1", "handlers.1", graph, null).graph())
                .withTimeout(Duration.ofSeconds(20));
    }

    private static void eventually(BooleanSupplier check) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!check.getAsBoolean()) Thread.sleep(1);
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

    private static boolean hasState(StoreCommit commit) {
        var owner = commit.next().checkpoint().require("owner", Map.class);
        return !((Map<?, ?>) owner.get("taskStates")).isEmpty();
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<Predicate<StoreCommit>> block = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        final AtomicBoolean fail = new AtomicBoolean();
        final AtomicReference<UnaryOperator<StoredRun>> loaded =
                new AtomicReference<>(UnaryOperator.identity());
        final AtomicInteger claims = new AtomicInteger();

        Store() {
            var source = new JdbcDataSource();
            source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(source);
        }

        void await() throws Exception {
            assertTrue(entered.await(7, TimeUnit.SECONDS));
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
            return delegate.load(id).map(loaded.get());
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            claims.incrementAndGet();
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            var selector = block.get();
            if (selector != null && selector.test(commit) && block.compareAndSet(selector, null)) {
                entered.countDown();
                try {
                    if (!release.await(8, TimeUnit.SECONDS))
                        throw new IllegalStateException("State test gate expired");
                } catch (InterruptedException failure) {
                    throw new IllegalStateException(failure);
                }
                if (fail.get()) throw new IllegalStateException("private_state_commit_failure");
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

    @Test
    void committedStateReceiptAndPublicFrameFenceTheFollowingExternalAction() throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var receipt = new AtomicReference<CompletionStage<TaskStateAccess.Update>>();
        var access = new AtomicReference<TaskStateAccess>();
        var callbackThread = new AtomicReference<String>();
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
                                                            access.set(context.state());
                                                            var update =
                                                                    context.state()
                                                                            .compareAndSet(
                                                                                    "agent.session.v1",
                                                                                    0,
                                                                                    Values.of(
                                                                                            "reserved",
                                                                                            7L));
                                                            receipt.set(update);
                                                            return update.thenApply(
                                                                    result -> {
                                                                        assertTrue(
                                                                                result.applied());
                                                                        callbackThread.set(
                                                                                Thread
                                                                                        .currentThread()
                                                                                        .getName());
                                                                        external.incrementAndGet();
                                                                        return TaskOutcome.waiting(
                                                                                Values.empty(),
                                                                                Values.empty(),
                                                                                request());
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
            var job = job(graphs, graph);
            store.block.set(TaskStateRuntimeTest::hasState);
            var handle = engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
            store.await();
            assertEquals(0, external.get());
            assertFalse(receipt.get().toCompletableFuture().isDone());
            assertTrue(handle.taskStateSnapshots().isEmpty());
            assertTrue(
                    ((Map<?, ?>)
                                    store.load(handle.id())
                                            .orElseThrow()
                                            .checkpoint()
                                            .require("owner", Map.class)
                                            .get("taskStates"))
                            .isEmpty());
            store.release.countDown();
            var wait = waiting(handle);
            var saved = handle.taskStateSnapshots();
            assertEquals(
                    new TaskStateSnapshot(1, Values.of("reserved", 7L)),
                    saved.get("agent.session.v1"));
            assertEquals(1, external.get());
            assertTrue(callbackThread.get().startsWith("merak-callback-"));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertTrue(handle.await().isSucceed());
            assertThrows(UnsupportedOperationException.class, () -> saved.clear());
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    access.get()
                                            .compareAndSet("agent.session.v1", 1, Values.empty())
                                            .toCompletableFuture()
                                            .get());
            assertInstanceOf(TaskStateException.class, failure.getCause());
            assertEquals(saved, handle.taskStateSnapshots());
        }
    }

    @Test
    void sameOwnerStateSurvivesPublicSuspendResumeAndRetainsCasRevision() throws Exception {
        var graphs = new GraphRegistry();
        var roots = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "reserve",
                                        List.of(),
                                        task(
                                                "reserve",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    roots.incrementAndGet();
                                                                    return context.state()
                                                                            .compareAndSet(
                                                                                    "agent.session.v1",
                                                                                    0,
                                                                                    Values.of(
                                                                                            "tokens",
                                                                                            17L))
                                                                            .thenApply(
                                                                                    update ->
                                                                                            TaskOutcome
                                                                                                    .waiting(
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            request()));
                                                                }))
                                .node(
                                        "settle",
                                        List.of("reserve"),
                                        task(
                                                "settle",
                                                () ->
                                                        (AsyncTask)
                                                                context ->
                                                                        context.state()
                                                                                .read(
                                                                                        "agent.session.v1")
                                                                                .thenCompose(
                                                                                        before -> {
                                                                                            assertEquals(
                                                                                                    1,
                                                                                                    before
                                                                                                            .revision());
                                                                                            assertEquals(
                                                                                                    17L,
                                                                                                    before.data()
                                                                                                            .require(
                                                                                                                    "tokens",
                                                                                                                    Long
                                                                                                                            .class));
                                                                                            return context.state()
                                                                                                    .compareAndSet(
                                                                                                            "agent.session.v1",
                                                                                                            0,
                                                                                                            Values
                                                                                                                    .of(
                                                                                                                            "tokens",
                                                                                                                            0))
                                                                                                    .thenCompose(
                                                                                                            stale -> {
                                                                                                                assertFalse(
                                                                                                                        stale
                                                                                                                                .applied());
                                                                                                                assertEquals(
                                                                                                                        before,
                                                                                                                        stale
                                                                                                                                .current());
                                                                                                                return context.state()
                                                                                                                        .compareAndSet(
                                                                                                                                "agent.session.v1",
                                                                                                                                before
                                                                                                                                        .revision(),
                                                                                                                                Values
                                                                                                                                        .of(
                                                                                                                                                "tokens",
                                                                                                                                                5L));
                                                                                                            });
                                                                                        })
                                                                                .thenApply(
                                                                                        update -> {
                                                                                            assertTrue(
                                                                                                    update
                                                                                                            .applied());
                                                                                            return TaskOutcome
                                                                                                    .result(
                                                                                                            Values
                                                                                                                    .of(
                                                                                                                            "answer",
                                                                                                                            update.current()
                                                                                                                                    .data()
                                                                                                                                    .require(
                                                                                                                                            "tokens",
                                                                                                                                            Long
                                                                                                                                                    .class)));
                                                                                        })))
                                .build());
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
                assertEquals(1, handle.taskStateSnapshots().get("agent.session.v1").revision());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(5L, handle.await().result().get("answer", Long.class).get());
                assertEquals(1, roots.get());
                assertEquals(
                        new TaskStateSnapshot(2, Values.of("tokens", 5L)),
                        handle.taskStateSnapshots().get("agent.session.v1"));
            }
        }
    }

    private static CompletionStage<TaskStateAccess.Update> increment(
            TaskStateAccess state, TaskStateSnapshot before, int remaining) {
        if (remaining == 0) throw new IllegalStateException("CAS test retry exhausted");
        long count = before.data().get("count").map(value -> (Long) value).orElse(0L);
        return state.compareAndSet("counter", before.revision(), Values.of("count", count + 1))
                .thenCompose(
                        result ->
                                result.applied()
                                        ? CompletableFuture.completedStage(result)
                                        : increment(state, result.current(), remaining - 1));
    }

    @Test
    void concurrentDynamicChildrenShareOneCasStateAndRunsRemainIsolated() throws Exception {
        var graphs = new GraphRegistry();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "increment",
                                List.of(),
                                task(
                                        "increment",
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                increment(
                                                                                context.state(),
                                                                                TaskStateSnapshot
                                                                                        .absent(),
                                                                                100)
                                                                        .thenApply(
                                                                                result ->
                                                                                        TaskOutcome
                                                                                                .result(
                                                                                                        result.current()
                                                                                                                .data()))))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        leaf,
                                        new FanOutLimits(20, 20, 2, 8, 64000, 64000),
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
                                                                                .range(0, 20)
                                                                                .mapToObj(
                                                                                        i ->
                                                                                                new FanOutItem(
                                                                                                        "k"
                                                                                                                + i,
                                                                                                        Values
                                                                                                                .empty()))
                                                                                .toList()))))
                        .build();
        var job = job(graphs, graph);
        try (var engine = MerakEngine.createAndStart(CONFIG)) {
            for (int run = 0; run < 2; run++) {
                var handle = engine.submit(job);
                assertTrue(handle.await().isSucceed());
                assertEquals(
                        new TaskStateSnapshot(20, Values.of("count", 20L)),
                        handle.taskStateSnapshots().get("counter"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedCommitOrCancellationCannotAuthorizeExternalCall(boolean cancel) throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var receipt = new AtomicReference<CompletionStage<TaskStateAccess.Update>>();
        var job =
                job(
                        graphs,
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
                                                                            context.state()
                                                                                    .compareAndSet(
                                                                                            "intent.v1",
                                                                                            0,
                                                                                            Values
                                                                                                    .of(
                                                                                                            "key",
                                                                                                            "effect"));
                                                                    receipt.set(update);
                                                                    return update.thenApply(
                                                                            result -> {
                                                                                external
                                                                                        .incrementAndGet();
                                                                                return TaskOutcome
                                                                                        .result(
                                                                                                Values
                                                                                                        .empty());
                                                                            });
                                                                }))
                                .build());
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            store.block.set(TaskStateRuntimeTest::hasState);
            var handle = engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
            store.await();
            if (cancel) {
                assertTrue(handle.cancel());
                eventually(() -> receipt.get().toCompletableFuture().isDone());
            } else store.fail.set(true);
            store.release.countDown();
            assertThrows(
                    ExecutionException.class,
                    () -> receipt.get().toCompletableFuture().get(7, TimeUnit.SECONDS));
            if (cancel) assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            else {
                assertThrows(
                        ExecutionException.class,
                        () -> handle.completion().toCompletableFuture().get(7, TimeUnit.SECONDS));
                assertTrue(handle.taskStateSnapshots().isEmpty());
            }
            assertEquals(0, external.get());
        }
    }

    @Test
    void invalidTaskStateCheckpointIsRejectedBeforeClaimWithoutCallingTasksAgain()
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "reserve",
                                        List.of(),
                                        task(
                                                "reserve",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    calls.incrementAndGet();
                                                                    return context.state()
                                                                            .compareAndSet(
                                                                                    "agent.session.v1",
                                                                                    0,
                                                                                    Values.of(
                                                                                            "tokens",
                                                                                            17L))
                                                                            .thenApply(
                                                                                    update ->
                                                                                            TaskOutcome
                                                                                                    .waiting(
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            request()));
                                                                }))
                                .build());
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
            waiting(handle);
            engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var saved = store.delegate.load(handle.id()).orElseThrow();
            store.loaded.set(
                    run -> {
                        var checkpoint = new LinkedHashMap<>(run.checkpoint().asMap());
                        var owner =
                                new LinkedHashMap<String, Object>(
                                        (Map<String, Object>) checkpoint.get("owner"));
                        owner.put(
                                "taskStates",
                                Map.of(
                                        "agent.session.v1",
                                        Map.of("revision", 0, "data", Map.of("tokens", 17L))));
                        checkpoint.put("owner", owner);
                        return new StoredRun(
                                run.runId(),
                                run.revision(),
                                run.ownerEpoch(),
                                run.graph(),
                                run.codec(),
                                run.createdAt(),
                                run.deadline(),
                                run.state(),
                                run.suspended(),
                                Values.copyOf(checkpoint));
                    });
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.resume(handle.id())
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            assertEquals(
                    DurabilityException.Reason.INVALID_CHECKPOINT,
                    assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
            assertEquals(0, store.claims.get());
            assertEquals(saved, store.delegate.load(handle.id()).orElseThrow());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void newOwnerFencesAnOldLiveAttemptStateWriteWithoutChangingCommittedSession()
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var oldAccess = new AtomicReference<TaskStateAccess>();
        var oldStage = new CompletableFuture<TaskOutcome>();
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
                                Duration.ofSeconds(20),
                                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
                        null);
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "run",
                                        List.of(),
                                        retry,
                                        task(
                                                "run",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    if (calls.incrementAndGet()
                                                                            == 1) {
                                                                        oldAccess.set(
                                                                                context.state());
                                                                        return oldStage;
                                                                    }
                                                                    return CompletableFuture
                                                                            .completedStage(
                                                                                    TaskOutcome
                                                                                            .waiting(
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    request()));
                                                                }))
                                .build());
        try (var store = new Store();
                var oldEngine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build());
                var newEngine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            try {
                var old =
                        oldEngine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
                eventually(() -> old.nodeSnapshots().get("run").state() == NodeState.ASYNC_WAIT);
                var current =
                        newEngine.resume(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(current);
                assertEquals(2, calls.get());
                var rejected =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        oldAccess
                                                .get()
                                                .compareAndSet(
                                                        "agent.session.v1",
                                                        0,
                                                        Values.of("private", "stale"))
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.CONFLICT,
                        assertInstanceOf(DurabilityException.class, rejected.getCause()).reason());
                assertThrows(
                        ExecutionException.class,
                        () -> old.completion().toCompletableFuture().get(7, TimeUnit.SECONDS));
                assertTrue(old.taskStateSnapshots().isEmpty());
                assertTrue(current.taskStateSnapshots().isEmpty());
                assertTrue(
                        ((Map<?, ?>)
                                        store.load(old.id())
                                                .orElseThrow()
                                                .checkpoint()
                                                .require("owner", Map.class)
                                                .get("taskStates"))
                                .isEmpty());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        current.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertTrue(current.await().isSucceed());
            } finally {
                oldStage.complete(TaskOutcome.result(Values.empty()));
            }
        }
    }

    @Test
    void suspendDuringStateCommitClosesReceiptBeforeExternalInvocation() throws Exception {
        var graphs = new GraphRegistry();
        var external = new AtomicInteger();
        var receipt = new AtomicReference<CompletionStage<TaskStateAccess.Update>>();
        var job =
                job(
                        graphs,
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
                                                                            context.state()
                                                                                    .compareAndSet(
                                                                                            "intent.v1",
                                                                                            0,
                                                                                            Values
                                                                                                    .of(
                                                                                                            "reserved",
                                                                                                            true));
                                                                    receipt.set(update);
                                                                    return update.thenApply(
                                                                            result -> {
                                                                                external
                                                                                        .incrementAndGet();
                                                                                return TaskOutcome
                                                                                        .result(
                                                                                                Values
                                                                                                        .empty());
                                                                            });
                                                                }))
                                .build());
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            store.block.set(TaskStateRuntimeTest::hasState);
            var handle = engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
            store.await();
            var paused = engine.suspend(handle.id()).toCompletableFuture();
            eventually(() -> receipt.get().toCompletableFuture().isDone());
            assertThrows(ExecutionException.class, () -> receipt.get().toCompletableFuture().get());
            assertEquals(0, external.get());
            assertFalse(paused.isDone());
            store.release.countDown();
            paused.get(7, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> handle.completion().toCompletableFuture().get());
            assertInstanceOf(RunSuspendedException.class, failure.getCause());
            assertTrue(store.load(handle.id()).orElseThrow().suspended());
            assertFalse(handle.events().terminal());
            assertEquals(0, external.get());
        }
    }
}
