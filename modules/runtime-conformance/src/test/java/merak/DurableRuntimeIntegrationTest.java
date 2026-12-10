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

@Timeout(35)
class DurableRuntimeIntegrationTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder()
                    .workerThreads(2)
                    .maxActiveJobs(8)
                    .queueCapacity(32)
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
        return MerakJob.of(
                        "durable", graphs.publish("graph", "1", "handlers.1", graph, null).graph())
                .withTimeout(Duration.ofSeconds(25));
    }

    private static MerakEngine engine(BlockingStore store, GraphRegistry graphs) {
        return MerakEngine.createAndStart(
                CONFIG.toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, graphs))
                        .build());
    }

    private static WaitRequest request() {
        return new WaitRequest(
                "approval",
                Values.empty(),
                ConfigurationSchema.anyObject(),
                Duration.ofSeconds(20),
                1024);
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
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

    private static JobHandle submit(MerakEngine engine, MerakJob job) throws Exception {
        return engine.submitDurable(job).toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static void released(MerakEngine engine) {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.resourceStatistics().admittedNodes() == 0
                                && engine.resourceStatistics().retainedAttemptRecords() == 0
                                && engine.resourceStatistics().activeEventWaits() == 0
                                && engine.resourceStatistics().reservedNodeCells() == 0);
    }

    private static final class Gate {
        final Predicate<StoreCommit> matches;
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);

        Gate(Predicate<StoreCommit> matches) {
            this.matches = matches;
        }

        void await() throws Exception {
            assertTrue(entered.await(7, TimeUnit.SECONDS), "Commit gate not reached");
        }

        void open() {
            release.countDown();
        }
    }

    private static final class BlockingStore implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<Gate> gate = new AtomicReference<>();
        final AtomicReference<Gate> loadGate = new AtomicReference<>(),
                claimGate = new AtomicReference<>(),
                readGate = new AtomicReference<>();
        final AtomicReference<UnaryOperator<StoredRun>> loaded =
                new AtomicReference<>(UnaryOperator.identity());
        final AtomicBoolean failClaimBefore = new AtomicBoolean(),
                failClaimAfter = new AtomicBoolean();
        final AtomicReference<Predicate<StoreCommit>> failBefore = new AtomicReference<>(),
                failAfter = new AtomicReference<>();
        final Set<String> threads = ConcurrentHashMap.newKeySet();
        final AtomicInteger creates = new AtomicInteger(),
                initialCommits = new AtomicInteger(),
                closes = new AtomicInteger(),
                claims = new AtomicInteger(),
                loadsFinished = new AtomicInteger();

        BlockingStore() {
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(data);
        }

        Gate block(Predicate<StoreCommit> predicate) {
            var value = new Gate(predicate);
            gate.set(value);
            return value;
        }

        void called() {
            threads.add(Thread.currentThread().getName());
        }

        void pause(AtomicReference<Gate> target) {
            var barrier = target.getAndSet(null);
            if (barrier == null) return;
            barrier.entered.countDown();
            try {
                if (!barrier.release.await(8, TimeUnit.SECONDS))
                    throw new IllegalStateException("Storage test gate expired");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Storage test interrupted");
            }
        }

        @Override
        public void initialize() {
            called();
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun value) {
            called();
            creates.incrementAndGet();
            return delegate.create(value);
        }

        @Override
        public Optional<StoredRun> load(UUID id) {
            called();
            try {
                pause(loadGate);
                return delegate.load(id).map(loaded.get());
            } finally {
                loadsFinished.incrementAndGet();
            }
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            called();
            claims.incrementAndGet();
            pause(claimGate);
            if (failClaimBefore.getAndSet(false))
                throw new IllegalStateException("private_claim_failure");
            var result = delegate.claim(id, revision, epoch);
            if (failClaimAfter.getAndSet(false))
                throw new IllegalStateException("private_claim_failure");
            return result;
        }

        @Override
        public WriteResult commit(StoreCommit value) {
            if (value.expectedRevision() == -1) initialCommits.incrementAndGet();
            called();
            var barrier = gate.get();
            if (barrier != null
                    && barrier.matches.test(value)
                    && gate.compareAndSet(barrier, null)) {
                barrier.entered.countDown();
                try {
                    if (!barrier.release.await(8, TimeUnit.SECONDS))
                        throw new IllegalStateException("Commit test gate expired");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Commit test interrupted");
                }
            }
            var before = failBefore.get();
            if (before != null && before.test(value) && failBefore.compareAndSet(before, null))
                throw new IllegalStateException("private_store_message");
            var result = delegate.commit(value);
            var after = failAfter.get();
            if (after != null && after.test(value) && failAfter.compareAndSet(after, null))
                throw new IllegalStateException("private_store_message");
            return result;
        }

        @Override
        public boolean hasReceived(UUID id, UUID event) {
            called();
            pause(readGate);
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long after, int limit) {
            called();
            return delegate.pendingEvents(id, after, limit);
        }

        @Override
        public boolean acknowledge(UUID id, long epoch, UUID event) {
            called();
            return delegate.acknowledge(id, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID id, long epoch, long through, int limit) {
            called();
            return delegate.pruneAcknowledged(id, epoch, through, limit);
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            var pending = gate.getAndSet(null);
            if (pending != null) pending.open();
            delegate.close();
        }
    }

    @Test
    void publicDurableSubmitPersistsResultsOutboxAndUsesOnlyStorageThreads() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task(
                                                "root",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.setResult("answer", 42L);
                                                        }))
                                .build());
        try (var store = new BlockingStore()) {
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42L, result.result().get("answer", Long.class).get());
                assertEquals(1, calls.get());
                var stored = store.delegate.load(handle.id()).orElseThrow();
                assertEquals(RunState.SUCCEEDED, stored.state());
                assertFalse(stored.suspended());
                assertTrue(stored.revision() > 1);
                assertEquals(RunState.SUCCEEDED, handle.snapshot().orElseThrow().state());
                assertTrue(handle.events().terminal());
                var events = store.delegate.pendingEvents(handle.id(), 0, 128);
                assertFalse(events.isEmpty());
                assertEquals(
                        handle.events().lastSequence(), events.get(events.size() - 1).sequence());
                int commits = store.initialCommits.get();
                var memory =
                        engine.submit(
                                        MerakJob.of(
                                                "memory",
                                                ActorAgentGraph.builder()
                                                        .node(
                                                                "n",
                                                                List.of(),
                                                                () ->
                                                                        context ->
                                                                                context.setResult(
                                                                                        "ok", true))
                                                        .build()))
                                .await();
                assertTrue(memory.isSucceed());
                assertEquals(commits, store.initialCommits.get());
                released(engine);
                assertTrue(
                        store.threads.stream().allMatch(name -> name.startsWith("merak-storage-")),
                        () -> store.threads.toString());
            }
            assertEquals(0, store.closes.get());
            assertTrue(store.delegate.load(UUID.randomUUID()).isEmpty());
        }
    }

    @Test
    void dispatchAndPublishedSnapshotsWaitForCommitAndCancellationSuppressesStagedWork()
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task("root", () -> context -> calls.incrementAndGet()))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var gate =
                    store.block(
                            commit ->
                                    commit.outbox().stream()
                                            .anyMatch(
                                                    event ->
                                                            event.metadata()
                                                                    .get("state")
                                                                    .filter("QUEUED"::equals)
                                                                    .isPresent()));
            try {
                var handle = submit(engine, job);
                gate.await();
                assertEquals(0, calls.get());
                assertEquals(NodeState.READY, handle.nodeSnapshots().get("root").state());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                assertTrue(
                        handle.events().events().stream()
                                .noneMatch(event -> event.state().equals("QUEUED")));
                assertTrue(handle.cancel());
                gate.open();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertEquals(0, calls.get());
                assertEquals(
                        RunState.CANCELLED, store.delegate.load(handle.id()).orElseThrow().state());
                released(engine);
            } finally {
                gate.open();
            }
        }
    }

    @Test
    void acceptedReceiptWaitStateResultAndObserverEventsRemainCommittedTogether() throws Exception {
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var waitGate = store.block(commit -> commit.next().state() == RunState.WAITING);
            JobHandle handle;
            try {
                handle = submit(engine, job);
                waitGate.await();
                assertTrue(handle.waitSnapshots().isEmpty());
                assertFalse(
                        handle.events().events().stream()
                                .anyMatch(event -> event.state().equals("WAITING_EVENT")));
            } finally {
                waitGate.open();
            }
            var wait = waiting(handle);
            UUID eventId = UUID.randomUUID();
            var gate = store.block(commit -> commit.receivedEventIds().contains(eventId));
            try {
                var events = new CopyOnWriteArrayList<RunEvent>();
                var observer = handle.observe(events::add);
                var receipt =
                        handle.signal(wait.event(eventId, Values.empty())).toCompletableFuture();
                gate.await();
                assertFalse(receipt.isDone());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                assertEquals(
                        WaitSnapshot.Phase.WAITING,
                        handle.waitSnapshots().get(wait.waitId()).phase());
                assertFalse(store.delegate.hasReceived(handle.id(), eventId));
                assertFalse(handle.events().terminal());
                gate.open();
                assertEquals(
                        EventReceipt.Status.ACCEPTED, receipt.get(7, TimeUnit.SECONDS).status());
                assertTrue(handle.await().isSucceed());
                assertTrue(store.delegate.hasReceived(handle.id(), eventId));
                assertEquals(
                        WaitSnapshot.Phase.RESUMED,
                        handle.waitSnapshots().get(wait.waitId()).phase());
                eventually(observer::isClosed);
                assertTrue(
                        events.stream()
                                .anyMatch(
                                        value ->
                                                value.kind() == RunEvent.Kind.RUN_STATE
                                                        && value.state().equals("SUCCEEDED")));
                released(engine);
            } finally {
                gate.open();
            }
        }
    }

    @Test
    void topologyQueriesPublishOnlyTheSameConfirmedNodeStatesAsTheDurableHandle() throws Exception {
        var graphs = new GraphRegistry();
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task(
                                                "root",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    entered.countDown();
                                                                    return pending;
                                                                }))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var gate =
                    store.block(
                            commit ->
                                    commit.outbox().stream()
                                            .anyMatch(
                                                    event ->
                                                            event.metadata()
                                                                    .get("state")
                                                                    .filter("QUEUED"::equals)
                                                                    .isPresent()));
            try {
                var handle = submit(engine, job);
                gate.await();
                assertEquals(1, entered.getCount());
                var before = handle.topologySnapshot("/", -1).orElseThrow();
                assertEquals(NodeState.READY, before.active().get("root").node().state());
                assertEquals(
                        handle.nodeSnapshots().get("root"), before.active().get("root").node());
                assertSame(handle.plan().orElseThrow(), handle.effectivePlan("/").orElseThrow());
                assertTrue(handle.graphEvolutions(1, 256).operations().isEmpty());
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                handle.graphEvolutions(
                                        new GraphEvolutionCursor(handle.id(), 1), 1, 256));
                gate.open();
                assertTrue(entered.await(7, TimeUnit.SECONDS));
                eventually(
                        () -> handle.nodeSnapshots().get("root").state() == NodeState.ASYNC_WAIT);
                assertEquals(
                        NodeState.ASYNC_WAIT,
                        handle.topologySnapshot("/", -1)
                                .orElseThrow()
                                .active()
                                .get("root")
                                .node()
                                .state());
                assertEquals(NodeState.READY, before.active().get("root").node().state());
                pending.complete(TaskOutcome.result(Values.of("answer", 42)));
                assertTrue(handle.await().isSucceed());
                assertEquals(
                        NodeState.SUCCEEDED,
                        handle.topologySnapshot("/", -1)
                                .orElseThrow()
                                .active()
                                .get("root")
                                .node()
                                .state());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> handle.topologySnapshots().clear());
                released(engine);
            } finally {
                gate.open();
                pending.complete(TaskOutcome.empty());
            }
        }
    }

    @Test
    void publicSuspendAndResumeUseSameRunWaitAndAttemptWithoutRepeatingTasks() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .node(
                                        "next",
                                        List.of("wait"),
                                        task(
                                                "next",
                                                () ->
                                                        context ->
                                                                context.setResult(
                                                                        "answer",
                                                                        WaitResult.from(
                                                                                        context
                                                                                                .input(
                                                                                                        "wait"))
                                                                                .payload()
                                                                                .require(
                                                                                        "answer",
                                                                                        Integer
                                                                                                .class))))
                                .build());
        try (var store = new BlockingStore()) {
            UUID id;
            WaitSnapshot original;
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                id = handle.id();
                original = waiting(handle);
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var suspended =
                        assertThrows(
                                ExecutionException.class,
                                () -> handle.completion().toCompletableFuture().get());
                assertInstanceOf(RunSuspendedException.class, suspended.getCause());
                var stored = store.delegate.load(id).orElseThrow();
                assertTrue(stored.suspended());
                assertEquals(RunState.WAITING, stored.state());
                assertEquals(RunState.WAITING, handle.snapshot().orElseThrow().state());
                released(engine);
            }
            try (var engine = engine(store, graphs)) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(original.waitId(), wait.waitId());
                assertEquals(original.attempt().id(), wait.attempt().id());
                assertEquals(2, wait.attempt().ownerEpoch());
                assertEquals(1, calls.get());
                assertThrows(IllegalStateException.class, () -> engine.resume(id));
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(original.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.of("answer", 42)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                assertEquals(1, calls.get());
                assertFalse(store.delegate.load(id).orElseThrow().suspended());
                released(engine);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedOrUnknownCommitNeverPublishesAcceptanceOrSuccess(boolean afterCommit)
            throws Exception {
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var handle = submit(engine, job);
            var wait = waiting(handle);
            UUID eventId = UUID.randomUUID();
            var selector =
                    (Predicate<StoreCommit>) commit -> commit.receivedEventIds().contains(eventId);
            (afterCommit ? store.failAfter : store.failBefore).set(selector);
            var receipt = handle.signal(wait.event(eventId, Values.empty())).toCompletableFuture();
            var rejected =
                    assertThrows(ExecutionException.class, () -> receipt.get(7, TimeUnit.SECONDS));
            var failure = assertInstanceOf(DurabilityException.class, rejected.getCause());
            assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, failure.reason());
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private_store_message"));
            var completion =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            assertInstanceOf(DurabilityException.class, completion.getCause());
            assertEquals(
                    WaitSnapshot.Phase.WAITING, handle.waitSnapshots().get(wait.waitId()).phase());
            assertFalse(handle.events().terminal());
            assertEquals(afterCommit, store.delegate.hasReceived(handle.id(), eventId));
            assertEquals(
                    afterCommit ? RunState.SUCCEEDED : RunState.WAITING,
                    store.delegate.load(handle.id()).orElseThrow().state());
            released(engine);
        }
    }

    @Test
    void durablePreflightRejectsAnonymousAndUnknownGraphsBeforeAnyTaskFactory() throws Exception {
        var graphs = new GraphRegistry();
        var factories = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "n",
                                List.of(),
                                () -> {
                                    factories.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.submitDurable(MerakJob.of("invalid", graph))
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            assertEquals(
                    DurabilityException.Reason.PREFLIGHT,
                    assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
            assertEquals(0, factories.get());
            assertEquals(0, store.creates.get());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop", "nested"})
    void publicDurableDynamicTreesResumeWithoutRepeatingCompletedChildrenOrIterations(String mode)
            throws Exception {
        var graphs = new GraphRegistry();
        var parents = new AtomicInteger();
        var waits = new AtomicInteger();
        var finishes = new AtomicInteger();
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                task(
                                        "wait",
                                        () ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    context.requestEventWait(request());
                                                }))
                        .node(
                                "finish",
                                List.of("wait"),
                                task(
                                        "finish",
                                        () ->
                                                context -> {
                                                    finishes.incrementAndGet();
                                                    int n =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1;
                                                    if (mode.equals("fanout"))
                                                        context.setResult("answer", n);
                                                    else
                                                        (n == 3
                                                                        ? LoopStep.finish(
                                                                                Values.of("n", n),
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42))
                                                                        : LoopStep.next(
                                                                                Values.of("n", n)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                }))
                        .build();
        var loop =
                new LoopDefinition("rounds", body, new LoopLimits(5, 20, 4, 4096, 1, 4096, 16000));
        ActorAgentGraph graph;
        if (mode.equals("loop"))
            graph =
                    ActorAgentGraph.builder()
                            .loopNode(
                                    "parent",
                                    List.of(),
                                    loop,
                                    task(
                                            "parent",
                                            () ->
                                                    context -> {
                                                        parents.incrementAndGet();
                                                        context.requestLoop(
                                                                new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        java.util.Optional
                                                                                .empty()));
                                                    }))
                            .build();
        else {
            var child =
                    mode.equals("fanout")
                            ? body
                            : ActorAgentGraph.builder()
                                    .loopNode(
                                            "loop",
                                            List.of(),
                                            loop,
                                            task(
                                                    "loop",
                                                    () ->
                                                            context ->
                                                                    context.requestLoop(
                                                                            new LoopRequest(
                                                                                    "rounds",
                                                                                    Values.of(
                                                                                            "n", 0),
                                                                                    java.util
                                                                                            .Optional
                                                                                            .empty()))))
                                    .build();
            var definition =
                    new FanOutDefinition(
                            "items",
                            child,
                            new FanOutLimits(5, 40, 6, 1, 16000, 64000),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            graph =
                    ActorAgentGraph.builder()
                            .fanOutNode(
                                    "parent",
                                    List.of(),
                                    definition,
                                    task(
                                            "parent",
                                            () ->
                                                    context -> {
                                                        parents.incrementAndGet();
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "a",
                                                                                        Values.of(
                                                                                                "n",
                                                                                                0)),
                                                                                new FanOutItem(
                                                                                        "b",
                                                                                        Values.of(
                                                                                                "n",
                                                                                                1)))));
                                                    }))
                            .build();
        }
        var job = job(graphs, graph);
        UUID id;
        UUID savedWait;
        long lastSequence;
        try (var store = new BlockingStore()) {
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                var first = waiting(handle);
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(first.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                eventually(
                        () ->
                                handle.waitSnapshots().values().stream()
                                        .anyMatch(
                                                wait ->
                                                        wait.phase() == WaitSnapshot.Phase.WAITING
                                                                && !wait.waitId()
                                                                        .equals(first.waitId())));
                savedWait = waiting(handle).waitId();
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                lastSequence = handle.events().lastSequence();
                released(engine);
            }
            try (var engine = engine(store, graphs)) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                assertEquals(savedWait, waiting(handle).waitId());
                var sent = new HashSet<UUID>();
                var completion = handle.completion().toCompletableFuture();
                assertTimeoutPreemptively(
                        Duration.ofSeconds(12),
                        () -> {
                            while (!completion.isDone()) {
                                for (var wait : handle.waitSnapshots().values())
                                    if (wait.phase() == WaitSnapshot.Phase.WAITING
                                            && sent.add(wait.waitId()))
                                        assertEquals(
                                                EventReceipt.Status.ACCEPTED,
                                                handle.signal(
                                                                wait.event(
                                                                        UUID.randomUUID(),
                                                                        Values.empty()))
                                                        .toCompletableFuture()
                                                        .get(7, TimeUnit.SECONDS)
                                                        .status());
                                Thread.sleep(1);
                            }
                        });
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                int expected = mode.equals("fanout") ? 2 : mode.equals("loop") ? 3 : 6;
                assertEquals(1, parents.get());
                assertEquals(expected, waits.get());
                assertEquals(expected, finishes.get());
                assertTrue(handle.events().lastSequence() > lastSequence);
                assertEquals(RunState.SUCCEEDED, store.delegate.load(id).orElseThrow().state());
                if (mode.equals("loop")) {
                    var value = LoopResult.from(result.outputs().get("parent"));
                    assertEquals(3, value.iterations());
                    assertEquals(2, value.droppedHistory());
                } else
                    assertEquals(
                            List.of("a", "b"),
                            FanOutResult.from(result.outputs().get("parent")).items().stream()
                                    .map(FanOutResult.Item::key)
                                    .toList());
                released(engine);
            }
        }
    }

    @Test
    void persistedEventIdCannotConsumeALaterWaitAfterPublicResume() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "first",
                                        List.of(),
                                        task(
                                                "first",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .node(
                                        "second",
                                        List.of("first"),
                                        task(
                                                "second",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .build());
        UUID event = UUID.randomUUID(), id;
        try (var store = new BlockingStore()) {
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                var first = waiting(handle);
                id = handle.id();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(first.event(event, Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                eventually(
                        () ->
                                handle.waitSnapshots().values().stream()
                                        .anyMatch(
                                                wait ->
                                                        wait.phase() == WaitSnapshot.Phase.WAITING
                                                                && !wait.waitId()
                                                                        .equals(first.waitId())));
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            try (var engine = engine(store, graphs)) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var second = waiting(handle);
                var before = store.delegate.load(id).orElseThrow();
                assertEquals(
                        EventReceipt.Status.DUPLICATE,
                        handle.signal(second.event(event, Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(before, store.delegate.load(id).orElseThrow());
                assertFalse(handle.completion().toCompletableFuture().isDone());
                assertEquals(
                        WaitSnapshot.Phase.WAITING,
                        handle.waitSnapshots().get(second.waitId()).phase());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(second.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertTrue(handle.await().isSucceed());
                assertEquals(2, calls.get());
                released(engine);
            }
        }
    }

    @Test
    void newEngineClaimsSameOwnerAndOldCommitCannotPublishOrDispatchSuccessor() throws Exception {
        var graphs = new GraphRegistry();
        var successors = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .node(
                                        "next",
                                        List.of("wait"),
                                        task("next", () -> context -> successors.incrementAndGet()))
                                .build());
        try (var store = new BlockingStore();
                var oldEngine = engine(store, graphs);
                var newEngine = engine(store, graphs)) {
            var old = submit(oldEngine, job);
            var oldWait = waiting(old);
            var oldEvent = UUID.randomUUID();
            var gate = store.block(commit -> commit.receivedEventIds().contains(oldEvent));
            try {
                var oldReceipt =
                        old.signal(oldWait.event(oldEvent, Values.empty())).toCompletableFuture();
                gate.await();
                var current =
                        newEngine.resume(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var currentWait = waiting(current);
                assertEquals(2, currentWait.attempt().ownerEpoch());
                gate.open();
                var rejected =
                        assertThrows(
                                ExecutionException.class,
                                () -> oldReceipt.get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.CONFLICT,
                        assertInstanceOf(DurabilityException.class, rejected.getCause()).reason());
                assertThrows(
                        ExecutionException.class,
                        () -> old.completion().toCompletableFuture().get(7, TimeUnit.SECONDS));
                assertEquals(0, successors.get());
                assertFalse(store.delegate.hasReceived(old.id(), oldEvent));
                released(oldEngine);
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        current.signal(oldWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        current.signal(currentWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertTrue(current.await().isSucceed());
                assertEquals(1, successors.get());
                released(newEngine);
            } finally {
                gate.open();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preparingSharesAdmissionLimitAndLateLoadCannotClaimAfterTimeout(boolean claimStarted)
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .build());
        try (var store = new BlockingStore()) {
            UUID id;
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                waiting(handle);
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            var config =
                    merak.RuntimeTestConfiguration.builder()
                            .workerThreads(2)
                            .maxActiveJobs(1)
                            .queueCapacity(32)
                            .build();
            var options =
                    new DurabilityOptions(store, graphs, 2, 32, 64, 128, Duration.ofSeconds(1));
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var barrier = new Gate(commit -> true);
                (claimStarted ? store.claimGate : store.loadGate).set(barrier);
                int claimsBefore = store.claims.get(), loadsBefore = store.loadsFinished.get();
                try {
                    var pending = engine.resume(id).toCompletableFuture();
                    barrier.await();
                    assertThrows(
                            RejectedExecutionException.class,
                            () ->
                                    engine.submit(
                                            MerakJob.of(
                                                    "memory",
                                                    ActorAgentGraph.builder()
                                                            .node(
                                                                    "n",
                                                                    List.of(),
                                                                    () -> context -> {})
                                                            .build())));
                    assertThrows(RejectedExecutionException.class, () -> engine.submitDurable(job));
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> pending.get(4, TimeUnit.SECONDS));
                    assertEquals(
                            claimStarted
                                    ? DurabilityException.Reason.UNKNOWN_COMMIT
                                    : DurabilityException.Reason.UNAVAILABLE,
                            assertInstanceOf(DurabilityException.class, failure.getCause())
                                    .reason());
                    var memoryStage = new CompletableFuture<TaskOutcome>();
                    var memory =
                            engine.submit(
                                    MerakJob.of(
                                            "occupy",
                                            ActorAgentGraph.builder()
                                                    .node(
                                                            "n",
                                                            List.of(),
                                                            () ->
                                                                    (AsyncTask)
                                                                            context -> memoryStage)
                                                    .build()));
                    barrier.open();
                    eventually(() -> store.loadsFinished.get() > loadsBefore);
                    eventually(() -> engine.resourceStatistics().admittedNodes() == 1);
                    assertEquals(1, engine.activeJobCount());
                    assertEquals(1, calls.get());
                    assertEquals(claimsBefore + (claimStarted ? 1 : 0), store.claims.get());
                    eventually(
                            () ->
                                    store.delegate.load(id).orElseThrow().ownerEpoch()
                                            == (claimStarted ? 2 : 1));
                    memoryStage.complete(TaskOutcome.result(Values.empty()));
                    assertTrue(memory.await().isSucceed());
                    released(engine);
                } finally {
                    barrier.open();
                }
            }
        }
    }

    @Test
    void invalidCheckpointIsRejectedBeforeClaimAndTerminalRunsCannotBeRestarted() throws Exception {
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var handle = submit(engine, job);
            waiting(handle);
            engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            released(engine);
            var saved = store.delegate.load(handle.id()).orElseThrow();
            store.loaded.set(
                    run ->
                            new StoredRun(
                                    run.runId(),
                                    run.revision(),
                                    run.ownerEpoch(),
                                    run.graph(),
                                    new TaskReference("missing", "2"),
                                    run.createdAt(),
                                    run.deadline(),
                                    run.state(),
                                    run.suspended(),
                                    run.checkpoint()));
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
            released(engine);
            store.loaded.set(UnaryOperator.identity());
            var restored =
                    engine.resume(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var wait = waiting(restored);
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    restored.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertTrue(restored.await().isSucceed());
            released(engine);
            var terminal =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.resume(handle.id())
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            assertEquals(
                    DurabilityException.Reason.TERMINAL_RUN,
                    assertInstanceOf(DurabilityException.class, terminal.getCause()).reason());
            released(engine);
        }
    }

    @Test
    void firstDurableHandleIsNotAcceptedUntilItsInitialTransactionIsConfirmed() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task("root", () -> context -> calls.incrementAndGet()))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var gate = store.block(commit -> true);
            try {
                var pending = engine.submitDurable(job).toCompletableFuture();
                gate.await();
                assertFalse(pending.isDone());
                assertEquals(0, calls.get());
                assertEquals(0, store.creates.get());
                assertEquals(1, store.initialCommits.get());
                gate.open();
                var handle = pending.get(7, TimeUnit.SECONDS);
                assertTrue(handle.await().isSucceed());
                assertEquals(1, calls.get());
                released(engine);
            } finally {
                gate.open();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timedOutStoreReadOrWriteNeverPublishesLateAcceptance(boolean writing) throws Exception {
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .build());
        try (var store = new BlockingStore();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                new DurabilityOptions(
                                                        store,
                                                        graphs,
                                                        2,
                                                        32,
                                                        64,
                                                        128,
                                                        Duration.ofSeconds(1)))
                                        .build())) {
            var handle = submit(engine, job);
            var wait = waiting(handle);
            var event = UUID.randomUUID();
            var gate =
                    writing
                            ? store.block(commit -> commit.receivedEventIds().contains(event))
                            : new Gate(commit -> true);
            if (!writing) store.readGate.set(gate);
            try {
                var receipt =
                        handle.signal(wait.event(event, Values.empty())).toCompletableFuture();
                gate.await();
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> receipt.get(4, TimeUnit.SECONDS));
                assertEquals(
                        writing
                                ? DurabilityException.Reason.UNKNOWN_COMMIT
                                : DurabilityException.Reason.UNAVAILABLE,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertThrows(
                        ExecutionException.class,
                        () -> handle.completion().toCompletableFuture().get(4, TimeUnit.SECONDS));
                assertEquals(
                        WaitSnapshot.Phase.WAITING,
                        handle.waitSnapshots().get(wait.waitId()).phase());
                assertFalse(handle.events().terminal());
                released(engine);
                gate.open();
                if (writing) eventually(() -> store.delegate.hasReceived(handle.id(), event));
                assertFalse(handle.events().terminal());
                assertEquals(
                        WaitSnapshot.Phase.WAITING,
                        handle.waitSnapshots().get(wait.waitId()).phase());
            } finally {
                gate.open();
            }
        }
    }

    @Test
    void closeCancelsAndPersistsRatherThanSilentlySuspendingAnActiveDurableRun() throws Exception {
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request())))
                                .build());
        try (var store = new BlockingStore()) {
            JobHandle handle;
            try (var engine = engine(store, graphs)) {
                handle = submit(engine, job);
                waiting(handle);
            }
            var stored = store.delegate.load(handle.id()).orElseThrow();
            assertEquals(RunState.CANCELLED, stored.state());
            assertFalse(stored.suspended());
            assertEquals(RunState.CANCELLED, handle.snapshot().orElseThrow().state());
            assertTrue(handle.events().terminal());
            assertEquals(0, store.closes.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"job", "wait", "attempt"})
    void publicResumeConsumesDowntimeAndNeverResetsRunWaitOrAttemptDeadline(String dimension)
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var limit = Duration.ofSeconds(2);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "wait",
                                List.of(),
                                new NodeExecutionPolicy(
                                        dimension.equals("attempt") ? limit : Duration.ZERO,
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                task(
                                        "wait",
                                        () ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "approval",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    dimension.equals("wait")
                                                                            ? limit
                                                                            : Duration.ofSeconds(
                                                                                    20),
                                                                    1024));
                                                }))
                        .build();
        var job =
                job(graphs, graph)
                        .withTimeout(dimension.equals("job") ? limit : Duration.ofSeconds(25));
        UUID id;
        try (var store = new BlockingStore()) {
            java.time.Instant expiredAfter;
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                var wait = waiting(handle);
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                expiredAfter =
                        dimension.equals("job")
                                ? store.delegate.load(id).orElseThrow().deadline().orElseThrow()
                                : dimension.equals("wait")
                                        ? wait.expiresAt()
                                        : java.time.Instant.now().plus(limit);
                released(engine);
            }
            var expiration = expiredAfter;
            eventually(() -> !expiration.isAfter(java.time.Instant.now()));
            try (var engine = engine(store, graphs)) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var result = handle.await();
                assertFalse(result.isSucceed());
                assertEquals(1, calls.get());
                if (dimension.equals("job"))
                    assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
                else if (dimension.equals("wait"))
                    assertInstanceOf(EventWaitTimeoutException.class, result.cause());
                else assertInstanceOf(AttemptTimeoutException.class, result.cause());
                assertTrue(store.delegate.load(id).orElseThrow().state().terminal());
                released(engine);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeFencesPreparingResumeAndCompletesItsReceiptBeforeStorageReturns(boolean claimStarted)
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .build());
        try (var store = new BlockingStore()) {
            UUID id;
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                waiting(handle);
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            var config = CONFIG.toBuilder().closeTimeoutMillis(2000).build();
            var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            new DurabilityOptions(
                                                    store,
                                                    graphs,
                                                    2,
                                                    32,
                                                    64,
                                                    128,
                                                    Duration.ofSeconds(20)))
                                    .build());
            var barrier = new Gate(commit -> true);
            (claimStarted ? store.claimGate : store.loadGate).set(barrier);
            var closer = Executors.newSingleThreadExecutor();
            Future<?> closed = null;
            try {
                var pending = engine.resume(id).toCompletableFuture();
                barrier.await();
                closed = closer.submit(engine::close);
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> pending.get(1, TimeUnit.SECONDS));
                assertEquals(
                        claimStarted
                                ? DurabilityException.Reason.UNKNOWN_COMMIT
                                : DurabilityException.Reason.UNAVAILABLE,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertFalse(closed.isDone());
                barrier.open();
                closed.get(5, TimeUnit.SECONDS);
                assertEquals(claimStarted ? 1 : 0, store.claims.get());
                assertEquals(
                        claimStarted ? 2 : 1, store.delegate.load(id).orElseThrow().ownerEpoch());
                assertEquals(1, calls.get());
                assertEquals(0, engine.activeJobCount());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
                assertEquals(0, store.closes.get());
            } finally {
                barrier.open();
                if (closed != null)
                    try {
                        closed.get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException ignored) {
                    }
                closer.shutdownNow();
                engine.close();
            }
        }
    }

    @Test
    void lateCallbackFromTimedOutPreparationCannotRemoveNewAdmissionForSameRun() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .build());
        try (var store = new BlockingStore()) {
            UUID id;
            try (var engine = engine(store, graphs)) {
                var handle = submit(engine, job);
                waiting(handle);
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                released(engine);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder().maxActiveJobs(1).build().toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            new DurabilityOptions(
                                                    store,
                                                    graphs,
                                                    1,
                                                    32,
                                                    64,
                                                    128,
                                                    Duration.ofSeconds(1)))
                                    .build())) {
                var firstGate = new Gate(commit -> true);
                var secondGate = new Gate(commit -> true);
                store.loadGate.set(firstGate);
                try {
                    var first = engine.resume(id).toCompletableFuture();
                    firstGate.await();
                    assertThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS));
                    store.claimGate.set(secondGate);
                    var second = engine.resume(id).toCompletableFuture();
                    firstGate.open();
                    secondGate.await();
                    assertThrows(
                            RejectedExecutionException.class,
                            () ->
                                    engine.submit(
                                            MerakJob.of(
                                                    "memory",
                                                    ActorAgentGraph.builder()
                                                            .node(
                                                                    "n",
                                                                    List.of(),
                                                                    () -> context -> {})
                                                            .build())));
                    secondGate.open();
                    var handle = second.get(7, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(1, store.claims.get());
                    assertEquals(1, calls.get());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                                    .status());
                    assertTrue(handle.await().isSucceed());
                    released(engine);
                } finally {
                    firstGate.open();
                    secondGate.open();
                }
            }
        }
    }

    @Test
    void wideExpansionOverEventBatchLimitNeverDispatchesUncommittedChildFactories()
            throws Exception {
        var graphs = new GraphRegistry();
        var parents = new AtomicInteger();
        var children = new AtomicInteger();
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "child",
                                List.of(),
                                task(
                                        "child",
                                        () -> {
                                            children.incrementAndGet();
                                            return context -> context.setResult("answer", 42);
                                        }))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                task(
                                        "scatter",
                                        () ->
                                                context -> {
                                                    parents.incrementAndGet();
                                                    context.requestFanOut(
                                                            new FanOutRequest(
                                                                    "items",
                                                                    java.util.stream.IntStream
                                                                            .range(0, 17)
                                                                            .mapToObj(
                                                                                    index ->
                                                                                            new FanOutItem(
                                                                                                    "item-"
                                                                                                            + index,
                                                                                                    Values
                                                                                                            .empty()))
                                                                            .toList()));
                                                }))
                        .build();
        var job = job(graphs, graph);
        try (var store = new BlockingStore();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                new DurabilityOptions(
                                                        store,
                                                        graphs,
                                                        2,
                                                        32,
                                                        64,
                                                        16,
                                                        Duration.ofSeconds(10)))
                                        .build())) {
            var handle = submit(engine, job);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            assertEquals(
                    DurabilityException.Reason.OVERLOADED,
                    assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
            assertEquals(1, parents.get());
            assertEquals(0, children.get());
            var saved = store.delegate.load(handle.id()).orElseThrow();
            assertFalse(saved.state().terminal());
            assertTrue(handle.fanOutSnapshots().isEmpty());
            assertEquals(1, engine.metrics().control().durableOwnerFailures());
            assertEquals(0, engine.metrics().terminalCounts().get(MerakJobResult.Status.FAILED));
            assertEquals(
                    1,
                    ((List<?>) saved.checkpoint().require("owner", Map.class).get("scopes"))
                            .size());
            assertTrue(
                    store.delegate.pendingEvents(handle.id(), 0, 128).stream()
                            .noneMatch(
                                    event ->
                                            event.metadata()
                                                    .get("state")
                                                    .filter("CHILD_WAIT"::equals)
                                                    .isPresent()));
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void storedMessageBufferEitherDrainsInOrderOrFailsClosedWithoutConsumingAnUncommittedEvent(
            boolean overflow) throws Exception {
        var graphs = new GraphRegistry();
        var waits = new AtomicInteger();
        var tails = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                task(
                                        "wait",
                                        () ->
                                                context -> {
                                                    waits.incrementAndGet();
                                                    context.requestEventWait(request());
                                                }))
                        .node(
                                "tail",
                                List.of("wait"),
                                task(
                                        "tail",
                                        () ->
                                                context -> {
                                                    tails.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                }))
                        .build();
        var job = job(graphs, graph);
        try (var store = new BlockingStore();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                new DurabilityOptions(
                                                        store,
                                                        graphs,
                                                        2,
                                                        32,
                                                        8,
                                                        128,
                                                        Duration.ofSeconds(10)))
                                        .build())) {
            var handle = submit(engine, job);
            var wait = waiting(handle);
            var before = store.delegate.load(handle.id()).orElseThrow();
            var barrier = new Gate(commit -> true);
            store.readGate.set(barrier);
            var events = new ArrayList<WaitEvent>();
            var receipts = new ArrayList<CompletableFuture<EventReceipt>>();
            try {
                var first = wait.event(UUID.randomUUID(), Values.empty());
                events.add(first);
                receipts.add(handle.signal(first).toCompletableFuture());
                barrier.await();
                for (int index = 0; index < (overflow ? 16 : 2); index++) {
                    var event = wait.event(UUID.randomUUID(), Values.empty());
                    events.add(event);
                    receipts.add(handle.signal(event).toCompletableFuture());
                }
                if (overflow) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            handle.completion()
                                                    .toCompletableFuture()
                                                    .get(6, TimeUnit.SECONDS));
                    assertEquals(
                            DurabilityException.Reason.OVERLOADED,
                            assertInstanceOf(DurabilityException.class, failure.getCause())
                                    .reason());
                    assertEquals(before, store.delegate.load(handle.id()).orElseThrow());
                    assertEquals(
                            WaitSnapshot.Phase.WAITING,
                            handle.waitSnapshots().get(wait.waitId()).phase());
                    assertEquals(0, tails.get());
                    for (var receipt : receipts)
                        try {
                            assertEquals(
                                    EventReceipt.Status.TERMINAL,
                                    receipt.get(1, TimeUnit.SECONDS).status());
                        } catch (ExecutionException error) {
                            assertEquals(
                                    DurabilityException.Reason.OVERLOADED,
                                    assertInstanceOf(DurabilityException.class, error.getCause())
                                            .reason());
                        }
                    released(engine);
                    barrier.open();
                    var restored =
                            engine.resume(handle.id())
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS);
                    var current = waiting(restored);
                    assertEquals(wait.waitId(), current.waitId());
                    assertEquals(1, waits.get());
                    for (var event : events)
                        assertFalse(store.delegate.hasReceived(handle.id(), event.eventId()));
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            restored.signal(current.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                                    .status());
                    assertEquals(42, restored.await().result().get("answer", Integer.class).get());
                } else {
                    assertTrue(receipts.stream().noneMatch(CompletableFuture::isDone));
                    assertEquals(before, store.delegate.load(handle.id()).orElseThrow());
                    barrier.open();
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            receipts.get(0).get(7, TimeUnit.SECONDS).status());
                    assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                    for (var receipt : receipts.subList(1, receipts.size()))
                        assertEquals(
                                EventReceipt.Status.TERMINAL,
                                receipt.get(1, TimeUnit.SECONDS).status());
                    assertTrue(store.delegate.hasReceived(handle.id(), first.eventId()));
                    for (var event : events.subList(1, events.size()))
                        assertFalse(store.delegate.hasReceived(handle.id(), event.eventId()));
                }
                assertEquals(1, tails.get());
                released(engine);
            } finally {
                barrier.open();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationObservedDuringEventCommitWinsOverAnUncommittedSuspendAndSuppressesQueuedTail(
            boolean suspendFirst) throws Exception {
        var graphs = new GraphRegistry();
        var started = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var tails = new AtomicInteger();
        var pending = new CompletableFuture<TaskOutcome>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                task("wait", () -> context -> context.requestEventWait(request())))
                        .node(
                                "hold",
                                List.of(),
                                task(
                                        "hold",
                                        () ->
                                                new AsyncTask() {
                                                    @Override
                                                    public CompletionStage<TaskOutcome>
                                                            executeAsync(AsyncTaskContext context) {
                                                        context.onCancellation(
                                                                () -> {
                                                                    context
                                                                            .acknowledgeCancellation();
                                                                    cancelled.countDown();
                                                                });
                                                        started.countDown();
                                                        return pending;
                                                    }

                                                    @Override
                                                    public void postExecute(
                                                            MerakTaskContext context) {
                                                        posts.incrementAndGet();
                                                    }
                                                }))
                        .node(
                                "tail",
                                List.of("wait"),
                                task("tail", () -> context -> tails.incrementAndGet()))
                        .build();
        var job = job(graphs, graph);
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var handle = submit(engine, job);
            var wait = waiting(handle);
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var event = wait.event(UUID.randomUUID(), Values.empty());
            var barrier =
                    store.block(commit -> commit.receivedEventIds().contains(event.eventId()));
            try {
                var receipt = handle.signal(event).toCompletableFuture();
                barrier.await();
                CompletionStage<Void> suspended;
                if (suspendFirst) {
                    suspended = engine.suspend(handle.id());
                    assertTrue(handle.cancel());
                } else {
                    assertTrue(handle.cancel());
                    suspended = engine.suspend(handle.id());
                }
                assertTrue(
                        cancelled.await(5, TimeUnit.SECONDS),
                        "Owner must observe cancellation before storage is released");
                assertFalse(receipt.isDone());
                barrier.open();
                assertEquals(
                        EventReceipt.Status.ACCEPTED, receipt.get(7, TimeUnit.SECONDS).status());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertThrows(
                        ExecutionException.class,
                        () -> suspended.toCompletableFuture().get(7, TimeUnit.SECONDS));
                assertEquals(0, tails.get());
                eventually(() -> posts.get() == 1);
                var saved = store.delegate.load(handle.id()).orElseThrow();
                assertEquals(RunState.CANCELLED, saved.state());
                assertFalse(saved.suspended());
                assertTrue(store.delegate.hasReceived(handle.id(), event.eventId()));
                released(engine);
                var nodes = handle.nodeSnapshots();
                var events = handle.events();
                pending.complete(TaskOutcome.result(Values.of("late", 999)));
                assertEquals(nodes, handle.nodeSnapshots());
                assertEquals(events, handle.events());
            } finally {
                barrier.open();
                pending.complete(TaskOutcome.empty());
            }
        }
    }

    @Test
    void alreadyCapturedSuspendCommitWinsOverALaterLocalCancelAndCanResumeItsOriginalWait()
            throws Exception {
        var graphs = new GraphRegistry();
        var started = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var pending = new CompletableFuture<TaskOutcome>();
        var policy =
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
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                task("wait", () -> context -> context.requestEventWait(request())))
                        .policyNode(
                                "hold",
                                List.of(),
                                policy,
                                task(
                                        "hold",
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            if (calls.incrementAndGet() > 1)
                                                                return CompletableFuture
                                                                        .completedStage(
                                                                                TaskOutcome.result(
                                                                                        Values.of(
                                                                                                "answer",
                                                                                                42)));
                                                            context.onCancellation(
                                                                    () -> {
                                                                        context
                                                                                .acknowledgeCancellation();
                                                                        cancelled.countDown();
                                                                    });
                                                            started.countDown();
                                                            return pending;
                                                        }))
                        .build();
        var job = job(graphs, graph);
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var handle = submit(engine, job);
            var original = waiting(handle);
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var barrier = store.block(commit -> commit.next().suspended());
            try {
                var paused = engine.suspend(handle.id()).toCompletableFuture();
                barrier.await();
                assertTrue(handle.cancel());
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                barrier.open();
                paused.get(7, TimeUnit.SECONDS);
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        handle.completion()
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertInstanceOf(RunSuspendedException.class, failure.getCause());
                var saved = store.delegate.load(handle.id()).orElseThrow();
                assertTrue(saved.suspended());
                assertFalse(saved.state().terminal());
                released(engine);
                assertFalse(handle.cancel());
                var restored =
                        engine.resume(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var current = waiting(restored);
                assertEquals(original.waitId(), current.waitId());
                assertEquals(2, current.attempt().ownerEpoch());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        restored.signal(current.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(42, restored.await().result().get("answer", Integer.class).get());
                assertEquals(2, calls.get());
                assertFalse(store.delegate.load(handle.id()).orElseThrow().suspended());
                released(engine);
            } finally {
                barrier.open();
                pending.complete(TaskOutcome.empty());
            }
        }
    }

    @Test
    void concurrentCompletionAndSuspendAlwaysAgreeWithTheCommittedWinnerAcrossSixteenRuns()
            throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 16; round++) {
                var graphs = new GraphRegistry();
                var started = new CountDownLatch(1);
                var pending = new CompletableFuture<TaskOutcome>();
                var calls = new AtomicInteger();
                var policy =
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
                var graph =
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "read",
                                        List.of(),
                                        policy,
                                        task(
                                                "read",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    if (calls.incrementAndGet()
                                                                            == 1) {
                                                                        started.countDown();
                                                                        return pending;
                                                                    }
                                                                    return CompletableFuture
                                                                            .completedStage(
                                                                                    TaskOutcome
                                                                                            .result(
                                                                                                    Values
                                                                                                            .of(
                                                                                                                    "answer",
                                                                                                                    42)));
                                                                }))
                                .build();
                var job = job(graphs, graph);
                try (var store = new BlockingStore();
                        var engine = engine(store, graphs)) {
                    var handle = submit(engine, job);
                    assertTrue(started.await(5, TimeUnit.SECONDS));
                    var gate = new CountDownLatch(1);
                    var pause =
                            racers.submit(
                                    () -> {
                                        gate.await();
                                        try {
                                            return engine.suspend(handle.id());
                                        } catch (IllegalArgumentException ended) {
                                            return null;
                                        }
                                    });
                    var finish =
                            racers.submit(
                                    () -> {
                                        gate.await();
                                        return pending.complete(
                                                TaskOutcome.result(Values.of("answer", 42)));
                                    });
                    gate.countDown();
                    var paused = pause.get(5, TimeUnit.SECONDS);
                    assertTrue(finish.get(5, TimeUnit.SECONDS));
                    boolean suspended = false;
                    try {
                        assertEquals(
                                42,
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(7, TimeUnit.SECONDS)
                                        .result()
                                        .get("answer", Integer.class)
                                        .get());
                    } catch (ExecutionException failure) {
                        assertInstanceOf(RunSuspendedException.class, failure.getCause());
                        suspended = true;
                    }
                    released(engine);
                    var saved = store.delegate.load(handle.id()).orElseThrow();
                    assertEquals(suspended, saved.suspended());
                    if (suspended) {
                        assertNotNull(paused);
                        paused.toCompletableFuture().get(5, TimeUnit.SECONDS);
                        assertFalse(saved.state().terminal());
                        int expectedCalls =
                                ((List<?>)
                                                        saved.checkpoint()
                                                                .require("owner", Map.class)
                                                                .get("pending"))
                                                .isEmpty()
                                        ? 2
                                        : 1;
                        var restored =
                                engine.resume(handle.id())
                                        .toCompletableFuture()
                                        .get(7, TimeUnit.SECONDS);
                        assertEquals(
                                42, restored.await().result().get("answer", Integer.class).get());
                        assertEquals(expectedCalls, calls.get());
                    } else {
                        assertEquals(RunState.SUCCEEDED, saved.state());
                        assertEquals(1, calls.get());
                        if (paused != null)
                            assertThrows(
                                    ExecutionException.class,
                                    () -> paused.toCompletableFuture().get(5, TimeUnit.SECONDS));
                    }
                    assertFalse(handle.cancel());
                    assertEquals(
                            RunState.SUCCEEDED,
                            store.delegate.load(handle.id()).orElseThrow().state());
                    released(engine);
                } finally {
                    pending.complete(TaskOutcome.empty());
                }
            }
        } finally {
            racers.shutdownNow();
            assertTrue(racers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void deadlineExpiredBeforeFirstCommitCreatesATerminalRunAndOutboxTogether() throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                                graphs,
                                ActorAgentGraph.builder()
                                        .node(
                                                "root",
                                                List.of(),
                                                task(
                                                        "root",
                                                        () -> context -> calls.incrementAndGet()))
                                        .build())
                        .withTimeout(Duration.ofNanos(1));
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var handle = submit(engine, job);
            assertEquals(MerakJobResult.Status.TIMED_OUT, handle.await().status());
            var stored = store.delegate.load(handle.id()).orElseThrow();
            assertEquals(0, stored.revision());
            assertEquals(RunState.TIMED_OUT, stored.state());
            assertEquals(0, calls.get());
            assertEquals(1, store.initialCommits.get());
            assertEquals(0, store.creates.get());
            assertTrue(handle.events().terminal());
            var outbox = store.delegate.pendingEvents(handle.id(), 0, 128);
            assertFalse(outbox.isEmpty());
            assertEquals(handle.events().lastSequence(), outbox.get(outbox.size() - 1).sequence());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void claimFailureNeverPretendsOwnerWasUnchangedAndCanBeReconciledByLoading(boolean afterCommit)
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var job =
                job(
                        graphs,
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            context.requestEventWait(request());
                                                        }))
                                .build());
        try (var store = new BlockingStore();
                var engine = engine(store, graphs)) {
            var original = submit(engine, job);
            waiting(original);
            engine.suspend(original.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            released(engine);
            var before = store.delegate.load(original.id()).orElseThrow();
            (afterCommit ? store.failClaimAfter : store.failClaimBefore).set(true);
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.resume(original.id())
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            var cause = assertInstanceOf(DurabilityException.class, failure.getCause());
            assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, cause.reason());
            assertNull(cause.getCause());
            assertFalse(cause.toString().contains("private_claim_failure"));
            released(engine);
            var actual = store.delegate.load(original.id()).orElseThrow();
            assertEquals(before.ownerEpoch() + (afterCommit ? 1 : 0), actual.ownerEpoch());
            assertEquals(before.revision() + (afterCommit ? 1 : 0), actual.revision());
            var handle =
                    engine.resume(original.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var wait = waiting(handle);
            assertEquals(actual.ownerEpoch() + 1, wait.attempt().ownerEpoch());
            assertEquals(1, calls.get());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertTrue(handle.await().isSucceed());
            released(engine);
        }
    }
}
