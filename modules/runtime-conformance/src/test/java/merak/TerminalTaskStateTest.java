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
public class TerminalTaskStateTest {
    static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(2).queueCapacity(32).build();
    static final String KEY = "session.v1";

    static TaskBinding task(String name, Supplier<? extends Task> factory) {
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

    static MerakJob job(GraphRegistry graphs, boolean wait) {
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
                                                                context.state()
                                                                        .compareAndSet(
                                                                                KEY,
                                                                                0,
                                                                                Values.of(
                                                                                        "reserved",
                                                                                        17L))
                                                                        .thenApply(
                                                                                update ->
                                                                                        wait
                                                                                                ? TaskOutcome
                                                                                                        .waiting(
                                                                                                                Values
                                                                                                                        .empty(),
                                                                                                                Values
                                                                                                                        .empty(),
                                                                                                                new WaitRequest(
                                                                                                                        "continue",
                                                                                                                        Values
                                                                                                                                .empty(),
                                                                                                                        ConfigurationSchema
                                                                                                                                .anyObject(),
                                                                                                                        Duration
                                                                                                                                .ofSeconds(
                                                                                                                                        20),
                                                                                                                        1024))
                                                                                                : TaskOutcome
                                                                                                        .result(
                                                                                                                Values
                                                                                                                        .of(
                                                                                                                                "answer",
                                                                                                                                42)))))
                        .build();
        return MerakJob.of(
                        "settlement",
                        graphs.publish("settlement", "1", "handlers.1", graph, null).graph())
                .withTimeout(Duration.ofSeconds(20));
    }

    static void eventually(BooleanSupplier predicate) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!predicate.getAsBoolean()) Thread.sleep(1);
                });
    }

    static DurabilityException failure(CompletionStage<?> stage) {
        return assertInstanceOf(
                DurabilityException.class,
                assertThrows(
                                ExecutionException.class,
                                () -> stage.toCompletableFuture().get(7, TimeUnit.SECONDS))
                        .getCause());
    }

    static class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicBoolean blockLoad = new AtomicBoolean(),
                blockWrite = new AtomicBoolean(),
                afterWrite = new AtomicBoolean(),
                throwWrite = new AtomicBoolean(),
                throwLoad = new AtomicBoolean(),
                captureOnly = new AtomicBoolean();
        final AtomicBoolean supported = new AtomicBoolean(true),
                unsupportedThrow = new AtomicBoolean();
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        final AtomicInteger reconciliations = new AtomicInteger(), claims = new AtomicInteger();
        final AtomicReference<StateReconciliation> last = new AtomicReference<>();
        final AtomicReference<String> ioThread = new AtomicReference<>();

        Store() {
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(data);
        }

        void gate() {
            entered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    if (!release.await(10, TimeUnit.SECONDS))
                        throw new IllegalStateException("Test gate expired");
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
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
            if (blockLoad.get()) gate();
            if (throwLoad.get()) throw new IllegalStateException("private_load_payload");
            return delegate.load(id);
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            claims.incrementAndGet();
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            return delegate.commit(commit);
        }

        @Override
        public boolean supportsTerminalStateReconciliation() {
            return supported.get();
        }

        @Override
        public WriteResult reconcile(StateReconciliation value) {
            ioThread.set(Thread.currentThread().getName());
            last.set(value);
            reconciliations.incrementAndGet();
            if (captureOnly.get()) return WriteResult.CONFLICT;
            if (blockWrite.get() && !afterWrite.get()) gate();
            if (throwWrite.get() && !afterWrite.get()) {
                if (unsupportedThrow.get())
                    throw new UnsupportedOperationException("private_commit_payload");
                throw new IllegalStateException("private_commit_payload");
            }
            var result = delegate.reconcile(value);
            if (blockWrite.get() && afterWrite.get()) gate();
            if (throwWrite.get() && afterWrite.get()) {
                if (unsupportedThrow.get())
                    throw new UnsupportedOperationException("private_commit_payload");
                throw new IllegalStateException("private_commit_payload");
            }
            return result;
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
    void terminalStateCasUsesSameStoreAndOutboxButPreservesResultAndOriginalHandleFrame()
            throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(job(graphs, false))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            var before = store.load(handle.id()).orElseThrow();
            var oldView = handle.taskStateSnapshots();
            var oldEvents = handle.events();
            var access = engine.terminalTaskState(handle.id(), before.ownerEpoch());
            assertEquals(oldView.get(KEY), access.read(KEY).toCompletableFuture().get());
            var callback = new AtomicReference<String>();
            var updated =
                    access.compareAndSet(KEY, 1, Values.of("spent", 5L))
                            .thenApply(
                                    result -> {
                                        callback.set(Thread.currentThread().getName());
                                        return result;
                                    })
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            assertTrue(updated.applied());
            assertEquals(new TaskStateSnapshot(2, Values.of("spent", 5L)), updated.current());
            assertTrue(callback.get().startsWith("merak-callback-"));
            assertTrue(store.ioThread.get().startsWith("merak-storage-"));
            var after = store.load(handle.id()).orElseThrow();
            assertEquals(before.revision() + 1, after.revision());
            assertEquals(before.ownerEpoch(), after.ownerEpoch());
            assertEquals(before.state(), after.state());
            assertEquals(before.checkpoint().get("terminal"), after.checkpoint().get("terminal"));
            assertEquals(oldView, handle.taskStateSnapshots());
            assertEquals(oldEvents, handle.events());
            assertEquals(0, store.claims.get());
            assertEquals(0, engine.activeJobCount());
            var conflict =
                    access.compareAndSet(KEY, 1, Values.of("spent", 9L))
                            .toCompletableFuture()
                            .get();
            assertFalse(conflict.applied());
            assertEquals(updated.current(), conflict.current());
            assertEquals(1, store.reconciliations.get());
            var events = store.pendingEvents(handle.id(), oldEvents.lastSequence(), 16);
            assertEquals(1, events.size());
            assertEquals(oldEvents.lastSequence() + 1, events.get(0).sequence());
            assertFalse(events.get(0).metadata().toString().contains("spent"));
            assertEquals(
                    events.get(0).sequence(),
                    ((Number)
                                    ((Map<?, ?>)
                                                    after.checkpoint()
                                                            .require("owner", Map.class)
                                                            .get("journal"))
                                            .get("sequence"))
                            .longValue());
            assertEquals(
                    DurabilityException.Reason.TERMINAL_RUN,
                    failure(engine.resume(handle.id())).reason());
            assertEquals(RunStore.WriteResult.CONFLICT, store.commit(store.last.get().commit()));
            assertEquals(
                    TaskStateSnapshot.absent(), access.read("absent").toCompletableFuture().get());
            assertThrows(
                    TaskStateException.class,
                    () -> access.compareAndSet("absent", 0, Values.empty()));
        }
    }

    @Test
    void activePausedAndStaleOwnersCannotUseTerminalStateChannel() throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(job(graphs, true))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            eventually(
                    () ->
                            handle.waitSnapshots().values().stream()
                                    .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
            var stale = engine.terminalTaskState(handle.id(), 1);
            assertEquals(
                    DurabilityException.Reason.NON_TERMINAL_RUN, failure(stale.read(KEY)).reason());
            engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            assertEquals(
                    DurabilityException.Reason.NON_TERMINAL_RUN,
                    failure(stale.compareAndSet(KEY, 1, Values.empty())).reason());
            var resumed = engine.resume(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            assertTrue(resumed.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, resumed.await().status());
            assertEquals(
                    DurabilityException.Reason.CONFLICT,
                    failure(stale.compareAndSet(KEY, 1, Values.empty())).reason());
            assertEquals(0, store.reconciliations.get());
            assertTrue(
                    engine.terminalTaskState(handle.id(), 2)
                            .compareAndSet(KEY, 1, Values.of("spent", 8L))
                            .toCompletableFuture()
                            .get()
                            .applied());
        }
    }

    @Test
    void hostCanReadAndReconcileAfterEngineRestartWithoutRecreatingGraphFactories()
            throws Exception {
        var graphs = new GraphRegistry();
        UUID id;
        try (var store = new Store()) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
                assertTrue(handle.await().isSucceed());
                id = handle.id();
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, new GraphRegistry()))
                                    .build())) {
                var access = engine.terminalTaskState(id, 1);
                assertTrue(
                        access.compareAndSet(KEY, 1, Values.of("spent", 5L))
                                .toCompletableFuture()
                                .get()
                                .applied());
                assertEquals(2, access.read(KEY).toCompletableFuture().get().revision());
                assertEquals(0, store.claims.get());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void commitExceptionBeforeOrAfterActualCommitReturnsUnknownAndRetainsRealStoreOutcome(
            boolean after) throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            store.throwWrite.set(true);
            store.afterWrite.set(after);
            var access = engine.terminalTaskState(handle.id(), 1);
            var error = failure(access.compareAndSet(KEY, 1, Values.of("spent", 5L)));
            assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, error.reason());
            assertNull(error.getCause());
            assertFalse(error.toString().contains("private_"));
            store.throwWrite.set(false);
            assertEquals(after ? 2 : 1, access.read(KEY).toCompletableFuture().get().revision());
            assertEquals(1, store.reconciliations.get());
        }
    }

    @Test
    void timedOutLoadCannotStartLateWriteAndRequestCapacityIsBounded() throws Exception {
        var graphs = new GraphRegistry();
        var config = CONFIG.toBuilder().eventHistoryCapacity(1).build();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                new DurabilityOptions(
                                                        store,
                                                        graphs,
                                                        1,
                                                        4,
                                                        256,
                                                        128,
                                                        Duration.ofMillis(400)))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            store.blockLoad.set(true);
            var access = engine.terminalTaskState(handle.id(), 1);
            var pending = access.compareAndSet(KEY, 1, Values.empty());
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            assertThrows(RejectedExecutionException.class, () -> access.read(KEY));
            assertEquals(DurabilityException.Reason.UNAVAILABLE, failure(pending).reason());
            store.blockLoad.set(false);
            store.release.countDown();
            assertEquals(
                    1, access.read(KEY).toCompletableFuture().get(5, TimeUnit.SECONDS).revision());
            assertEquals(0, store.reconciliations.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void writeTimeoutNeverAcknowledgesUnconfirmedReconciliation(boolean after) throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                new DurabilityOptions(
                                                        store,
                                                        graphs,
                                                        1,
                                                        4,
                                                        256,
                                                        128,
                                                        Duration.ofMillis(500)))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            var access = engine.terminalTaskState(handle.id(), 1);
            store.blockWrite.set(true);
            store.afterWrite.set(after);
            var pending = access.compareAndSet(KEY, 1, Values.of("spent", 5L));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, failure(pending).reason());
            store.blockWrite.set(false);
            store.release.countDown();
            assertEquals(
                    2, access.read(KEY).toCompletableFuture().get(5, TimeUnit.SECONDS).revision());
            assertEquals(1, store.reconciliations.get());
        }
    }

    @Test
    void twoEnginesCompareAndSetTerminalStateWithOneWinner() throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var first =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build());
                var second =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, new GraphRegistry()))
                                        .build())) {
            var handle = first.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            var futures = new ArrayList<CompletionStage<TaskStateAccess.Update>>();
            for (int i = 0; i < 16; i++)
                futures.add(
                        (i % 2 == 0 ? first : second)
                                .terminalTaskState(handle.id(), 1)
                                .compareAndSet(KEY, 1, Values.of("winner", i)));
            int winners = 0;
            for (var future : futures)
                if (future.toCompletableFuture().get(7, TimeUnit.SECONDS).applied()) winners++;
            assertEquals(1, winners);
            assertEquals(
                    2,
                    first.terminalTaskState(handle.id(), 1)
                            .read(KEY)
                            .toCompletableFuture()
                            .get()
                            .revision());
            assertEquals(0, store.claims.get());
        }
    }

    @Test
    void closedEngineAbortsBlockedPreparationAndCannotIssueLateReconciliation() throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store()) {
            var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build());
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            var access = engine.terminalTaskState(handle.id(), 1);
            store.blockLoad.set(true);
            var pending = access.compareAndSet(KEY, 1, Values.empty());
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            var closed = CompletableFuture.runAsync(engine::close);
            assertEquals(DurabilityException.Reason.UNAVAILABLE, failure(pending).reason());
            assertEquals(
                    DurabilityException.Reason.UNAVAILABLE, failure(access.read(KEY)).reason());
            store.release.countDown();
            store.blockLoad.set(false);
            closed.get(7, TimeUnit.SECONDS);
            assertEquals(0, store.reconciliations.get());
        }
    }

    @Test
    void missingAndUnreadableDataAreSanitizedAndBadPayloadIsRejectedBeforeStorage()
            throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            assertEquals(
                    DurabilityException.Reason.MISSING_RUN,
                    failure(engine.terminalTaskState(UUID.randomUUID(), 1).read(KEY)).reason());
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            var access = engine.terminalTaskState(handle.id(), 1);
            store.throwLoad.set(true);
            var error = failure(access.read(KEY));
            assertEquals(DurabilityException.Reason.UNAVAILABLE, error.reason());
            assertNull(error.getCause());
            assertFalse(error.toString().contains("private_"));
            store.throwLoad.set(false);
            assertThrows(TaskStateException.class, () -> access.read("bad/key"));
            assertThrows(
                    TaskStateException.class,
                    () -> access.compareAndSet(KEY, 1, Values.of("host", new Object())));
            assertThrows(
                    TaskStateException.class,
                    () -> access.compareAndSet(KEY, 1, Values.of("large", "x".repeat(65536))));
            assertEquals(0, store.reconciliations.get());
        }
    }

    @Test
    void optionalStoreCapabilityIsCheckedBeforeCallingWriteImplementation() throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            store.supported.set(false);
            var access = engine.terminalTaskState(handle.id(), 1);
            assertEquals(
                    DurabilityException.Reason.PREFLIGHT,
                    failure(access.compareAndSet(KEY, 1, Values.empty())).reason());
            assertEquals(0, store.reconciliations.get());
            assertEquals(1, access.read(KEY).toCompletableFuture().get().revision());
        }
    }

    @Test
    void failedTerminalCommitDoesNotPublishCandidateObservationMetadata() throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            long before = engine.observationStatistics().observers().published();
            store.throwWrite.set(true);
            assertEquals(
                    DurabilityException.Reason.UNKNOWN_COMMIT,
                    failure(
                                    engine.terminalTaskState(handle.id(), 1)
                                            .compareAndSet(KEY, 1, Values.of("spent", 5L)))
                            .reason());
            assertEquals(before, engine.observationStatistics().observers().published());
            assertEquals(1, store.reconciliations.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exceptionTypeAfterWriteStartsCannotPretendTheOutcomeIsKnown(boolean after)
            throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            store.throwWrite.set(true);
            store.unsupportedThrow.set(true);
            store.afterWrite.set(after);
            var access = engine.terminalTaskState(handle.id(), 1);
            assertEquals(
                    DurabilityException.Reason.UNKNOWN_COMMIT,
                    failure(access.compareAndSet(KEY, 1, Values.of("spent", 5L))).reason());
            store.throwWrite.set(false);
            assertEquals(after ? 2 : 1, access.read(KEY).toCompletableFuture().get().revision());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"FAILED", "CANCELLED", "TIMED_OUT"})
    void reconciliationPreservesEveryUnsuccessfulTerminalState(String state) throws Exception {
        var graphs = new GraphRegistry();
        var prepared = new AtomicBoolean();
        var outstanding = new CompletableFuture<TaskOutcome>();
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
                                                                context.state()
                                                                        .compareAndSet(
                                                                                KEY,
                                                                                0,
                                                                                Values.of(
                                                                                        "reserved",
                                                                                        17L))
                                                                        .thenCompose(
                                                                                saved -> {
                                                                                    prepared.set(
                                                                                            true);
                                                                                    return state
                                                                                                    .equals(
                                                                                                            "FAILED")
                                                                                            ? CompletableFuture
                                                                                                    .failedStage(
                                                                                                            new IllegalStateException(
                                                                                                                    "synthetic failure"))
                                                                                            : outstanding;
                                                                                })))
                        .build();
        var job =
                MerakJob.of(
                                "terminal",
                                graphs.publish("terminal", "1", "handlers.1", graph, null).graph())
                        .withTimeout(Duration.ofSeconds(state.equals("TIMED_OUT") ? 1 : 20));
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle = engine.submitDurable(job).toCompletableFuture().get();
            eventually(prepared::get);
            if (state.equals("CANCELLED")) assertTrue(handle.cancel());
            assertEquals(state, handle.await().status().name());
            outstanding.completeExceptionally(new CancellationException());
            var original = store.load(handle.id()).orElseThrow();
            assertTrue(
                    engine.terminalTaskState(handle.id(), 1)
                            .compareAndSet(KEY, 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get()
                            .applied());
            var reconciled = store.load(handle.id()).orElseThrow();
            assertEquals(original.state(), reconciled.state());
            assertEquals(
                    original.checkpoint().get("terminal"), reconciled.checkpoint().get("terminal"));
            assertEquals(state, handle.await().status().name());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeDuringStartedReconciliationReportsUnknownWithoutIssuingAnotherWrite(boolean after)
            throws Exception {
        var graphs = new GraphRegistry();
        try (var store = new Store()) {
            var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build());
            var handle = engine.submitDurable(job(graphs, false)).toCompletableFuture().get();
            handle.await();
            store.blockWrite.set(true);
            store.afterWrite.set(after);
            var pending =
                    engine.terminalTaskState(handle.id(), 1)
                            .compareAndSet(KEY, 1, Values.of("spent", 5L));
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            var closed = CompletableFuture.runAsync(engine::close);
            assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, failure(pending).reason());
            store.release.countDown();
            closed.get(7, TimeUnit.SECONDS);
            assertEquals(1, store.reconciliations.get());
            var persisted = store.load(handle.id()).orElseThrow();
            assertEquals(RunState.SUCCEEDED, persisted.state());
            if (after)
                assertEquals(
                        2L,
                        ((Number)
                                        ((Map<?, ?>)
                                                        ((Map<?, ?>)
                                                                        persisted
                                                                                .checkpoint()
                                                                                .require(
                                                                                        "owner",
                                                                                        Map.class)
                                                                                .get("taskStates"))
                                                                .get(KEY))
                                                .get("revision"))
                                .longValue());
        }
    }
}
