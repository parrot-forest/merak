package example;

import merak.*;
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
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RecoveryRecordConsumerTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static Map<?, ?> owner(StoredRun run) {
        return run.checkpoint().require("owner", Map.class);
    }

    private static final class DispatchStore implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();
        final CountDownLatch blocked = new CountDownLatch(1), released = new CountDownLatch(1);
        volatile boolean armed, recovering;

        DispatchStore() {
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(data);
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
        public Optional<StoredRun> load(UUID run) {
            return delegate.load(run);
        }

        @Override
        public Optional<StoredRun> claim(UUID run, long revision, long epoch) {
            return delegate.claim(run, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            var frame = owner(commit.next());
            var resources = (Map<?, ?>) frame.get("resources");
            if (armed
                    && !((List<?>) frame.get("active")).isEmpty()
                    && (!recovering
                            || resources.get("recoveryRecords") instanceof Number charge
                                    && charge.intValue() == 1)
                    && candidate.compareAndSet(null, commit)) {
                blocked.countDown();
                try {
                    if (!released.await(10, TimeUnit.SECONDS))
                        throw new IllegalStateException("Consumer dispatch gate expired");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            }
            return delegate.commit(commit);
        }

        @Override
        public boolean hasReceived(UUID run, UUID event) {
            return delegate.hasReceived(run, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID run, long after, int maximum) {
            return delegate.pendingEvents(run, after, maximum);
        }

        @Override
        public boolean acknowledge(UUID run, long epoch, UUID event) {
            return delegate.acknowledge(run, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID run, long epoch, long sequence, int maximum) {
            return delegate.pruneAcknowledged(run, epoch, sequence, maximum);
        }

        @Override
        public void close() {
            released.countDown();
            delegate.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void installedJarConfirmsDispatchAdmissionBeforeEnteringTheFactory(boolean recovering)
            throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var control = new AtomicReference<AsyncTaskControl>();
        var pending = new AtomicReference<CompletableFuture<TaskOutcome>>();
        ResumableTaskFactory factory =
                ignored -> {
                    factories.incrementAndGet();
                    return (AsyncTask)
                            context -> {
                                calls.incrementAndGet();
                                control.set(context.control());
                                var sdk = new CompletableFuture<TaskOutcome>();
                                pending.set(sdk);
                                return sdk;
                            };
                };
        var reference = new TaskReference("consumer.dispatch", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                factory);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "consumer.dispatch",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "wait",
                                                List.of(),
                                                policy,
                                                tasks.bind(reference, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var job = MerakJob.of("consumer.dispatch", graph).withTimeout(Duration.ofSeconds(25));
        var config = MerakConfigurator.builder().workerThreads(1).queueCapacity(16).build();
        UUID id = null;
        try (var store = new DispatchStore()) {
            if (recovering)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle =
                            engine.submitDurable(job)
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS);
                    id = handle.id();
                    eventually(() -> calls.get() == 1);
                    engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    control.get().acknowledgeCancellation();
                    pending.get().complete(TaskOutcome.empty());
                }
            store.recovering = recovering;
            store.armed = true;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var submission =
                        (recovering ? engine.resume(id) : engine.submitDurable(job))
                                .toCompletableFuture();
                try {
                    assertTrue(store.blocked.await(7, TimeUnit.SECONDS));
                    assertEquals(recovering ? 1 : 0, factories.get());
                    assertEquals(recovering ? 1 : 0, calls.get());
                    var saved = store.candidate.get().next();
                    var frame = owner(saved);
                    var resources = (Map<?, ?>) frame.get("resources");
                    var entries = (List<?>) ((Map<?, ?>) frame.get("effectHistory")).get("entries");
                    assertEquals(recovering ? 2 : 1, entries.size());
                    var issued =
                            entries.stream()
                                    .map(value -> (Map<?, ?>) value)
                                    .filter(
                                            value ->
                                                    ((Number)
                                                                            ((Map<?, ?>)
                                                                                            value
                                                                                                    .get(
                                                                                                            "attempt"))
                                                                                    .get(
                                                                                            "ownerEpoch"))
                                                                    .longValue()
                                                            == saved.ownerEpoch())
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals("ISSUED", issued.get("dispatchState"));
                    assertEquals(1, ((Number) resources.get("attemptRecords")).intValue());
                    var charge = resources.get("recoveryRecords");
                    assertEquals(
                            recovering ? 1 : 0,
                            charge instanceof Number number ? number.intValue() : 0);
                } finally {
                    store.released.countDown();
                }
                var handle = submission.get(7, TimeUnit.SECONDS);
                eventually(() -> calls.get() == (recovering ? 2 : 1));
                engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                control.get().acknowledgeCancellation();
                pending.get().complete(TaskOutcome.empty());
                eventually(() -> engine.resourceStatistics().retainedAttemptRecords() == 0);
            } finally {
                store.released.countDown();
                if (pending.get() != null) pending.get().complete(TaskOutcome.empty());
            }
        }
    }

    @Test
    void installedJarPreservesOneLogicalAttemptAcrossOwnersAndBoundsEveryRetainedExecution()
            throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var calls = new AtomicInteger();
        var entered = new AtomicReference<>(new CompletableFuture<AsyncTaskContext>());
        var sdk = new AtomicReference<CompletableFuture<TaskOutcome>>();
        ResumableTaskFactory factory =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    var pending = new CompletableFuture<TaskOutcome>();
                                    sdk.set(pending);
                                    entered.get().complete(context);
                                    return pending;
                                };
        var reference = new TaskReference("consumer.resume", "1");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                factory);
        var policy =
                GraphEvolutionPolicy.builder(registry, "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "recovery.records",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "wait",
                                                List.of(),
                                                policy,
                                                registry.bind(reference, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var config =
                MerakConfigurator.builder()
                        .workerThreads(1)
                        .queueCapacity(16)
                        .maxMaterializedNodes(1)
                        .maxAttemptsPerRun(1)
                        .maxRetainedAttemptRecords(4)
                        .build();
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        UUID id = null;
        AttemptIdentity original = null;
        try (var store = new JdbcRunStore(database)) {
            for (int turn = 0; turn < 4; turn++) {
                entered.set(new CompletableFuture<>());
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle =
                            (turn == 0
                                            ? engine.submitDurable(
                                                    MerakJob.of("recovery.records", graph)
                                                            .withTimeout(Duration.ofSeconds(25)))
                                            : engine.resume(id))
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS);
                    var context = entered.get().get(7, TimeUnit.SECONDS);
                    if (turn == 0) {
                        id = handle.id();
                        original = context.attemptIdentity();
                    }
                    assertEquals(original.id(), context.attemptIdentity().id());
                    assertEquals(1, context.attemptIdentity().number());
                    assertEquals(turn + 1, context.attemptIdentity().ownerEpoch());
                    eventually(
                            () ->
                                    Optional.ofNullable(handle.nodeSnapshots().get("wait"))
                                            .map(node -> node.state() == NodeState.ASYNC_WAIT)
                                            .orElse(false));
                    assertEquals(turn + 1, engine.resourceStatistics().retainedAttemptRecords());
                    assertEquals(1, handle.nodeSnapshots().get("wait").attemptsStarted());
                    engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    assertTrue(store.load(id).orElseThrow().suspended());
                    context.control().acknowledgeCancellation();
                    sdk.get().complete(TaskOutcome.empty());
                    eventually(() -> engine.resourceStatistics().retainedAttemptRecords() == 0);
                } finally {
                    if (sdk.get() != null) sdk.get().complete(TaskOutcome.empty());
                }
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                entered.set(new CompletableFuture<>());
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var result = handle.completion().toCompletableFuture().get(7, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals(
                        GraphEvolutionException.Reason.LIMIT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertEquals(4, calls.get());
                assertFalse(entered.get().isDone());
                assertEquals(1, engine.resourceStatistics().attemptAdmissionRejections());
                eventually(() -> engine.resourceStatistics().retainedAttemptRecords() == 0);
                assertEquals(RunState.FAILED, store.load(id).orElseThrow().state());
            }
        }
    }
}
