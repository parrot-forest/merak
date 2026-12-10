package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.runtime.spi.CellSystem;
import merak.runtime.akka.AkkaBackend;
import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.lang.ref.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class OwnerCheckpointIntegrationTest {
    private static final MerakConfigurator CONFIG =
            MerakConfigurator.builder()
                    .workerThreads(2)
                    .queueCapacity(32)
                    .maxActiveJobs(8)
                    .compilerThreads(1)
                    .compilerQueueCapacity(16)
                    .maxMaterializedNodes(8)
                    .build();

    private static TaskBinding task(String type, Supplier<? extends Task> factory) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                new TaskReference(type, "1"),
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> factory.get())
                .bind(new TaskReference(type, "1"), Values.empty());
    }

    private static ActorAgentGraph published(ActorAgentGraph graph) {
        return PublishedGraph.prepare("owner", "1", "handlers.1", graph).graph();
    }

    private static WaitRequest request(Duration timeout) {
        return new WaitRequest(
                "approval", Values.empty(), ConfigurationSchema.anyObject(), timeout, 1024);
    }

    @Test
    void staticOwnersSaveCompleteEmptyMetadataAndRejectMissingFieldsBeforeResourceAdmission()
            throws Exception {
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .node(
                                        "wait",
                                        List.of(),
                                        task(
                                                "complete.owner",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request(
                                                                                Duration.ofSeconds(
                                                                                        20)))))
                                .build());
        var job = MerakJob.of("complete.owner", graph).withTimeout(Duration.ofSeconds(30));
        Values image;
        UUID id;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(() -> run.waits().size() == 1);
            id = run.submission().id();
            image = runtime.checkpoint(run);
            assertEquals(5, CheckpointValues.number(image, "formatVersion"));
            assertFalse(CheckpointValues.flag(image, "evolutionUsed"));
            assertEquals(
                    0, CheckpointValues.object(CheckpointValues.get(image, "evolution")).size());
            assertTrue(
                    CheckpointValues.list(
                                    CheckpointValues.object(
                                            CheckpointValues.get(image, "effectHistory")),
                                    "entries")
                            .isEmpty());
            for (String field :
                    List.of(
                            "taskStates",
                            "scopeHistory",
                            "effectHistory",
                            "evolution",
                            "evolutionUsed")) {
                var missing = new LinkedHashMap<>(image.asMap());
                missing.remove(field);
                var before = runtime.resources.snapshot(0);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(id, job),
                                        Values.copyOf(missing),
                                        2,
                                        CONFIG,
                                        (restoredState, ignored) -> {}),
                        field);
                assertEquals(before, runtime.resources.snapshot(0));
            }
            for (int version = 1; version <= 4; version++) {
                var old = with(image, "formatVersion", version);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(id, job),
                                        old,
                                        2,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
            }
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run = runtime.restore(job, id, image, 1);
            eventually(() -> run.waits().size() == 1);
            assertEquals(5, CheckpointValues.number(runtime.checkpoint(run), "formatVersion"));
            runtime.cancel(run);
            runtime.released();
        }
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private record Run(
            ExecutionProtocol.Submit submission, CompletableFuture<MerakJobResult> result) {
        NodeSnapshotIndex index() {
            return submission.nodes();
        }

        List<WaitSnapshot> waits() {
            return index().waitSnapshots().values().stream()
                    .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                    .toList();
        }
    }

    private static final class Runtime implements AutoCloseable {
        private final MerakConfigurator configuration;
        private final ThreadPoolExecutor workers;
        private final ThreadPoolExecutor compilers = pool(1, "owner-test-compiler");
        private final CancellationDispatcher cancellations =
                new CancellationDispatcher(1, 32, "owner-test-cancel");
        private final AsyncContinuations asynchronous =
                new AsyncContinuations(32, "owner-test-async");
        private final EventHub observers = new EventHub(1, 8, 128, "owner-test-observer");
        private final BoundedDispatcher publications =
                new BoundedDispatcher(1, 128, "owner-test-publications");
        private final BoundedDispatcher callbacks =
                new BoundedDispatcher(1, 128, "owner-test-callbacks");
        private final RuntimeResourceBudget resources;
        private final Map<UUID, CompletableFuture<MerakJobResult>> results =
                new ConcurrentHashMap<>();
        private final Map<UUID, NodeSnapshotIndex> indexes = new ConcurrentHashMap<>();
        private final CellSystem<ExecutionProtocol.Command> system;
        private final merak.runtime.spi.CellNotification<ExecutionProtocol.Command> shutdown;
        private final java.util.concurrent.ConcurrentHashMap<UUID, RunAdmission> admissions =
                new java.util.concurrent.ConcurrentHashMap<>();

        Runtime() {
            this(CONFIG);
        }

        Runtime(MerakConfigurator configuration) {
            this(configuration, pool(2, "owner-test-worker"));
        }

        Runtime(MerakConfigurator configuration, ThreadPoolExecutor workers) {
            this(configuration, workers, merak.runtime.RuntimeConfiguration.defaults());
        }

        Runtime(
                MerakConfigurator configuration,
                ThreadPoolExecutor workers,
                merak.runtime.RuntimeConfiguration dispatcher) {
            this.workers = workers;
            this.configuration = configuration;
            resources = new RuntimeResourceBudget(configuration);
            system =
                    new AkkaBackend()
                            .start(
                                    GuardianController.factory(
                                            java.util.Map.of(
                                                    "platform",
                                                    new ThreadPoolTaskDispatcher(
                                                            workers,
                                                            new DispatchCounters(),
                                                            false)),
                                            new ThreadPoolTaskDispatcher(
                                                    compilers, new DispatchCounters(), false),
                                            (id, result) -> {
                                                var admission = admissions.remove(id);
                                                if (admission != null) admission.close();
                                                indexes.get(id)
                                                        .transferTaskSettlements(id, null, null);
                                                results.get(id).complete(result);
                                            },
                                            configuration,
                                            new AtomicInteger(),
                                            merak.metrics.Metrics.create(),
                                            cancellations,
                                            resources,
                                            new ExtensionRegistry().snapshot(),
                                            asynchronous),
                                    "owner-checkpoint-" + UUID.randomUUID(),
                                    dispatcher,
                                    new merak.runtime.control.ControlCapacity(
                                            dispatcher.controlCellCapacity()));
            shutdown = system.reserve();
        }

        private static ThreadPoolExecutor pool(int count, String name) {
            return new ThreadPoolExecutor(
                    count,
                    count,
                    0,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(32),
                    runnable -> {
                        var thread = new Thread(runnable, name);
                        thread.setDaemon(true);
                        return thread;
                    },
                    new ThreadPoolExecutor.AbortPolicy());
        }

        ExecutionProtocol.Submit fresh(UUID id, MerakJob job) {
            var identities = new AtomicReference<>(RunIdentitySnapshot.empty(id));
            var snapshot = new AtomicReference<>(RunSnapshot.accepted(id));
            var index =
                    new NodeSnapshotIndex(
                            new EventJournal(
                                    id,
                                    observers,
                                    configuration.eventHistoryCapacity(),
                                    job.graphReference()),
                            identities,
                            configuration.eventHistoryCapacity());
            index.configureTaskStates(
                    configuration, publications, callbacks, merak.metrics.Metrics.create());
            return new ExecutionProtocol.Submit(
                    id,
                    job,
                    System.nanoTime(),
                    identities,
                    snapshot,
                    index,
                    resources.run(id),
                    null,
                    null,
                    merak.runtime.ExecutionDescriptor.selected(
                            merak.runtime.BackendId.AKKA,
                            "platform",
                            merak.MerakConfigurator.defaultConf().executionProfileCatalog(),
                            merak.runtime.ExecutionDescriptor.SelectionReason.ENGINE_DEFAULT));
        }

        Run submit(MerakJob job) {
            var submission = fresh(UUID.randomUUID(), job);
            submission.nodes().runState(submission.snapshot().get());
            return submit(submission);
        }

        Run submit(ExecutionProtocol.Submit submission) {
            var future = new CompletableFuture<MerakJobResult>();
            results.put(submission.id(), future);
            indexes.put(submission.id(), submission.nodes());
            var admission = new RunAdmission(merak.runtime.BackendId.AKKA, system, submission.id());
            admissions.put(submission.id(), admission);
            admission.submit(submission);
            return new Run(submission, future);
        }

        Run restore(MerakJob job, UUID id, Values checkpoint, long epoch) {
            return submit(
                    RunController.restoreSubmission(
                            fresh(id, job),
                            checkpoint,
                            epoch,
                            configuration,
                            (restoredState, ignored) -> {}));
        }

        void capture(Run run, CompletableFuture<Values> reply) {
            var admission = admissions.get(run.submission().id());
            if (admission == null) {
                reply.completeExceptionally(new IllegalStateException("Run is not active"));
                return;
            }
            try {
                admission.reference().tell(new ExecutionProtocol.CaptureCheckpoint(reply));
            } catch (java.util.concurrent.RejectedExecutionException stopped) {
                reply.completeExceptionally(stopped);
            }
        }

        void requestCancel(UUID id) {
            var admission = admissions.get(id);
            if (admission != null) admission.cancel();
        }

        Values checkpoint(Run run) throws Exception {
            var reply = new CompletableFuture<Values>();
            capture(run, reply);
            return reply.get(8, TimeUnit.SECONDS);
        }

        CompletableFuture<EventReceipt> signalAsync(Run run, WaitEvent event) {
            var reply = new CompletableFuture<EventReceipt>();
            admissions
                    .get(run.submission().id())
                    .reference()
                    .tell(new ExecutionProtocol.ReceiveEvent(event, reply));
            return reply;
        }

        EventReceipt signal(Run run, WaitEvent event) throws Exception {
            return signalAsync(run, event).get(5, TimeUnit.SECONDS);
        }

        void cancel(Run run) throws Exception {
            requestCancel(run.submission().id());
            assertEquals(
                    MerakJobResult.Status.CANCELLED,
                    run.result().get(8, TimeUnit.SECONDS).status());
        }

        void released() {
            eventually(
                    () ->
                            resources.snapshot(0).admittedNodes() == 0
                                    && resources.snapshot(0).retainedAttemptRecords() == 0
                                    && resources.snapshot(0).activeEventWaits() == 0
                                    && resources.snapshot(0).reservedNodeCells() == 0);
        }

        @Override
        public void close() throws Exception {
            var stopped = new CompletableFuture<Void>();
            assertTrue(shutdown.publish(new ExecutionProtocol.Shutdown(stopped)));
            stopped.get(8, TimeUnit.SECONDS);
            system.terminate();
            system.termination().toCompletableFuture().get(8, TimeUnit.SECONDS);
            workers.shutdownNow();
            compilers.shutdownNow();
            asynchronous.forceClose();
            cancellations.close();
            observers.close();
            resources.close();
            publications.close();
            callbacks.close();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compilers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(asynchronous.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertTrue(cancellations.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertTrue(observers.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertTrue(publications.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
            assertTrue(callbacks.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    private static StoredRun persisted(Run run, Values checkpoint) {
        return persisted(run, checkpoint, 1);
    }

    private static StoredRun persisted(Run run, Values checkpoint, int claims) {
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            assertTrue(
                    store.create(
                            new StoredRun(
                                    run.submission().id(),
                                    0,
                                    1,
                                    run.submission().job().graphReference().orElseThrow(),
                                    new TaskReference("owner.checkpoint", "1"),
                                    Instant.now(),
                                    Optional.empty(),
                                    RunState.valueOf(CheckpointValues.text(checkpoint, "runState")),
                                    true,
                                    checkpoint)));
            var stored = store.load(run.submission().id()).orElseThrow();
            for (int i = 0; i < claims; i++)
                stored =
                        store.claim(stored.runId(), stored.revision(), stored.ownerEpoch())
                                .orElseThrow();
            return stored;
        }
    }

    private static void waiting(Run run, int count) {
        eventually(
                () ->
                        run.waits().size() == count
                                && run.submission().snapshot().get().state() == RunState.WAITING);
    }

    @Test
    void acceptedTailRecoveryRejectsAnUnsettledPriorSdkButAllowsItsOwnActiveSdk() throws Exception {
        var old = new CompletableFuture<TaskOutcome>();
        var fresh = new CompletableFuture<TaskOutcome>();
        var entered = new CompletableFuture<Void>();
        var freshEntered = new CompletableFuture<Void>();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var original = new AtomicReference<AttemptIdentity>();
        var sdk = new TaskReference("segment.history.sdk", "1");
        var leaf = new TaskReference("segment.history.leaf", "1");
        class SdkFactory implements ResumableTaskFactory, StopRecoveryTaskFactory {
            @Override
            public Task apply(Values configuration) {
                return (AsyncTask)
                        context -> {
                            original.set(context.attemptIdentity());
                            return context.state()
                                    .compareAndSet(
                                            "segment.history.intent",
                                            0,
                                            Values.of(
                                                    "attempt",
                                                    context.attemptIdentity().id().toString()))
                                    .thenCompose(
                                            ignored -> {
                                                oldCalls.incrementAndGet();
                                                entered.complete(null);
                                                return old;
                                            });
                        };
            }

            @Override
            public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {
                assertEquals(original.get(), request.attempt());
            }

            @Override
            public CompletionStage<StopRecoveryStatus> recoverStop(
                    Values configuration, StopRecoveryContext context) {
                return CompletableFuture.completedFuture(StopRecoveryStatus.UNKNOWN);
            }
        }
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        sdk,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new SdkFactory())
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        ignored ->
                                                (AsyncTask)
                                                        context -> {
                                                            newCalls.incrementAndGet();
                                                            context.onCancellation(
                                                                    context
                                                                            ::acknowledgeCancellation);
                                                            freshEntered.complete(null);
                                                            return fresh;
                                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(GraphEvolutionMode.CONTINUE_WITH_GRAPH))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "new.sdk",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        leaf.type(),
                                                                        "version",
                                                                        leaf.version())))))));
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "sdk",
                                List.of(),
                                new NodeExecutionPolicy(
                                        Duration.ofMillis(300),
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        null),
                                tasks.bind(sdk, Values.empty()))
                        .node(
                                "gate",
                                List.of("sdk"),
                                task(
                                        "segment.history.gate",
                                        () ->
                                                context ->
                                                        context.requestEventWait(
                                                                request(Duration.ofSeconds(20)))))
                        .evolvingNode(
                                "tail",
                                List.of("gate"),
                                policy,
                                task(
                                        "segment.history.tail",
                                        () ->
                                                context ->
                                                        context.requestGraphEvolution(
                                                                GraphEvolutionRequest.continueWith(
                                                                        "tail",
                                                                        document,
                                                                        Values.empty()))))
                        .build();
        var nodes = new ArrayList<ActorAgentGraph.Node>();
        for (var node : graph.nodes().values())
            nodes.add(
                    !node.id().equals("gate")
                            ? node
                            : new ActorAgentGraph.Node(
                                    node.id(),
                                    node.dependencies(),
                                    node.pipeline(),
                                    node.bindings(),
                                    node.executionPolicy(),
                                    new NodeControls(
                                            Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("sdk")),
                                    node.fanOuts(),
                                    node.loops(),
                                    node.evolutionPolicy()));
        var job =
                MerakJob.of("segment.history", published(graph.withNodes(nodes)))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun valid, invalid, unknown;
        try {
            try (var runtime = new Runtime()) {
                var run = runtime.submit(job);
                entered.get(5, TimeUnit.SECONDS);
                waiting(run, 1);
                eventually(
                        () ->
                                runtime.resources.snapshot(0).reservedNodeCells() == 0
                                        && runtime.workers.getActiveCount() == 0);
                var before = runtime.checkpoint(run);
                var pending =
                        AttemptEffectCheckpoint.decode(
                                        CheckpointValues.object(
                                                CheckpointValues.get(before, "effectHistory")),
                                        CONFIG.maxRetainedAttemptRecords())
                                .entries()
                                .get(original.get());
                assertNotNull(pending);
                assertFalse(pending.settled(false));
                assertTrue(pending.recoveryView().isPresent());
                old.complete(TaskOutcome.empty());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        runtime.signal(
                                        run,
                                        run.waits().get(0).event(UUID.randomUUID(), Values.empty()))
                                .status());
                freshEntered.get(5, TimeUnit.SECONDS);
                eventually(
                        () ->
                                run.index().snapshots().values().stream()
                                        .anyMatch(
                                                node ->
                                                        node.identity().nodeId().equals("new.sdk")
                                                                && node.state()
                                                                        == NodeState.ASYNC_WAIT));
                var image = runtime.checkpoint(run);
                valid = persisted(run, image);
                var effects =
                        AttemptEffectCheckpoint.decode(
                                CheckpointValues.object(
                                        CheckpointValues.get(image, "effectHistory")),
                                CONFIG.maxRetainedAttemptRecords());
                assertTrue(effects.entries().get(original.get()).settled(false));
                var entries = new LinkedHashMap<>(effects.entries());
                entries.put(original.get(), pending);
                var bad =
                        with(
                                image,
                                "effectHistory",
                                new AttemptEffectCheckpoint.Image(entries).checkpoint().asMap());
                invalid = persisted(run, bad);
                entries.remove(original.get());
                unknown =
                        persisted(
                                run,
                                with(
                                        image,
                                        "effectHistory",
                                        new AttemptEffectCheckpoint.Image(entries)
                                                .checkpoint()
                                                .asMap()));
                runtime.cancel(run);
                runtime.released();
            }
            try (var runtime = new Runtime()) {
                var prepared =
                        assertDoesNotThrow(
                                () ->
                                        RunController.restoreSubmission(
                                                runtime.fresh(valid.runId(), job),
                                                valid.checkpoint(),
                                                valid.ownerEpoch(),
                                                CONFIG,
                                                (restoredState, ignored) -> {}));
                prepared.resources().close();
                runtime.released();
                var before = runtime.resources.snapshot(0);
                for (var rejected : List.of(invalid, unknown))
                    assertEquals(
                            InvalidCheckpointException.Reason.STATE,
                            assertThrows(
                                            InvalidCheckpointException.class,
                                            () ->
                                                    RunController.restoreSubmission(
                                                            runtime.fresh(rejected.runId(), job),
                                                            rejected.checkpoint(),
                                                            rejected.ownerEpoch(),
                                                            CONFIG,
                                                            (restoredState, ignored) -> {}))
                                    .reason());
                assertEquals(before, runtime.resources.snapshot(0));
                assertEquals(1, oldCalls.get());
                assertEquals(1, newCalls.get());
                runtime.released();
            }
        } finally {
            old.complete(TaskOutcome.empty());
            fresh.complete(TaskOutcome.empty());
        }
    }

    private record ExecutionProbe(
            WeakReference<ActorAgentGraph> graph, WeakReference<Object> binding) {}

    @SuppressWarnings("unchecked")
    private static Map<?, ?> recoveryMap(RunRecovery recovery, String name) throws Exception {
        var field = RunRecovery.class.getDeclaredField(name);
        field.setAccessible(true);
        return (Map<?, ?>) field.get(recovery);
    }

    private static ExecutionProbe generatedProbe(
            RunRecovery recovery, ReferenceQueue<Object> queue, GraphEvolutionMode mode)
            throws Exception {
        String node = mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "fresh";
        for (var scope : recoveryMap(recovery, "scopes").values()) {
            var method = scope.getClass().getDeclaredMethod("graph");
            method.setAccessible(true);
            var graph = (ActorAgentGraph) method.invoke(scope);
            if (graph.nodes().containsKey(node))
                return new ExecutionProbe(
                        new WeakReference<>(graph, queue),
                        new WeakReference<>(graph.nodes().get(node).pipeline().get(0), queue));
        }
        throw new AssertionError("Generated execution scope missing");
    }

    private record HistoricalProbe(
            WeakReference<Object> binding, WeakReference<TaskCheckpointView> view) {}

    private static Values historicalRecoverySnapshot(Runtime runtime, Run run, UUID attemptId)
            throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (true) {
            var image = runtime.checkpoint(run);
            var history =
                    AttemptEffectCheckpoint.decode(
                            CheckpointValues.object(CheckpointValues.get(image, "effectHistory")),
                            CONFIG.maxRetainedAttemptRecords());
            var entry =
                    history.entries().values().stream()
                            .filter(value -> value.attempt().id().equals(attemptId))
                            .findFirst()
                            .orElse(null);
            if (entry != null
                    && entry.recoveryView().isPresent()
                    && entry.pendingTarget().isPresent()
                    && CheckpointValues.flag(entry.local(), "ended")
                    && CheckpointValues.flag(entry.local(), "actorStopped")
                    && CheckpointValues.number(entry.local(), "workers") == 0) {
                return image;
            }
            assertTrue(
                    System.nanoTime() < until,
                    "Historical SDK local cleanup and recovery target were not confirmed");
            Thread.sleep(1);
        }
    }

    private static HistoricalProbe historicalProbe(
            RunRecovery recovery, ReferenceQueue<Object> queue) throws Exception {
        var definitions = RunRecovery.class.getDeclaredField("definitions");
        definitions.setAccessible(true);
        assertNull(
                definitions.get(recovery),
                "Full historical definitions must be released after recovery preflight");
        for (var value : recoveryMap(recovery, "historicalBindings").values()) {
            var requestMethod = value.getClass().getDeclaredMethod("request");
            requestMethod.setAccessible(true);
            var request = (StopRecoveryRequest) requestMethod.invoke(value);
            if (!request.attempt().node().nodeId().equals("sdk")) continue;
            var bindingMethod = value.getClass().getDeclaredMethod("binding");
            bindingMethod.setAccessible(true);
            var binding = bindingMethod.invoke(value);
            return new HistoricalProbe(
                    new WeakReference<>(binding, queue),
                    new WeakReference<>(request.checkpoint(), queue));
        }
        throw new AssertionError("Historical generated SDK recovery binding missing");
    }

    @ParameterizedTest
    @ValueSource(strings = {"read", "write", "read_unknown", "write_unknown"})
    void endedGeneratedSdkRetainsUnconfirmedBindingsAndReleasesOnlyAfterConfirmedStop(
            String scenario) throws Exception {
        boolean write = scenario.startsWith("write"), unknown = scenario.endsWith("unknown");
        var configuration =
                CONFIG.toBuilder().maxAttemptsPerRun(7).maxRetainedAttemptRecords(8).build();
        var sdk = new CompletableFuture<TaskOutcome>();
        var sdkControl = new AtomicReference<AsyncTaskControl>();
        var calls = new AtomicInteger();
        var plans = new AtomicInteger();
        var original = new AtomicReference<AttemptIdentity>();
        var queries = new CopyOnWriteArrayList<CompletableFuture<StopRecoveryStatus>>();
        var plannerContext = new AtomicReference<>(new CompletableFuture<AsyncTaskContext>());
        var plannerReply = new CompletableFuture<TaskOutcome>();
        TaskReference sdkRef = new TaskReference("retained.effect.sdk", "1"),
                childRef = new TaskReference("retained.effect.child", "1"),
                freshRef = new TaskReference("retained.effect.fresh", "1"),
                plannerRef = new TaskReference("retained.effect.planner", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    sdkControl.set(context.control());
                                    original.set(context.attemptIdentity());
                                    return context.state()
                                            .compareAndSet(
                                                    "retained.intent",
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .thenCompose(ignored -> sdk);
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(original.get(), request.attempt());
                        assertEquals(
                                original.get().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("retained.intent")
                                        .data()
                                        .require("attempt", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        validateStopRecovery(configuration, context.request());
                        context.onCancellation(context::acknowledgeCancellation);
                        var response = new CompletableFuture<StopRecoveryStatus>();
                        queries.add(response);
                        return response;
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        sdkRef,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory);
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "sdk",
                                                        "executionPolicy",
                                                        Map.of("attemptTimeoutMillis", 200),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        sdkRef.type(),
                                                                        "version",
                                                                        sdkRef.version())))))));
        var childPolicy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(sdkRef)
                        .effects(
                                Set.of(
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Effect.WRITE))
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        tasks.registerVersion(
                new TaskDescriptor(
                        childRef,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    if (context.parameters().require("live", Boolean.class))
                                        context.requestEventWait(request(Duration.ofSeconds(60)));
                                    else {
                                        plans.incrementAndGet();
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.subgraph(
                                                                "retained.effect.plan",
                                                                document,
                                                                Values.empty())
                                                        .withFailurePolicy(
                                                                GraphEvolutionRequest.FailurePolicy
                                                                        .RETURN_OUTCOME));
                                    }
                                });
        tasks.registerVersion(
                new TaskDescriptor(
                        freshRef,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory) ignored -> context -> context.setResult("answer", 42));
        tasks.registerVersion(
                new TaskDescriptor(
                        plannerRef,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        ignored ->
                                (AsyncTask)
                                        context -> {
                                            plannerContext.get().complete(context);
                                            return plannerReply;
                                        });
        var child =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "child",
                                List.of(),
                                childPolicy,
                                tasks.bind(childRef, Values.empty()))
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(freshRef)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .fanOutNode(
                                        "target",
                                        List.of(),
                                        new FanOutDefinition(
                                                "items",
                                                child,
                                                FanOutLimits.defaults(),
                                                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                                                merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                        task(
                                                "retained.effect.parent",
                                                () ->
                                                        context ->
                                                                context.requestFanOut(
                                                                        new FanOutRequest(
                                                                                "items",
                                                                                List.of(
                                                                                        new FanOutItem(
                                                                                                "old",
                                                                                                Values
                                                                                                        .of(
                                                                                                                "live",
                                                                                                                false)),
                                                                                        new FanOutItem(
                                                                                                "live",
                                                                                                Values
                                                                                                        .of(
                                                                                                                "live",
                                                                                                                true)))))))
                                .evolvingNode(
                                        "planner",
                                        List.of(),
                                        policy,
                                        tasks.bind(plannerRef, Values.empty()))
                                .node(
                                        "keeper",
                                        List.of(),
                                        task(
                                                "retained.effect.keeper",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request(
                                                                                Duration.ofSeconds(
                                                                                        60)))))
                                .build());
        var job = MerakJob.of("retained.effect", graph).withTimeout(Duration.ofSeconds(75));
        StoredRun saved;
        AttemptEffectCheckpoint.Entry initial;
        try (var runtime = new Runtime(configuration)) {
            var run = runtime.submit(job);
            plannerContext.get().get(5, TimeUnit.SECONDS);
            eventually(
                    () ->
                            original.get() != null
                                    && run.index().snapshots().values().stream()
                                            .anyMatch(
                                                    node ->
                                                            node.identity().nodeId().equals("sdk")
                                                                    && node.state()
                                                                            == NodeState
                                                                                    .TIMED_OUT));
            eventually(
                    () ->
                            run.waits().size() == 2
                                    && run.index().snapshots().values().stream()
                                            .anyMatch(
                                                    node ->
                                                            node.identity().nodeId().equals("child")
                                                                    && node.state()
                                                                            == NodeState
                                                                                    .TIMED_OUT));
            var image = historicalRecoverySnapshot(runtime, run, original.get().id());
            initial =
                    AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(image, "effectHistory")),
                                    CONFIG.maxRetainedAttemptRecords())
                            .entries()
                            .get(original.get());
            assertNotNull(initial);
            assertFalse(initial.confirmed());
            assertTrue(initial.recoveryView().isPresent());
            var originalView =
                    StopRecoveryViewCheckpoint.decode(
                            initial.recoveryView().orElseThrow(), configuration);
            assertTrue(originalView.scopeParents().containsKey(original.get().node().path()));
            assertHistoricalViewsRejectCorruption(runtime, run, image);
            saved = persisted(run, image);
            runtime.cancel(run);
            assertTrue(sdkControl.get().acknowledgeCancellation());
            sdk.complete(TaskOutcome.empty());
            runtime.released();
        }
        plannerContext.set(new CompletableFuture<>());
        var queue = new ReferenceQueue<Object>();
        try (var runtime = new Runtime(configuration)) {
            var submission =
                    RunController.restoreSubmission(
                            runtime.fresh(saved.runId(), job),
                            saved.checkpoint(),
                            saved.ownerEpoch(),
                            configuration,
                            (restoredState, ignored) -> {});
            var probe = historicalProbe(submission.recovery(), queue);
            var run = runtime.submit(submission);
            var context =
                    assertInstanceOf(
                            AsyncTaskContext.class,
                            CompletableFuture.anyOf(plannerContext.get(), run.result())
                                    .get(5, TimeUnit.SECONDS),
                            () ->
                                    "Recovery ended before planner resumed: "
                                            + run.result().getNow(null));
            assertTrue(
                    context.state()
                            .compareAndSet(
                                    "retained.intent",
                                    1,
                                    Values.of("attempt", "new.owner.metadata"))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .applied());
            System.gc();
            assertNotNull(probe.binding().get());
            assertNotNull(probe.view().get());
            var stopping =
                    context.evolution()
                            .prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0, Set.of("target"), Duration.ofSeconds(10)))
                            .toCompletableFuture();
            eventually(() -> queries.size() == 1);
            assertFalse(stopping.isDone());
            System.gc();
            assertNotNull(probe.binding().get());
            assertNotNull(probe.view().get());
            if (unknown) {
                queries.get(0).complete(StopRecoveryStatus.UNKNOWN);
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> stopping.get(5, TimeUnit.SECONDS));
                assertEquals(
                        GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                        assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                .reason());
                System.gc();
                assertNotNull(probe.binding().get());
                assertNotNull(probe.view().get());
                var retry =
                        context.evolution()
                                .prepareEvolution(
                                        PrepareEvolutionRequest.stopping(
                                                0, Set.of("target"), Duration.ofSeconds(10)))
                                .toCompletableFuture();
                assertEquals(
                        GraphEvolutionException.Reason.TARGET_STARTED,
                        assertInstanceOf(
                                        GraphEvolutionException.class,
                                        assertThrows(
                                                        ExecutionException.class,
                                                        () -> retry.get(5, TimeUnit.SECONDS))
                                                .getCause())
                                .reason());
                plannerReply.complete(TaskOutcome.empty());
            } else {
                queries.get(0).complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                var hold = stopping.get(5, TimeUnit.SECONDS);
                assertEquals(PreparedEvolution.StopPhase.CONFIRMED, hold.stopPhase());
                var patch =
                        GraphPatch.builder()
                                .replaceNode(
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "target",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        freshRef.type(),
                                                                        "version",
                                                                        freshRef.version())))))
                                .build();
                plannerReply.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch(
                                        "retained.effect.replace", hold, patch)));
            }
            waiting(run, 1);
            assertEquals("keeper", run.waits().get(0).attempt().node().nodeId());
            if (unknown) {
                System.gc();
                assertNotNull(probe.binding().get());
                assertNotNull(probe.view().get());
            } else {
                for (int i = 0;
                        i < 40 && (probe.binding().get() != null || probe.view().get() != null);
                        i++) {
                    System.gc();
                    queue.remove(100);
                }
                assertNull(
                        probe.binding().get(),
                        "Confirmed generated recovery binding must be released while the root keeps running");
                assertNull(probe.view().get(), "Confirmed runtime recovery view must be released");
            }
            var image = runtime.checkpoint(run);
            var resolved =
                    AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(image, "effectHistory")),
                                    CONFIG.maxRetainedAttemptRecords())
                            .entries()
                            .get(original.get());
            assertEquals(!unknown, resolved.confirmed());
            assertEquals(unknown ? 0 : 2, resolved.resolvedEpoch());
            assertEquals(initial.local(), resolved.local());
            assertEquals(initial.bindings(), resolved.bindings());
            assertEquals(initial.recoveryView(), resolved.recoveryView());
            var resources = CheckpointValues.object(CheckpointValues.get(image, "resources"));
            assertEquals(unknown ? 6 : 7, CheckpointValues.number(resources, "attemptRecords"));
            assertEquals(1, CheckpointValues.number(resources, "recoveryRecords"));
            assertEquals(
                    unknown ? 7 : 8,
                    runtime.resources.snapshot(0).retainedAttemptRecords(),
                    "Collecting closures cannot refund pure attempt/effect history");
            saved = persisted(run, image, 3);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime(configuration)) {
            var submission =
                    RunController.restoreSubmission(
                            runtime.fresh(saved.runId(), job),
                            saved.checkpoint(),
                            saved.ownerEpoch(),
                            configuration,
                            (restoredState, ignored) -> {});
            var unresolved = unknown ? historicalProbe(submission.recovery(), queue) : null;
            assertEquals(
                    unknown ? 1 : 0,
                    recoveryMap(submission.recovery(), "historicalBindings").size());
            var run = runtime.submit(submission);
            waiting(run, 1);
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    runtime.signal(run, run.waits().get(0).event(UUID.randomUUID(), Values.empty()))
                            .status());
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            assertEquals(1, calls.get());
            assertEquals(1, plans.get());
            assertEquals(1, queries.size());
            runtime.released();
            if (unresolved != null) {
                for (int i = 0;
                        i < 40
                                && (unresolved.binding().get() != null
                                        || unresolved.view().get() != null);
                        i++) {
                    System.gc();
                    queue.remove(100);
                }
                assertNull(unresolved.binding().get());
                assertNull(unresolved.view().get());
            }
        } finally {
            plannerReply.complete(TaskOutcome.empty());
            sdk.complete(TaskOutcome.empty());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void recoveredClosedGeneratedScopesReleaseExecutableGraphsWhileKeepingTheirPureHistory(
            GraphEvolutionMode mode) throws Exception {
        var leaves = new AtomicInteger();
        var planners = new AtomicInteger();
        var tasks = new TaskRegistry();
        var leaf = new TaskReference("retained.leaf", "1");
        var planner = new TaskReference("retained.planner", "1");
        var keeper = new TaskReference("retained.keeper", "1");
        var descriptor =
                new TaskDescriptor(
                        leaf,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        tasks.registerVersion(
                descriptor,
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    leaves.incrementAndGet();
                                    context.setResult("answer", 42);
                                    context.requestEventWait(request(Duration.ofSeconds(60)));
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "fresh",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                List.of(Map.of("type", leaf.type(), "version", leaf.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "retained.plan", 0, GraphPatch.builder().replaceNode(node).build())
                        : new GraphEvolutionRequest(
                                "retained.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        tasks.registerVersion(
                new TaskDescriptor(
                        planner,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        ignored ->
                                context -> {
                                    planners.incrementAndGet();
                                    context.requestGraphEvolution(proposal);
                                });
        tasks.registerVersion(
                new TaskDescriptor(
                        keeper,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                (ResumableTaskFactory)
                        ignored ->
                                context ->
                                        context.requestEventWait(request(Duration.ofSeconds(60))));
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node("future", List.of("planner"), tasks.bind(keeper, Values.empty()));
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "keeper",
                    List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                    tasks.bind(keeper, Values.empty()));
        var job =
                MerakJob.of("retained", published(builder.build()))
                        .withTimeout(Duration.ofSeconds(75));
        StoredRun saved;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            saved = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
        }
        var queue = new ReferenceQueue<Object>();
        try (var runtime = new Runtime()) {
            var submission =
                    RunController.restoreSubmission(
                            runtime.fresh(saved.runId(), job),
                            saved.checkpoint(),
                            saved.ownerEpoch(),
                            CONFIG,
                            (restoredState, ignored) -> {});
            var recovery = submission.recovery();
            var probe = generatedProbe(recovery, queue, mode);
            var run = runtime.submit(submission);
            waiting(run, 1);
            System.gc();
            assertNotNull(probe.graph().get(), "Active generated graph must remain owned");
            assertNotNull(probe.binding().get());
            var leafWait = run.waits().get(0);
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    runtime.signal(run, leafWait.event(UUID.randomUUID(), Values.empty()))
                            .status());
            if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH) {
                assertTrue(run.result().get(8, TimeUnit.SECONDS).isSucceed());
                runtime.released();
            } else {
                eventually(
                        () ->
                                run.waits().size() == 1
                                        && run.waits()
                                                .get(0)
                                                .attempt()
                                                .node()
                                                .nodeId()
                                                .equals("keeper"));
                waiting(run, 1);
                var image = runtime.checkpoint(run);
                assertEquals(1, CheckpointValues.list(image, "scopes").size());
                assertEquals(
                        mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 2,
                        CheckpointValues.list(
                                        CheckpointValues.object(
                                                CheckpointValues.get(image, "scopeHistory")),
                                        "scopes")
                                .size());
                assertFalse(run.result().isDone());
                if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                    runtime.signal(
                            run, run.waits().get(0).event(UUID.randomUUID(), Values.empty()));
                    assertTrue(run.result().get(8, TimeUnit.SECONDS).isSucceed());
                    runtime.released();
                }
            }
            for (int i = 0;
                    i < 40 && (probe.graph().get() != null || probe.binding().get() != null);
                    i++) {
                System.gc();
                queue.remove(100);
            }
            assertNull(
                    probe.graph().get(),
                    "Closed generated execution graph must not remain in the recovery container");
            assertNull(probe.binding().get(), "Closed generated factory binding must be released");
            for (String name :
                    List.of(
                            "scopes",
                            "controls",
                            "activations",
                            "attempts",
                            "retryBudgets",
                            "retries",
                            "continuations",
                            "waits",
                            "pending",
                            "effectScopes",
                            "stopBindings",
                            "historicalBindings"))
                assertTrue(
                        recoveryMap(recovery, name).isEmpty(), "Recovery handoff retained " + name);
            assertEquals(1, leaves.get());
            assertEquals(1, planners.get());
            if (!run.result().isDone()) runtime.cancel(run);
            runtime.released();
        }
    }

    @Test
    void originalOwnerResumesJdbcImageWithoutReexecutingCompletedOrWaitingTasks() throws Exception {
        var roots = new AtomicInteger();
        var waits = new AtomicInteger();
        var successors = new AtomicInteger();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task(
                                                "root",
                                                () ->
                                                        context -> {
                                                            roots.incrementAndGet();
                                                            context.setResult("inherited", 7L);
                                                            context.setOutput("input", 9);
                                                        }))
                                .node(
                                        "wait",
                                        List.of("root"),
                                        task(
                                                "wait",
                                                () ->
                                                        context -> {
                                                            waits.incrementAndGet();
                                                            context.setOutput(
                                                                    "saved",
                                                                    context.input("root")
                                                                            .require(
                                                                                    "input",
                                                                                    Integer.class));
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .node(
                                        "next",
                                        List.of("wait"),
                                        task(
                                                "next",
                                                () ->
                                                        context -> {
                                                            successors.incrementAndGet();
                                                            context.setResult(
                                                                    "answer",
                                                                    WaitResult.from(
                                                                                    context.input(
                                                                                            "wait"))
                                                                            .payload()
                                                                            .require(
                                                                                    "answer",
                                                                                    Integer.class));
                                                            context.setResult(
                                                                    "saved",
                                                                    context.input("wait")
                                                                            .require(
                                                                                    "saved",
                                                                                    Integer.class));
                                                        }))
                                .build());
        var job = MerakJob.of("resume", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        WaitSnapshot original;
        EventSnapshot events;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            original = run.waits().get(0);
            events = run.index().events();
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var restored = run.waits().get(0);
            assertEquals(original.waitId(), restored.waitId());
            assertEquals(original.attempt().id(), restored.attempt().id());
            assertEquals(original.expiresAt(), restored.expiresAt());
            assertEquals(2, restored.attempt().ownerEpoch());
            assertEquals(
                    EventReceipt.Status.WRONG_IDENTITY,
                    runtime.signal(run, original.event(UUID.randomUUID(), Values.of("answer", 1)))
                            .status());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    runtime.signal(run, restored.event(UUID.randomUUID(), Values.of("answer", 42)))
                            .status());
            var result = run.result().get(8, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(9, result.result().get("saved", Integer.class).get());
            assertEquals(7L, result.result().get("inherited", Long.class).get());
            assertEquals(1, roots.get());
            assertEquals(1, waits.get());
            assertEquals(1, successors.get());
            assertEquals(1, run.index().snapshots().get("wait").attemptsStarted());
            assertTrue(run.index().events().lastSequence() > events.lastSequence());
            runtime.released();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop", "nested"})
    void originalOwnerHydratesDynamicTreeWindowsIterationsHistoryAndNodeAccounting(String mode)
            throws Exception {
        var waits = new AtomicInteger();
        var finishes = new AtomicInteger();
        var parents = new AtomicInteger();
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
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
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
                                                                            .get("n")
                                                                            .map(
                                                                                    value ->
                                                                                            (Integer)
                                                                                                    value)
                                                                            .orElse(0)
                                                                    + 1;
                                                    if (mode.equals("fanout"))
                                                        context.setResult(
                                                                "answer",
                                                                context.parameters()
                                                                        .require(
                                                                                "n",
                                                                                Integer.class));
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
        if (mode.equals("fanout")) {
            var definition =
                    new FanOutDefinition(
                            "items",
                            body,
                            new FanOutLimits(5, 20, 4, 2, 16000, 64000),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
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
                                                                        java.util.stream.IntStream
                                                                                .range(0, 5)
                                                                                .mapToObj(
                                                                                        i ->
                                                                                                new FanOutItem(
                                                                                                        "key"
                                                                                                                + i,
                                                                                                        Values
                                                                                                                .of(
                                                                                                                        "n",
                                                                                                                        i)))
                                                                                .toList()));
                                                    }))
                            .build();
        } else if (mode.equals("loop"))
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
                    ActorAgentGraph.builder()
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
                                                                            Values.of("n", 0),
                                                                            java.util.Optional
                                                                                    .empty()))))
                            .build();
            var expansion =
                    new FanOutDefinition(
                            "items",
                            child,
                            new FanOutLimits(3, 5, 4, 2, 16000, 64000),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            graph =
                    ActorAgentGraph.builder()
                            .fanOutNode(
                                    "parent",
                                    List.of(),
                                    expansion,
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
                                                                                        Values
                                                                                                .empty()),
                                                                                new FanOutItem(
                                                                                        "b",
                                                                                        Values
                                                                                                .empty()))));
                                                    }))
                            .build();
        }
        var job = MerakJob.of("dynamic", published(graph)).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, mode.equals("loop") ? 1 : 2);
            if (mode.equals("loop")) {
                var wait = run.waits().get(0);
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()))
                                .status());
                eventually(
                        () ->
                                run.waits().size() == 1
                                        && !run.waits().get(0).waitId().equals(wait.waitId()));
                waiting(run, 1);
            }
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            var signaled = new HashSet<UUID>();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(10),
                    () -> {
                        while (!run.result().isDone()) {
                            for (var wait : run.waits())
                                if (signaled.add(wait.waitId()))
                                    assertEquals(
                                            EventReceipt.Status.ACCEPTED,
                                            runtime.signal(
                                                            run,
                                                            wait.event(
                                                                    UUID.randomUUID(),
                                                                    Values.empty()))
                                                    .status());
                            Thread.sleep(1);
                        }
                    });
            var result = run.result().get();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, parents.get());
            int expected = mode.equals("fanout") ? 5 : mode.equals("loop") ? 3 : 6;
            assertEquals(expected, waits.get());
            assertEquals(expected, finishes.get());
            assertTrue(
                    run.index().snapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            if (mode.equals("loop")) {
                var value = LoopResult.from(result.outputs().get("parent"));
                assertEquals(3, value.iterations());
                assertEquals(2, value.droppedHistory());
                assertEquals(3, value.history().get(0).number());
            }
            if (mode.equals("fanout"))
                assertEquals(
                        List.of("key0", "key1", "key2", "key3", "key4"),
                        FanOutResult.from(result.outputs().get("parent")).items().stream()
                                .map(FanOutResult.Item::key)
                                .toList());
            runtime.released();
        }
    }

    @Test
    void repeatedRealJdbcClaimsKeepCompletedFanOutChildrenAndLogicalIdentitiesAcrossThreeOwners()
            throws Exception {
        var waits = new AtomicInteger();
        var completed = new AtomicInteger();
        var parents = new AtomicInteger();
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
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
                                                }))
                        .node(
                                "result",
                                List.of("wait"),
                                task(
                                        "result",
                                        () ->
                                                context -> {
                                                    completed.incrementAndGet();
                                                    context.setResult(
                                                            "ordinal",
                                                            context.parameters()
                                                                    .require(
                                                                            "ordinal",
                                                                            Integer.class));
                                                }))
                        .build();
        var definition =
                new FanOutDefinition(
                        "items",
                        body,
                        new FanOutLimits(5, 10, 2, 2, 16000, 64000),
                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                published(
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
                                                                            java.util.stream
                                                                                    .IntStream
                                                                                    .range(0, 5)
                                                                                    .mapToObj(
                                                                                            i ->
                                                                                                    new FanOutItem(
                                                                                                            "k"
                                                                                                                    + i,
                                                                                                            Values
                                                                                                                    .of(
                                                                                                                            "ordinal",
                                                                                                                            i)))
                                                                                    .toList()));
                                                        }))
                                .build());
        var job = MerakJob.of("repeated", graph).withTimeout(Duration.ofSeconds(25));
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            StoredRun owned;
            UUID parentToken;
            try (var runtime = new Runtime()) {
                var run = runtime.submit(job);
                waiting(run, 2);
                var wait = run.waits().get(0);
                runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
                eventually(() -> completed.get() == 1 && run.waits().size() == 2);
                waiting(run, 2);
                var image = runtime.checkpoint(run);
                parentToken =
                        run.index()
                                .snapshots()
                                .get("parent")
                                .latestAttempt()
                                .orElseThrow()
                                .identity()
                                .id();
                var initial =
                        new StoredRun(
                                run.submission().id(),
                                0,
                                1,
                                graph.graphReference().orElseThrow(),
                                new TaskReference("owner.checkpoint", "1"),
                                Instant.now(),
                                Optional.empty(),
                                RunState.WAITING,
                                true,
                                image);
                assertTrue(store.create(initial));
                owned = store.claim(initial.runId(), 0, 1).orElseThrow();
                runtime.cancel(run);
            }
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(job, owned.runId(), owned.checkpoint(), owned.ownerEpoch());
                waiting(run, 2);
                assertEquals(3, waits.get());
                assertEquals(1, completed.get());
                assertEquals(
                        parentToken,
                        run.index()
                                .snapshots()
                                .get("parent")
                                .latestAttempt()
                                .orElseThrow()
                                .identity()
                                .id());
                var wait = run.waits().get(0);
                runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
                eventually(() -> completed.get() == 2 && run.waits().size() == 2);
                waiting(run, 2);
                var next =
                        new StoredRun(
                                owned.runId(),
                                owned.revision() + 1,
                                owned.ownerEpoch(),
                                owned.graph(),
                                owned.codec(),
                                owned.createdAt(),
                                owned.deadline(),
                                RunState.WAITING,
                                true,
                                runtime.checkpoint(run));
                assertEquals(
                        RunStore.WriteResult.APPLIED,
                        store.commit(new StoreCommit(owned.revision(), next, List.of(), Set.of())));
                owned = store.claim(next.runId(), next.revision(), next.ownerEpoch()).orElseThrow();
                runtime.cancel(run);
            }
            assertEquals(3, owned.ownerEpoch());
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(job, owned.runId(), owned.checkpoint(), owned.ownerEpoch());
                waiting(run, 2);
                var delivered = new HashSet<UUID>();
                assertTimeoutPreemptively(
                        Duration.ofSeconds(8),
                        () -> {
                            while (!run.result().isDone()) {
                                for (var wait : run.waits())
                                    if (delivered.add(wait.waitId()))
                                        runtime.signal(
                                                run, wait.event(UUID.randomUUID(), Values.empty()));
                                Thread.sleep(1);
                            }
                        });
                var result = run.result().get();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(5, waits.get());
                assertEquals(5, completed.get());
                assertEquals(1, parents.get());
                var items = FanOutResult.from(result.outputs().get("parent")).items();
                for (int i = 0; i < items.size(); i++)
                    assertEquals(i, items.get(i).result().require("ordinal", Integer.class));
                runtime.released();
            }
        }
    }

    @Test
    void retryWaitingOwnerKeepsAttemptCountBackoffAndSpentAdmission() throws Exception {
        var calls = new AtomicInteger();
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ofMillis(800),
                        Duration.ofMillis(800),
                        1,
                        0,
                        Duration.ofSeconds(15),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "node",
                                        List.of(),
                                        new NodeExecutionPolicy(
                                                Duration.ZERO, Duration.ZERO, retry, null),
                                        task(
                                                "retry",
                                                () ->
                                                        context -> {
                                                            if (calls.incrementAndGet() == 1)
                                                                throw new RetryableTaskException(
                                                                        "private_message");
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    15)));
                                                        }))
                                .build());
        var job = MerakJob.of("retry", graph).withTimeout(Duration.ofSeconds(20));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(
                    () ->
                            Optional.ofNullable(run.index().snapshots().get("node"))
                                    .map(node -> node.state() == NodeState.RETRY_WAIT)
                                    .orElse(false));
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            assertEquals(2, wait.attempt().number());
            assertEquals(2, calls.get());
            assertEquals(2, runtime.resources.snapshot(0).retainedAttemptRecords());
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(8, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void interruptedAsyncAttemptUsesDeclaredReadRetryAndNeverReplaysUnknownWrite(boolean write)
            throws Exception {
        var calls = new AtomicInteger();
        var pending = new CompletableFuture<TaskOutcome>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("async", "1"),
                        ConfigurationSchema.anyObject(),
                        write ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                        write
                                ? TaskDescriptor.Recovery.IDEMPOTENT
                                : TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var binding =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context ->
                                                        calls.incrementAndGet() == 1
                                                                ? pending
                                                                : CompletableFuture.completedFuture(
                                                                        TaskOutcome.result(
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42))))
                        .bind(descriptor.reference(), Values.empty());
        var retry =
                new RetryPolicy(
                        3,
                        Duration.ZERO,
                        Duration.ZERO,
                        1,
                        0,
                        Duration.ofSeconds(10),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var job =
                MerakJob.of(
                                "unknown",
                                published(
                                        ActorAgentGraph.builder()
                                                .policyNode(
                                                        "node",
                                                        List.of(),
                                                        new NodeExecutionPolicy(
                                                                Duration.ZERO,
                                                                Duration.ZERO,
                                                                retry,
                                                                null),
                                                        binding)
                                                .build()))
                        .withTimeout(Duration.ofSeconds(20));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(
                    () ->
                            Optional.ofNullable(run.index().snapshots().get("node"))
                                    .map(node -> node.state() == NodeState.ASYNC_WAIT)
                                    .orElse(false));
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            var result = run.result().get(8, TimeUnit.SECONDS);
            if (write) {
                assertFalse(result.isSucceed());
                assertInstanceOf(UncertainAsyncOperationException.class, result.cause());
                assertEquals(1, calls.get());
            } else {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(2, calls.get());
            }
            runtime.released();
        }
    }

    @Test
    void malformedOwnerTreesRejectBeforeDispatchAndReleaseAllRestoredReservations()
            throws Exception {
        var factories = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("wait", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var binding =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context ->
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                })
                        .bind(descriptor.reference(), Values.empty());
        var child = ActorAgentGraph.builder().node("wait", List.of(), binding).build();
        var expansion =
                new FanOutDefinition(
                        "items",
                        child,
                        new FanOutLimits(3, 3, 2, 1, 10000, 10000),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .fanOutNode(
                                        "parent",
                                        List.of(),
                                        expansion,
                                        task(
                                                "parent",
                                                () ->
                                                        context ->
                                                                context.requestFanOut(
                                                                        new FanOutRequest(
                                                                                "items",
                                                                                List.of(
                                                                                        new FanOutItem(
                                                                                                "a",
                                                                                                Values
                                                                                                        .empty()),
                                                                                        new FanOutItem(
                                                                                                "b",
                                                                                                Values
                                                                                                        .empty()),
                                                                                        new FanOutItem(
                                                                                                "c",
                                                                                                Values
                                                                                                        .empty()))))))
                                .build());
        var job = MerakJob.of("invalid", graph).withTimeout(Duration.ofSeconds(25));
        Values image;
        UUID id;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            id = run.submission().id();
            image = runtime.checkpoint(run);
            runtime.cancel(run);
        }
        int before = factories.get();
        for (var mutation :
                List.of(
                        "version",
                        "epoch",
                        "clock",
                        "clock_origin",
                        "nodes",
                        "attempts",
                        "wait_quota",
                        "scope_missing",
                        "scope_duplicate",
                        "scope_parent",
                        "control_missing",
                        "activation_missing",
                        "activation_outcome",
                        "clock_missing",
                        "wait_missing",
                        "wait_duplicate",
                        "history_missing",
                        "pending_fake")) {
            try (var runtime = new Runtime()) {
                Values invalid =
                        switch (mutation) {
                            case "version" -> with(image, "formatVersion", 99);
                            case "epoch" -> image;
                            case "clock" ->
                                    with(
                                            image,
                                            "budget",
                                            new DeadlineBudget(0, Duration.ZERO)
                                                    .checkpoint(
                                                            Instant.parse(
                                                                    CheckpointValues.text(
                                                                            image, "savedAt")),
                                                            0)
                                                    .asMap());
                            case "clock_origin" ->
                                    with(
                                            image,
                                            "savedAt",
                                            Instant.parse(CheckpointValues.text(image, "savedAt"))
                                                    .plusSeconds(1)
                                                    .toString());
                            case "nodes" -> withNested(image, "resources", "nodes", 2);
                            case "attempts" -> withNested(image, "resources", "attemptRecords", 0);
                            case "wait_quota" -> withNested(image, "resources", "eventWaits", 0);
                            case "scope_missing" ->
                                    with(
                                            image,
                                            "scopes",
                                            List.of(CheckpointValues.list(image, "scopes").get(0)));
                            case "scope_duplicate" -> {
                                var rows =
                                        new ArrayList<Object>(
                                                CheckpointValues.list(image, "scopes"));
                                rows.add(rows.get(1));
                                yield with(image, "scopes", rows);
                            }
                            case "scope_parent" -> {
                                var rows =
                                        new ArrayList<Object>(
                                                CheckpointValues.list(image, "scopes"));
                                rows.set(
                                        1,
                                        with(
                                                        CheckpointValues.object(rows.get(1)),
                                                        "parent",
                                                        List.of())
                                                .asMap());
                                yield with(image, "scopes", rows);
                            }
                            case "control_missing" -> with(image, "controls", List.of());
                            case "activation_missing" -> with(image, "active", List.of());
                            case "clock_missing" -> with(image, "retryClocks", List.of());
                            case "activation_outcome" -> {
                                var rows =
                                        new ArrayList<Object>(
                                                CheckpointValues.list(image, "active"));
                                var row = CheckpointValues.object(rows.get(0));
                                rows.set(
                                        0,
                                        withNested(
                                                        row,
                                                        "activation",
                                                        "outcomes",
                                                        Map.of(
                                                                "private_payload",
                                                                CheckpointValues.outcome(
                                                                        InputOutcome.state(
                                                                                NodeState
                                                                                        .PENDING))))
                                                .asMap());
                                yield with(image, "active", rows);
                            }
                            case "wait_missing" -> with(image, "waits", List.of());
                            case "wait_duplicate" -> {
                                var rows =
                                        new ArrayList<Object>(
                                                CheckpointValues.list(image, "waits"));
                                rows.add(rows.get(0));
                                yield with(image, "waits", rows);
                            }
                            case "history_missing" ->
                                    withNested(image, "history", "nodes", List.of());
                            case "pending_fake" ->
                                    with(
                                            image,
                                            "pending",
                                            List.of(
                                                    CheckpointValues.get(
                                                            CheckpointValues.object(
                                                                    CheckpointValues.list(
                                                                                    image,
                                                                                    "controls")
                                                                            .get(0)),
                                                            "staged")));
                            default -> throw new AssertionError(mutation);
                        };
                var candidate = runtime.fresh(id, job);
                var failure =
                        assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        RunController.restoreSubmission(
                                                candidate,
                                                invalid,
                                                mutation.equals("epoch") ? 0 : 2,
                                                CONFIG,
                                                (restoredState, ignored) -> {}),
                                mutation);
                assertNull(failure.getCause(), mutation);
                assertFalse(failure.toString().contains("private_payload"), mutation);
                assertEquals(before, factories.get(), mutation);
                runtime.released();
            }
        }
    }

    @Test
    void checkpointEncodingRunsOnCompilerAndBlockedEncodingCannotBlockSignalOrLeaveReplyPending()
            throws Exception {
        var job =
                MerakJob.of(
                                "capture",
                                published(
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "wait",
                                                        List.of(),
                                                        task(
                                                                "wait",
                                                                () ->
                                                                        context ->
                                                                                context
                                                                                        .requestEventWait(
                                                                                                request(
                                                                                                        Duration
                                                                                                                .ofSeconds(
                                                                                                                        15)))))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(20));
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var thread = new AtomicReference<String>();
            var reply =
                    new CompletableFuture<Values>() {
                        @Override
                        public boolean complete(Values value) {
                            thread.set(Thread.currentThread().getName());
                            return super.complete(value);
                        }
                    };
            runtime.capture(run, reply);
            assertNotNull(reply.get(5, TimeUnit.SECONDS));
            eventually(() -> thread.get() != null);
            assertEquals("owner-test-compiler", thread.get());
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            try {
                runtime.compilers.execute(
                        () -> {
                            entered.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        });
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var pending = new CompletableFuture<Values>();
                runtime.capture(run, pending);
                eventually(() -> runtime.compilers.getQueue().size() == 1);
                var wait = run.waits().get(0);
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()))
                                .status());
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                assertThrows(CancellationException.class, () -> pending.get(5, TimeUnit.SECONDS));
                runtime.released();
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"job", "wait", "attempt"})
    void originalOwnerExpiresRestoredAbsoluteDeadlineWithoutReexecutingWaitingTask(String dimension)
            throws Exception {
        var calls = new AtomicInteger();
        var job =
                MerakJob.of(
                                "expiry",
                                published(
                                        ActorAgentGraph.builder()
                                                .policyNode(
                                                        "wait",
                                                        List.of(),
                                                        new NodeExecutionPolicy(
                                                                Duration.ofMillis(
                                                                        dimension.equals("attempt")
                                                                                ? 500
                                                                                : 0),
                                                                Duration.ZERO,
                                                                RetryPolicy.none(),
                                                                null),
                                                        task(
                                                                "wait",
                                                                () ->
                                                                        context -> {
                                                                            calls.incrementAndGet();
                                                                            context
                                                                                    .requestEventWait(
                                                                                            request(
                                                                                                    dimension
                                                                                                                    .equals(
                                                                                                                            "wait")
                                                                                                            ? Duration
                                                                                                                    .ofMillis(
                                                                                                                            500)
                                                                                                            : Duration
                                                                                                                    .ofMinutes(
                                                                                                                            5)));
                                                                        }))
                                                .build()))
                        .withTimeout(
                                dimension.equals("job") ? Duration.ofMillis(500) : Duration.ZERO);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            var expired = run.result().get(5, TimeUnit.SECONDS);
            assertFalse(expired.isSucceed());
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertFalse(result.isSucceed());
            assertEquals(1, calls.get());
            if (dimension.equals("job"))
                assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            else if (dimension.equals("wait"))
                assertInstanceOf(EventWaitTimeoutException.class, result.cause());
            else assertInstanceOf(AttemptTimeoutException.class, result.cause());
            runtime.released();
        }
    }

    @Test
    void anySuccessFrozenActivationStaysUnchangedAfterTheOtherPredecessorCompletesAndOwnerRestarts()
            throws Exception {
        var slow = new CompletableFuture<TaskOutcome>();
        var calls = new AtomicInteger();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .node(
                                        "fast",
                                        List.of(),
                                        task(
                                                "fast",
                                                () ->
                                                        context -> {
                                                            context.setOutput("winner", true);
                                                            context.setResult("shared", "fast");
                                                        }))
                                .node(
                                        "slow",
                                        List.of(),
                                        task("slow", () -> (AsyncTask) context -> slow))
                                .controlledNode(
                                        "join",
                                        List.of("fast", "slow"),
                                        new NodeControls(
                                                Map.of(), JoinPolicy.ANY_SUCCESS, Set.of()),
                                        task(
                                                "join",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            assertEquals(
                                                                    Optional.of("fast"),
                                                                    context.joinWinner());
                                                            context.setOutput(
                                                                    "frozen",
                                                                    context.inheritedResult()
                                                                            .require(
                                                                                    "shared",
                                                                                    String.class));
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .build());
        var job = MerakJob.of("winner", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(() -> run.waits().size() == 1);
            slow.complete(TaskOutcome.result(Values.of("shared", "slow")));
            waiting(run, 1);
            var image = runtime.checkpoint(run);
            assertEquals("fast", frozenInherited(image).require("shared", String.class));
            stored = persisted(run, image);
            runtime.cancel(run);
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            assertEquals(
                    "fast",
                    frozenInherited(runtime.checkpoint(run)).require("shared", String.class));
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed());
            assertEquals("fast", result.outputs().get("join").require("frozen", String.class));
            assertEquals(1, calls.get());
            runtime.released();
        }
    }

    private static Values frozenInherited(Values image) {
        return CheckpointValues.list(image, "active").stream()
                .map(CheckpointValues::object)
                .map(row -> CheckpointValues.object(CheckpointValues.get(row, "activation")))
                .filter(
                        row ->
                                CheckpointValues.attempt(CheckpointValues.get(row, "attempt"))
                                        .node()
                                        .nodeId()
                                        .equals("join"))
                .map(row -> ExpansionValues.fromDocument(CheckpointValues.get(row, "inherited")))
                .findFirst()
                .orElseThrow();
    }

    @Test
    void nonEncodableMemoryOutputRejectsExportWithoutExecutingObjectMethodsOrStoppingOwner()
            throws Exception {
        var privateValue =
                new Object() {
                    @Override
                    public String toString() {
                        throw new AssertionError("No host serialization");
                    }
                };
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .node(
                                        "root",
                                        List.of(),
                                        task(
                                                "root",
                                                () ->
                                                        context ->
                                                                context.setResult(
                                                                        "opaque", privateValue)))
                                .node(
                                        "wait",
                                        List.of("root"),
                                        task(
                                                "wait",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request(
                                                                                Duration.ofSeconds(
                                                                                        15)))))
                                .build());
        try (var runtime = new Runtime()) {
            var run =
                    runtime.submit(
                            MerakJob.of("opaque", graph).withTimeout(Duration.ofSeconds(20)));
            waiting(run, 1);
            var failure = assertThrows(ExecutionException.class, () -> runtime.checkpoint(run));
            assertInstanceOf(InvalidCheckpointException.class, failure.getCause());
            assertNull(failure.getCause().getCause());
            assertFalse(run.result().isDone());
            var wait = run.waits().get(0);
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty())).status());
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed());
            assertSame(privateValue, result.result().get("opaque").orElseThrow());
            runtime.released();
        }
    }

    private static MerakJob archivedFixedJob(
            String mode, AtomicInteger sources, AtomicInteger children) {
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "body",
                                List.of(),
                                task(
                                        "archived.body",
                                        () ->
                                                context -> {
                                                    children.incrementAndGet();
                                                    if (mode.equals("loop")) {
                                                        int next =
                                                                context.parameters()
                                                                                .require(
                                                                                        "n",
                                                                                        Integer
                                                                                                .class)
                                                                        + 1;
                                                        (next == 2
                                                                        ? LoopStep.finish(
                                                                                Values.of(
                                                                                        "n", next),
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42))
                                                                        : LoopStep.next(
                                                                                Values.of(
                                                                                        "n", next)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                    } else context.setResult("answer", 42);
                                                }))
                        .build();
        var builder = ActorAgentGraph.builder();
        if (mode.equals("loop"))
            builder.loopNode(
                    "source",
                    List.of(),
                    new LoopDefinition("rounds", body, LoopLimits.defaults()),
                    task(
                            "archived.source",
                            () ->
                                    context -> {
                                        sources.incrementAndGet();
                                        context.requestLoop(
                                                new LoopRequest(
                                                        "rounds",
                                                        Values.of("n", 0),
                                                        java.util.Optional.empty()));
                                    }));
        else
            builder.fanOutNode(
                    "source",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            body,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    task(
                            "archived.source",
                            () ->
                                    context -> {
                                        sources.incrementAndGet();
                                        context.requestFanOut(
                                                new FanOutRequest(
                                                        "items",
                                                        mode.equals("empty")
                                                                ? List.of()
                                                                : List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty()),
                                                                        new FanOutItem(
                                                                                "two",
                                                                                Values.empty()))));
                                    }));
        var dormant = GraphEvolutionPolicy.builder(new TaskRegistry(), "handlers.1").build();
        builder.evolvingNode(
                "capability",
                List.of("source"),
                dormant,
                task("archived.capability", () -> context -> {}));
        builder.node(
                "wait",
                List.of("capability"),
                task(
                        "archived.wait",
                        () ->
                                context ->
                                        context.requestEventWait(request(Duration.ofSeconds(20)))));
        return MerakJob.of("scope.archive", published(builder.build()))
                .withTimeout(Duration.ofSeconds(25));
    }

    private static ScopeHistoryCheckpoint.Image scopeHistory(
            UUID run, Values checkpoint, long epoch) {
        var root = CheckpointValues.object(CheckpointValues.list(checkpoint, "scopes").get(0));
        var protocol =
                CoordinatorCheckpoint.decode(
                                CheckpointValues.object(CheckpointValues.get(root, "coordinator")))
                        .protocol();
        return ScopeHistoryCheckpoint.decode(
                run,
                epoch,
                protocol.ownerEpoch(),
                protocol.revision(),
                CONFIG.maxNodesPerRun(),
                CONFIG.maxAttemptsPerRun(),
                CheckpointValues.object(CheckpointValues.get(checkpoint, "scopeHistory")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop"})
    void declaredEvolutionArchivesClosedFixedScopesWithStableIdentitiesAcrossJdbcRestore(
            String mode) throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob(mode, sources, children);
        StoredRun stored;
        ScopeHistoryCheckpoint.Image original;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            assertEquals(5, CheckpointValues.number(checkpoint, "formatVersion"));
            original = scopeHistory(run.submission().id(), checkpoint, 2);
            assertEquals(3, original.scopes().size());
            assertEquals(
                    2,
                    original.scopes().values().stream()
                            .filter(ScopeHistoryCheckpoint.Scope::closed)
                            .count());
            assertEquals(5, original.instanceNodes());
            assertEquals(5, original.attempts());
            assertEquals(
                    CheckpointValues.number(
                            CheckpointValues.object(CheckpointValues.get(checkpoint, "resources")),
                            "nodes"),
                    original.instanceNodes());
            assertTrue(
                    original.scopes().values().stream()
                            .allMatch(scope -> scope.origin().parentRevision() == 0));
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var restored = scopeHistory(stored.runId(), runtime.checkpoint(run), 3);
            for (var entry : original.scopes().entrySet())
                if (!entry.getKey().equals("/"))
                    assertEquals(entry.getValue(), restored.scopes().get(entry.getKey()));
            assertEquals(original.instanceNodes(), restored.instanceNodes());
            assertEquals(original.attempts(), restored.attempts());
            assertEquals(3, run.index().topologySnapshots().size());
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            assertEquals(1, sources.get());
            assertEquals(2, children.get());
            runtime.released();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "parent_revision",
                "definition",
                "parent_epoch",
                "parent_generation",
                "initial_hash",
                "effective_hash",
                "missing_scope",
                "duplicate_scope",
                "depth",
                "unknown"
            })
    void archivedScopeCorruptionIsRejectedBeforeGlobalAdmissionOrAnyFactory(String corruption)
            throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob("fanout", sources, children);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        var checkpoint = stored.checkpoint();
        var history = CheckpointValues.object(CheckpointValues.get(checkpoint, "scopeHistory"));
        var rows = new ArrayList<Object>(CheckpointValues.list(history, "scopes"));
        var child = CheckpointValues.object(rows.get(1));
        var origin = CheckpointValues.object(CheckpointValues.get(child, "origin"));
        switch (corruption) {
            case "parent_revision" -> origin = with(origin, "parentRevision", 1);
            case "definition" -> origin = with(origin, "definition", "absent");
            case "parent_epoch" ->
                    origin =
                            with(
                                    origin,
                                    "parent",
                                    List.of(
                                            with(
                                                            CheckpointValues.object(
                                                                    CheckpointValues.list(
                                                                                    origin,
                                                                                    "parent")
                                                                            .get(0)),
                                                            "ownerEpoch",
                                                            stored.ownerEpoch())
                                                    .asMap()));
            case "parent_generation" -> {
                var parent =
                        CheckpointValues.object(CheckpointValues.list(origin, "parent").get(0));
                var node = CheckpointValues.object(CheckpointValues.get(parent, "node"));
                origin =
                        with(
                                origin,
                                "parent",
                                List.of(
                                        with(parent, "node", with(node, "generation", 1).asMap())
                                                .asMap()));
            }
            case "initial_hash" -> child = with(child, "initialHash", "b".repeat(64));
            case "effective_hash" -> child = with(child, "effectiveHash", "b".repeat(64));
            case "depth" -> origin = with(origin, "depth", 0);
            case "unknown" -> child = with(child, "private", "private-marker");
            case "missing_scope", "duplicate_scope" -> {}
            default -> throw new AssertionError(corruption);
        }
        rows.set(1, with(child, "origin", origin.asMap()).asMap());
        if (corruption.equals("missing_scope")) rows.remove(1);
        if (corruption.equals("duplicate_scope")) rows.add(rows.get(1));
        var invalid = with(checkpoint, "scopeHistory", with(history, "scopes", rows).asMap());
        try (var runtime = new Runtime()) {
            var fresh = runtime.fresh(stored.runId(), job);
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () ->
                                    RunController.restoreSubmission(
                                            fresh,
                                            invalid,
                                            stored.ownerEpoch(),
                                            CONFIG,
                                            (restoredState, ignored) -> {}));
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private-marker"));
            runtime.released();
            assertEquals(1, sources.get());
            assertEquals(2, children.get());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void
            originalOwnerExportsAndResumesAllFourEvolutionModesFromJdbcWithoutRepeatingPlannerOrGeneratedWork(
                    GraphEvolutionMode mode) throws Exception {
        var sourceCalls = new AtomicInteger();
        var generatedCalls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var unit = new TaskReference("archive.unit", "1");
        var waitRef = new TaskReference("archive.wait", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        unit,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            generatedCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        waitRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(20))));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(unit)
                        .allowTask(waitRef)
                        .modes(EnumSet.allOf(GraphEvolutionMode.class))
                        .build();
        var nodes = new ArrayList<Object>();
        nodes.add(
                Map.of(
                        "id",
                        "work",
                        "tasks",
                        List.of(Map.of("type", unit.type(), "version", unit.version()))));
        if (mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            nodes.add(
                    Map.of(
                            "id",
                            "wait",
                            "dependsOn",
                            List.of("work"),
                            "tasks",
                            List.of(Map.of("type", waitRef.type(), "version", waitRef.version()))));
        var document = GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", nodes)));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "plan",
                                0,
                                GraphPatch.builder()
                                        .replaceNode(
                                                Values.copyOf(
                                                        Map.of(
                                                                "id",
                                                                "future",
                                                                "dependsOn",
                                                                List.of("planner"),
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                unit.type(),
                                                                                "version",
                                                                                unit.version())))))
                                        .build())
                        : new GraphEvolutionRequest(
                                "plan",
                                mode,
                                0,
                                document,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                task(
                                        "archive.planner",
                                        () ->
                                                context -> {
                                                    sourceCalls.incrementAndGet();
                                                    context.requestGraphEvolution(proposal);
                                                }));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node(
                    "future",
                    List.of("planner"),
                    task("archive.old", () -> context -> oldCalls.incrementAndGet()));
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "wait",
                    List.of(mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "planner"),
                    tasks.bind(waitRef, Values.empty()));
        var job =
                MerakJob.of("memory.scope.archive", published(builder.build()))
                        .withTimeout(Duration.ofSeconds(25));
        ScopeHistoryCheckpoint.Image archive;
        EvolutionOperations operations;
        java.util.function.Supplier<Values> captured;
        Values frozen;
        Values resourceData;
        IndexCheckpoint.Image indexHistory;
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            captured = ScopeHistoryCheckpoint.capture(run.submission().id(), run.index());
            frozen = captured.get();
            archive =
                    ScopeHistoryCheckpoint.decode(
                            run.submission().id(),
                            2,
                            run.submission()
                                    .identities()
                                    .get()
                                    .lastAttempt()
                                    .orElseThrow()
                                    .ownerEpoch(),
                            run.submission().identities().get().revision(),
                            CONFIG.maxNodesPerRun(),
                            CONFIG.maxAttemptsPerRun(),
                            EvolutionOperationsCheckpointTest.stored(
                                    run.submission().id(), frozen));
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 3, archive.instanceNodes());
            assertEquals(3, archive.attempts());
            var source =
                    run.index().snapshots().get("planner").latestAttempt().orElseThrow().identity();
            operations = new EvolutionOperations();
            var entry = operations.reserve(source, proposal, policy.contractHash(), 4);
            if (mode == GraphEvolutionMode.PATCH_SCOPE) {
                var compiled = policy.compilePatch(proposal.patch(), job.graph(), true);
                operations.admit(
                        entry,
                        operations.prepareAdmission(
                                entry, "/", 0, 1, compiled.manifest(), compiled.cost(), 1));
                assertEquals(1, archive.scopes().get("/").topology().retired().size());
            } else {
                var compiled = policy.compile(document, mode, true);
                operations.admit(
                        entry,
                        operations.prepareAdmission(
                                entry,
                                "/e." + source.id() + "/",
                                0,
                                0,
                                compiled.manifest(),
                                compiled.cost(),
                                compiled.graph().nodes().size()));
                var child = archive.scopes().get("/e." + source.id() + "/");
                assertEquals(mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH, child.closed());
                assertEquals(
                        mode == GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 0 : 1,
                        child.origin().depth());
            }
            var checkpoint = runtime.checkpoint(run);
            assertEquals(5, CheckpointValues.number(checkpoint, "formatVersion"));
            stored = persisted(run, checkpoint);
            resourceData = run.submission().resources().checkpoint();
            indexHistory =
                    IndexCheckpoint.decode(
                            run.submission().id(),
                            run.submission()
                                    .identities()
                                    .get()
                                    .lastAttempt()
                                    .orElseThrow()
                                    .ownerEpoch(),
                            run.submission().identities().get().revision(),
                            2,
                            IndexCheckpoint.capture(run.index()),
                            CONFIG.maxNodesPerRun(),
                            CONFIG.maxAttemptsPerRun(),
                            archive.retiredNodes());
            runtime.cancel(run);
            runtime.released();
            assertEquals(frozen, captured.get());
        }
        var restored = ScopeDefinitions.restore(job.graph(), archive, operations);
        OwnerCheckpoint.validateResources(archive, restored, indexHistory, resourceData);
        assertEquals(archive.scopes().keySet(), restored.current().keySet());
        for (var entry : archive.scopes().entrySet()) {
            assertEquals(
                    entry.getValue().initialHash(),
                    restored.initial()
                            .get(entry.getKey())
                            .plan()
                            .definitionHash(entry.getValue().origin().handlerVersion()));
            assertEquals(
                    entry.getValue().effectiveHash(),
                    restored.current()
                            .get(entry.getKey())
                            .plan()
                            .definitionHash(entry.getValue().origin().handlerVersion()));
        }
        assertEquals(1, sourceCalls.get());
        assertEquals(1, generatedCalls.get());
        assertEquals(0, oldCalls.get());
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var definitions = RunRecovery.class.getDeclaredField("definitions");
            definitions.setAccessible(true);
            assertNull(
                    definitions.get(run.submission().recovery()),
                    "Completed preflight must release temporary definition history");
            var again = runtime.checkpoint(run);
            assertEquals(5, CheckpointValues.number(again, "formatVersion"));
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, sourceCalls.get());
        assertEquals(1, generatedCalls.get());
        assertEquals(0, oldCalls.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop"})
    void currentStaticOwnerPreservesClosedScopesAndRejectsOldCoordinatorFormat(String mode)
            throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob(mode, sources, children);
        StoredRun stored;
        Values legacyCheckpoint;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var modern = runtime.checkpoint(run);
            var legacy = new LinkedHashMap<>(modern.asMap());
            legacy.remove("scopeHistory");
            legacy.remove("effectHistory");
            legacy.put("formatVersion", 1);
            var scopes = new ArrayList<Object>();
            for (var raw : CheckpointValues.list(modern, "scopes")) {
                var row = CheckpointValues.object(raw);
                var coordinator =
                        new LinkedHashMap<>(
                                CheckpointValues.object(CheckpointValues.get(row, "coordinator"))
                                        .asMap());
                coordinator.remove("topology");
                coordinator.remove("branchSelections");
                coordinator.remove("held");
                coordinator.remove("claimedHolds");
                coordinator.remove("stopping");
                coordinator.put("formatVersion", 1);
                scopes.add(with(row, "coordinator", coordinator).asMap());
            }
            legacy.put("scopes", scopes);
            legacyCheckpoint = Values.copyOf(legacy);
            stored = persisted(run, modern);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            runtime.restore(
                                    job, stored.runId(), legacyCheckpoint, stored.ownerEpoch()));
            assertEquals(1, sources.get());
            assertEquals(2, children.get());
        }
        Values upgraded;
        ScopeHistoryCheckpoint.Image archive;
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            upgraded = runtime.checkpoint(run);
            archive = scopeHistory(stored.runId(), upgraded, 3);
            assertEquals(5, CheckpointValues.number(upgraded, "formatVersion"));
            assertEquals(3, archive.scopes().size());
            assertEquals(5, archive.instanceNodes());
            assertEquals(5, archive.attempts());
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run = runtime.restore(job, stored.runId(), upgraded, 3);
            waiting(run, 1);
            var again = scopeHistory(stored.runId(), runtime.checkpoint(run), 4);
            for (var entry : archive.scopes().entrySet())
                if (!entry.getKey().equals("/"))
                    assertEquals(entry.getValue(), again.scopes().get(entry.getKey()));
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
            assertEquals(1, sources.get());
            assertEquals(2, children.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"origin", "node"})
    void skippedJdbcClaimsCannotAuthorizeEpochsNewerThanTheSavedScopeProtocol(String corruption)
            throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob("fanout", sources, children);
        StoredRun stored;
        long savedEpoch;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            var root = CheckpointValues.object(CheckpointValues.list(checkpoint, "scopes").get(0));
            savedEpoch =
                    CoordinatorCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(root, "coordinator")))
                            .protocol()
                            .ownerEpoch();
            stored = persisted(run, checkpoint, 2);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            runtime.cancel(run);
            runtime.released();
        }
        assertTrue(stored.ownerEpoch() > savedEpoch + 1);
        var checkpoint = stored.checkpoint();
        var archive = CheckpointValues.object(CheckpointValues.get(checkpoint, "scopeHistory"));
        var rows = new ArrayList<Object>(CheckpointValues.list(archive, "scopes"));
        var child = CheckpointValues.object(rows.get(1));
        if (corruption.equals("origin")) {
            var origin = CheckpointValues.object(CheckpointValues.get(child, "origin"));
            var parent = CheckpointValues.object(CheckpointValues.list(origin, "parent").get(0));
            child =
                    with(
                            child,
                            "origin",
                            with(
                                            origin,
                                            "parent",
                                            List.of(
                                                    with(parent, "ownerEpoch", savedEpoch + 1)
                                                            .asMap()))
                                    .asMap());
        } else {
            var nodes = new ArrayList<Object>(CheckpointValues.list(child, "nodes"));
            var node = CheckpointValues.object(nodes.get(0));
            var identity = CheckpointValues.node(CheckpointValues.get(node, "identity"));
            nodes.set(0, nodeEpoch(node, savedEpoch + 1).asMap());
            child = with(child, "nodes", nodes);
            var history = CheckpointValues.object(CheckpointValues.get(checkpoint, "history"));
            var all = new ArrayList<Object>(CheckpointValues.list(history, "nodes"));
            for (int i = 0; i < all.size(); i++) {
                var row = CheckpointValues.object(all.get(i));
                if (CheckpointValues.node(CheckpointValues.get(row, "identity")).equals(identity))
                    all.set(i, nodeEpoch(row, savedEpoch + 1).asMap());
            }
            checkpoint = with(checkpoint, "history", with(history, "nodes", all).asMap());
        }
        rows.set(1, child.asMap());
        var invalid = with(checkpoint, "scopeHistory", with(archive, "scopes", rows).asMap());
        try (var runtime = new Runtime()) {
            var fresh = runtime.fresh(stored.runId(), job);
            try {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        fresh,
                                        invalid,
                                        stored.ownerEpoch(),
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
            } finally {
                fresh.resources().close();
                runtime.released();
            }
        }
        assertEquals(1, sources.get());
        assertEquals(2, children.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanout", "loop", "empty"})
    void controlDeclarationsSurviveJdbcAndRejectOldArchivesBeforeMaterializingNewChildren(
            String mode) throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob(mode, sources, children);
        StoredRun modern, legacy;
        ScopeHistoryCheckpoint.ControlOrigin origin;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            var archive = scopeHistory(run.submission().id(), checkpoint, 2);
            assertEquals(1, archive.controls().size());
            origin = archive.controls().values().iterator().next();
            assertEquals(
                    mode.equals("loop")
                            ? ScopeHistoryCheckpoint.Kind.LOOP
                            : ScopeHistoryCheckpoint.Kind.FAN_OUT,
                    origin.kind());
            assertEquals(0, origin.parentRevision());
            assertEquals(0, origin.depth());
            assertEquals(Integer.MAX_VALUE, origin.depthLimit());
            assertEquals(mode.equals("empty") ? 1 : 3, archive.scopes().size());
            modern = persisted(run, checkpoint);
            var old =
                    new LinkedHashMap<>(
                            CheckpointValues.object(
                                            CheckpointValues.get(checkpoint, "scopeHistory"))
                                    .asMap());
            old.remove("controls");
            old.put("formatVersion", 1);
            legacy = persisted(run, with(checkpoint, "scopeHistory", old));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, modern.runId(), modern.checkpoint(), modern.ownerEpoch());
            waiting(run, 1);
            var restored = scopeHistory(modern.runId(), runtime.checkpoint(run), 3);
            assertEquals(Map.of(origin.source().id(), origin), restored.controls());
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var fresh = runtime.fresh(legacy.runId(), job);
            try {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        fresh,
                                        legacy.checkpoint(),
                                        legacy.ownerEpoch(),
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
            } finally {
                fresh.resources().close();
                runtime.released();
            }
        }
        assertEquals(1, sources.get());
        assertEquals(mode.equals("empty") ? 0 : 2, children.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "hash",
                "revision",
                "epoch",
                "depth",
                "limit",
                "kind",
                "definition",
                "duplicate",
                "missing",
                "unknown"
            })
    void fixedControlDeclarationCorruptionFailsBeforeFactoriesEvenWithNoMaterializedChildren(
            String corruption) throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var job = archivedFixedJob("empty", sources, children);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        var checkpoint = stored.checkpoint();
        var archive = CheckpointValues.object(CheckpointValues.get(checkpoint, "scopeHistory"));
        var rows = new ArrayList<Object>(CheckpointValues.list(archive, "controls"));
        var row = CheckpointValues.object(rows.get(0));
        row =
                switch (corruption) {
                    case "hash" -> with(row, "templateHash", "b".repeat(64));
                    case "revision" -> with(row, "parentRevision", 1);
                    case "epoch" ->
                            with(
                                    row,
                                    "source",
                                    with(
                                                    CheckpointValues.object(
                                                            CheckpointValues.get(row, "source")),
                                                    "ownerEpoch",
                                                    stored.ownerEpoch())
                                            .asMap());
                    case "depth" -> with(row, "depth", 1);
                    case "limit" -> with(row, "depthLimit", 2);
                    case "kind" -> with(row, "kind", "LOOP");
                    case "definition" -> with(row, "definition", "absent");
                    case "unknown" -> with(row, "private", "private-marker");
                    case "duplicate", "missing" -> row;
                    default -> throw new AssertionError(corruption);
                };
        rows.set(0, row.asMap());
        if (corruption.equals("duplicate")) rows.add(row.asMap());
        if (corruption.equals("missing")) rows.clear();
        var invalid = with(checkpoint, "scopeHistory", with(archive, "controls", rows).asMap());
        try (var runtime = new Runtime()) {
            var fresh = runtime.fresh(stored.runId(), job);
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () ->
                                    RunController.restoreSubmission(
                                            fresh,
                                            invalid,
                                            stored.ownerEpoch(),
                                            CONFIG,
                                            (restoredState, ignored) -> {}));
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private-marker"));
            runtime.released();
        }
        assertEquals(1, sources.get());
        assertEquals(0, children.get());
    }

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            effectiveContractStages() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                java.util.stream.Stream.of(false, true)
                                        .map(
                                                candidate ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(mode, candidate)));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("effectiveContractStages")
    void generatedEffectiveContractsAreCheckedBeforeResourceAdmissionAndPublicClaim(
            GraphEvolutionMode mode, boolean candidate) throws Exception {
        var reference = new TaskReference("checkpoint.generated", "1");
        var validations = new AtomicInteger();
        var factories = new AtomicInteger();
        var planners = new AtomicInteger();
        var obsolete = new AtomicInteger();
        var authorizations = new AtomicInteger();
        var reject = new AtomicBoolean(true);
        var observed = new AtomicReference<TaskCheckpointView>();
        var beforeAdmission = new AtomicReference<Runnable>();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new CheckpointTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        factories.incrementAndGet();
                                        return (AsyncTask)
                                                context ->
                                                        context.state()
                                                                .compareAndSet(
                                                                        "generated.business",
                                                                        0,
                                                                        Values.of("answer", 42))
                                                                .thenApply(
                                                                        saved ->
                                                                                TaskOutcome.waiting(
                                                                                        Values
                                                                                                .empty(),
                                                                                        Values
                                                                                                .empty(),
                                                                                        request(
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                20))));
                                    }

                                    @Override
                                    public void validateCheckpoint(
                                            Values configuration, TaskCheckpointView view) {
                                        if (!view.restoring()) return;
                                        validations.incrementAndGet();
                                        observed.set(view);
                                        beforeAdmission.get().run();
                                        if (candidate)
                                            assertFalse(
                                                    view.taskStates()
                                                            .containsKey("generated.business"));
                                        else
                                            assertEquals(
                                                    42,
                                                    view.taskStates()
                                                            .get("generated.business")
                                                            .data()
                                                            .require("answer", Integer.class));
                                        assertEquals(
                                                "root",
                                                view.parameters().require("source", String.class));
                                        assertTrue(
                                                view.nodes().values().stream()
                                                        .flatMap(
                                                                node ->
                                                                        node
                                                                                .latestAttempt()
                                                                                .stream())
                                                        .allMatch(
                                                                attempt ->
                                                                        attempt.identity()
                                                                                        .ownerEpoch()
                                                                                <= view
                                                                                        .ownerEpoch()));
                                        if (!candidate && mode != GraphEvolutionMode.PATCH_SCOPE)
                                            assertTrue(
                                                    view.scopeParameters()
                                                            .values()
                                                            .contains(
                                                                    Values.of(
                                                                            "source",
                                                                            "generated")));
                                        if (reject.get())
                                            throw new IllegalArgumentException(
                                                    "private_generated_contract");
                                    }
                                });
        var policies =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(EnumSet.allOf(GraphEvolutionMode.class));
        if (candidate)
            policies.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("checkpoint.authorization", "1"),
                            Duration.ofSeconds(15),
                            Optional.empty(),
                            request -> {
                                if (request.stage()
                                        == GraphEvolutionAuthorization.Stage.BEFORE_APPLY) {
                                    authorizations.incrementAndGet();
                                    new CompletableFuture<Void>().get();
                                }
                                return true;
                            }));
        var policy = policies.build();
        var raw =
                Values.copyOf(
                        Map.of(
                                "id",
                                mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "fresh",
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "checked",
                                0,
                                GraphPatch.builder()
                                        .replaceNode(with(raw, "dependsOn", List.of("planner")))
                                        .build())
                        : new GraphEvolutionRequest(
                                "checked",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(raw.asMap())))),
                                Values.of("source", "generated"),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                task(
                                        "checkpoint.planner",
                                        () ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    context.requestGraphEvolution(proposal);
                                                }));
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var old = new TaskReference("checkpoint.obsolete", "1");
            var registry =
                    new TaskRegistry()
                            .registerVersion(
                                    new TaskDescriptor(
                                            old,
                                            ConfigurationSchema.anyObject(),
                                            TaskDescriptor.Effect.PURE,
                                            TaskDescriptor.Recovery.REPLAY_SAFE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    new CheckpointTaskFactory() {
                                        @Override
                                        public Task apply(Values configuration) {
                                            throw new AssertionError("Replaced factory executed");
                                        }

                                        @Override
                                        public void validateCheckpoint(
                                                Values configuration, TaskCheckpointView view) {
                                            if (!view.restoring())
                                                throw new IllegalArgumentException(
                                                        "Resume must not validate a new submission");
                                            obsolete.incrementAndGet();
                                            if (!candidate)
                                                throw new IllegalArgumentException(
                                                        "Obsolete contract");
                                        }
                                    });
            builder.node("future", List.of("planner"), registry.bind(old, Values.empty()));
        }
        var graphs = new GraphRegistry();
        var graph = graphs.publish("owner", "1", "handlers.1", builder.build(), null).graph();
        var job =
                new MerakJob("checked", graph, Values.of("source", "root"), Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            if (candidate) eventually(() -> authorizations.get() == 1);
            else waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var unrelated =
                    runtime.submit(
                            MerakJob.of(
                                    "unrelated",
                                    published(
                                            ActorAgentGraph.builder()
                                                    .node(
                                                            "wait",
                                                            List.of(),
                                                            task(
                                                                    "checkpoint.unrelated",
                                                                    () ->
                                                                            context ->
                                                                                    context
                                                                                            .requestEventWait(
                                                                                                    request(
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            20)))))
                                                    .build())));
            waiting(unrelated, 1);
            eventually(() -> runtime.resources.snapshot(0).reservedNodeCells() == 0);
            var before = runtime.resources.snapshot(0);
            beforeAdmission.set(() -> assertEquals(before, runtime.resources.snapshot(0)));
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () ->
                                    RunController.restoreSubmission(
                                            runtime.fresh(stored.runId(), job),
                                            stored.checkpoint(),
                                            stored.ownerEpoch(),
                                            CONFIG,
                                            (restoredState, ignored) -> {}));
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private_generated_contract"));
            assertEquals(1, validations.get());
            assertEquals(
                    candidate && mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0, obsolete.get());
            assertEquals(before, runtime.resources.snapshot(0));
            var root =
                    CheckpointValues.object(
                            CheckpointValues.list(stored.checkpoint(), "scopes").get(0));
            assertEquals(
                    CoordinatorCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(root, "coordinator")))
                            .protocol()
                            .ownerEpoch(),
                    observed.get().ownerEpoch());
            assertEquals(candidate ? 0 : 1, factories.get());
            assertEquals(1, planners.get());
            reject.set(false);
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            if (candidate) eventually(() -> authorizations.get() == 2);
            else waiting(run, 1);
            assertEquals(2, validations.get());
            assertEquals(candidate ? 0 : 1, factories.get());
            runtime.cancel(run);
            assertEquals(
                    NodeState.WAITING_EVENT, unrelated.index().snapshots().get("wait").state());
            runtime.cancel(unrelated);
            runtime.released();
        }
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            var original =
                    new StoredRun(
                            stored.runId(),
                            0,
                            stored.ownerEpoch() - 1,
                            stored.graph(),
                            DurableRunSession.CODEC,
                            stored.createdAt(),
                            stored.deadline(),
                            stored.state(),
                            true,
                            Values.copyOf(
                                    Map.of(
                                            "formatVersion",
                                            2,
                                            "execution",
                                            merak.runtime.ExecutionDescriptor.selected(
                                                            merak.runtime.BackendId.AKKA,
                                                            "platform",
                                                            merak.MerakConfigurator.defaultConf()
                                                                    .executionProfileCatalog(),
                                                            merak.runtime.ExecutionDescriptor
                                                                    .SelectionReason.ENGINE_DEFAULT)
                                                    .toValues()
                                                    .asMap(),
                                            "owner",
                                            stored.checkpoint().asMap(),
                                            "terminal",
                                            List.of())));
            assertTrue(store.create(original));
            var claims = new AtomicInteger();
            RunStore tracked =
                    (RunStore)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("claim"))
                                            claims.incrementAndGet();
                                        try {
                                            return method.invoke(store, arguments);
                                        } catch (
                                                java.lang.reflect.InvocationTargetException
                                                        failure) {
                                            throw failure.getCause();
                                        }
                                    });
            reject.set(true);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(tracked, graphs))
                                    .build())) {
                var before = engine.resourceStatistics();
                beforeAdmission.set(
                        () ->
                                assertEquals(
                                        before.admittedNodes(),
                                        engine.resourceStatistics().admittedNodes()));
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(original.runId())
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.INVALID_CHECKPOINT,
                        ((DurabilityException) failure.getCause()).reason());
                assertEquals(3, validations.get());
                assertEquals(
                        candidate && mode == GraphEvolutionMode.PATCH_SCOPE ? 3 : 0,
                        obsolete.get());
                assertEquals(0, claims.get());
                assertEquals(original, store.load(original.runId()).orElseThrow());
                assertEquals(candidate ? 0 : 1, factories.get());
                assertEquals(1, planners.get());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fanOuts", "loops"})
    void unusedTemplatesInsideAGeneratedGraphValidateTheirExactRecoveryContracts(String kind)
            throws Exception {
        var checks = new AtomicInteger();
        var factories = new AtomicInteger();
        var reject = new AtomicBoolean(true);
        var leaf = new TaskReference("checkpoint.template", "1");
        var waiting = new TaskReference("checkpoint.container", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new CheckpointTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        factories.incrementAndGet();
                                        throw new AssertionError("Unused template executed");
                                    }

                                    @Override
                                    public void validateCheckpoint(
                                            Values configuration, TaskCheckpointView checkpoint) {
                                        if (!checkpoint.restoring()) return;
                                        checks.incrementAndGet();
                                        assertEquals(
                                                "codec.2",
                                                configuration.require("codec", String.class));
                                        if (reject.get())
                                            throw new IllegalArgumentException(
                                                    "Missing host codec");
                                    }
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        waiting,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context ->
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(20))));
        var graphs = new GraphRegistry();
        var template =
                graphs.publish(
                                "template",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "leaf",
                                                List.of(),
                                                tasks.bind(leaf, Values.of("codec", "codec.2")))
                                        .build(),
                                null)
                        .reference();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .graphs(graphs)
                        .allowGraph(template)
                        .allowTask(waiting)
                        .allowTask(leaf)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var node =
                Map.of(
                        "id",
                        "container",
                        "tasks",
                        List.of(Map.of("type", waiting.type(), "version", waiting.version())),
                        kind,
                        Map.of("unused", Map.of("graphRef", CheckpointValues.reference(template))));
        var document =
                GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node))));
        var job =
                MerakJob.of(
                                "nested.contract",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        task(
                                                                "checkpoint.nested.planner",
                                                                () ->
                                                                        context ->
                                                                                context
                                                                                        .requestGraphEvolution(
                                                                                                GraphEvolutionRequest
                                                                                                        .subgraph(
                                                                                                                "nested",
                                                                                                                document,
                                                                                                                Values
                                                                                                                        .empty()))))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var before = runtime.resources.snapshot(0);
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(stored.runId(), job),
                                    stored.checkpoint(),
                                    stored.ownerEpoch(),
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(1, checks.get());
            assertEquals(0, factories.get());
            assertEquals(before, runtime.resources.snapshot(0));
            reject.set(false);
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            assertEquals(2, checks.get());
            assertEquals(0, factories.get());
            runtime.cancel(run);
            runtime.released();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void actualAgentGeneratedPlanKeepsItsSessionAndSdkBudgetAcrossTwoOwnerRestores(
            GraphEvolutionMode mode) throws Exception {
        var modelCalls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var reconciliations = new AtomicInteger();
        var reference = new TaskReference("checkpoint.agent.child", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Map.of(
                        "id",
                        "child",
                        "dependsOn",
                        mode == GraphEvolutionMode.PATCH_SCOPE ? List.of("execute") : List.of(),
                        "tasks",
                        List.of(Map.of("type", reference.type(), "version", reference.version())));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "agent.plan",
                                0,
                                GraphPatch.builder().addNode(Values.copyOf(node)).build())
                        : new GraphEvolutionRequest(
                                "agent.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node)))),
                                Values.of("messages", "business-data"),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        merak.agent.ReconcilingModelClient client =
                new merak.agent.ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("checkpoint.agent.query", "1");
                    }

                    @Override
                    public CompletionStage<
                                    merak.agent.AgentOperationResolution<merak.agent.ModelResponse>>
                            reconcile(
                                    merak.agent.ModelRequest input,
                                    merak.agent.AgentCallContext context) {
                        reconciliations.incrementAndGet();
                        throw new AssertionError("Completed model must not be queried again");
                    }

                    @Override
                    public CompletionStage<merak.agent.ModelResponse> complete(
                            merak.agent.ModelRequest input, merak.agent.AgentCallContext context) {
                        merak.agent.AgentAction action =
                                modelCalls.incrementAndGet() == 1
                                        ? new merak.agent.AgentAction.EvolveGraph(proposal)
                                        : new merak.agent.AgentAction.Finish(
                                                Values.of("answer", 42));
                        return CompletableFuture.completedStage(
                                new merak.agent.ModelResponse(
                                        action, new merak.agent.ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var definition =
                new merak.agent.AgentDefinition(
                                new TaskReference("checkpoint.agent.model", "1"),
                                client,
                                Values.empty(),
                                "rules",
                                new merak.agent.ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                merak.agent.AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(merak.agent.AgentGraphPolicy.of(policy));
        var raw =
                merak.agent.AgentJobs.job(
                        "agent.restore", definition, merak.agent.AgentInput.goal("plan"));
        var job =
                new MerakJob(
                        raw.name(),
                        published(raw.graph()),
                        raw.parameters(),
                        Duration.ofSeconds(25));
        StoredRun stored;
        WaitSnapshot original;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            original = run.waits().get(0);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var source = stored;
            var before = runtime.resources.snapshot(0);
            var states =
                    CheckpointValues.object(
                            CheckpointValues.get(source.checkpoint(), "taskStates"));
            var row =
                    CheckpointValues.object(CheckpointValues.get(states, "merak.agent.session.v1"));
            var session = CheckpointValues.object(CheckpointValues.get(row, "data"));
            var budget = CheckpointValues.object(CheckpointValues.get(session, "budget"));
            var invalidBudget =
                    with(
                            budget,
                            "usage",
                            with(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(budget, "usage")),
                                            "modelCalls",
                                            999)
                                    .asMap());
            for (var broken :
                    List.of(
                            with(session, "contract", "changed"),
                            with(session, "budget", invalidBudget.asMap()))) {
                var image =
                        with(
                                source.checkpoint(),
                                "taskStates",
                                with(
                                                states,
                                                "merak.agent.session.v1",
                                                with(row, "data", broken.asMap()).asMap())
                                        .asMap());
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(source.runId(), job),
                                        image,
                                        source.ownerEpoch(),
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, runtime.resources.snapshot(0));
                assertEquals(1, modelCalls.get());
                assertEquals(1, taskCalls.get());
                assertEquals(0, reconciliations.get());
            }
        }
        for (int takeover = 0; takeover < 2; takeover++)
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                waiting(run, 1);
                assertEquals(original.waitId(), run.waits().get(0).waitId());
                assertEquals(1, modelCalls.get());
                assertEquals(1, taskCalls.get());
                assertEquals(0, reconciliations.get());
                if (takeover == 0) {
                    stored = persisted(run, runtime.checkpoint(run), 3);
                    runtime.cancel(run);
                } else {
                    runtime.signal(
                            run, run.waits().get(0).event(UUID.randomUUID(), Values.empty()));
                    var result = run.result().get(8, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    var agent = merak.agent.AgentResult.from(result.result());
                    assertEquals(42, agent.output().require("answer", Integer.class));
                    assertEquals(2, agent.usage().modelCalls());
                    assertEquals(java.math.BigInteger.TEN, agent.usage().spentTokens());
                    assertEquals(2, modelCalls.get());
                    assertEquals(1, taskCalls.get());
                    assertEquals(0, reconciliations.get());
                }
                runtime.released();
            }
    }

    private static MerakJob activeEvolutionJob(
            GraphEvolutionMode mode,
            GraphEvolutionAuthorization authorization,
            AtomicInteger planners,
            AtomicInteger generated,
            boolean shared) {
        var reference = new TaskReference("active.generated", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            generated.incrementAndGet();
                                            context.setResult("answer", 42);
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                        });
        var policies =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(EnumSet.allOf(GraphEvolutionMode.class));
        if (authorization != null) policies.authorization(authorization);
        var policy = policies.build();
        var raw =
                Values.copyOf(
                        Map.of(
                                "id",
                                mode == GraphEvolutionMode.PATCH_SCOPE ? "future" : "fresh",
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "shared",
                                0,
                                GraphPatch.builder()
                                        .replaceNode(with(raw, "dependsOn", List.of("planner")))
                                        .build())
                        : new GraphEvolutionRequest(
                                "shared",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(raw.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                task(
                                        "active.planner",
                                        () ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    context.requestGraphEvolution(proposal);
                                                }));
        if (shared)
            builder.evolvingNode(
                    "follower",
                    List.of(),
                    policy,
                    task(
                            "active.follower",
                            () ->
                                    context -> {
                                        planners.incrementAndGet();
                                        context.requestGraphEvolution(proposal);
                                    }));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node(
                    "future",
                    List.of("planner"),
                    task(
                            "active.old",
                            () ->
                                    context -> {
                                        throw new AssertionError("Replaced factory executed");
                                    }));
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "after",
                    mode == GraphEvolutionMode.PATCH_SCOPE
                            ? List.of("future")
                            : shared ? List.of("planner", "follower") : List.of("planner"),
                    task("active.after", () -> context -> context.setResult("complete", true)));
        return MerakJob.of("active.evolution", published(builder.build()))
                .withTimeout(Duration.ofSeconds(25));
    }

    private static Values evolutionControl(Values checkpoint) {
        return CheckpointValues.list(checkpoint, "controls").stream()
                .map(CheckpointValues::object)
                .filter(row -> CheckpointValues.text(row, "kind").equals("EVOLUTION"))
                .findFirst()
                .orElseThrow();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void activeGeneratedScopeAndPatchedFutureKeepOneAttemptAcrossTwoJdbcResumes(
            GraphEvolutionMode mode) throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var job = activeEvolutionJob(mode, null, planners, generated, false);
        StoredRun stored;
        WaitSnapshot original;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            original = run.waits().get(0);
            var checkpoint = runtime.checkpoint(run);
            if (mode != GraphEvolutionMode.PATCH_SCOPE)
                assertEquals(
                        "EXECUTING",
                        CheckpointValues.text(
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                evolutionControl(checkpoint), "state")),
                                "phase"));
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            assertEquals(original.waitId(), run.waits().get(0).waitId());
            assertEquals(1, planners.get());
            assertEquals(1, generated.get());
            stored = persisted(run, runtime.checkpoint(run), 3);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            assertEquals(original.waitId(), wait.waitId());
            assertEquals(original.attempt().id(), wait.attempt().id());
            assertEquals(1, wait.attempt().number());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty())).status());
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(1, generated.get());
    }

    @Test
    void leaderAndFollowerShareTheOriginalAdmittedScopeAndReceiptAfterJdbcResume()
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var job =
                activeEvolutionJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH, null, planners, generated, true);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            eventually(
                    () ->
                            run.index().snapshots().get("follower").state() == NodeState.CHILD_WAIT
                                    && run.index().snapshots().get("planner").state()
                                            == NodeState.CHILD_WAIT);
            var checkpoint = runtime.checkpoint(run);
            assertEquals(2, CheckpointValues.list(checkpoint, "controls").size());
            assertEquals(
                    1,
                    CheckpointValues.list(checkpoint, "controls").stream()
                            .map(CheckpointValues::object)
                            .map(row -> CheckpointValues.object(CheckpointValues.get(row, "state")))
                            .filter(row -> CheckpointValues.flag(row, "leader"))
                            .count());
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var page =
                    run.index()
                            .graphEvolutions(
                                    new GraphEvolutionQuery(
                                            GraphEvolutionCursor.beginning(stored.runId()),
                                            8,
                                            65536));
            assertEquals(1, page.operations().size());
            assertEquals(GraphEvolutionSnapshot.Phase.APPLIED, page.operations().get(0).phase());
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed());
            assertEquals(
                    GraphEvolutionResult.from(result.outputs().get("planner")),
                    GraphEvolutionResult.from(result.outputs().get("follower")));
            runtime.released();
        }
        assertEquals(2, planners.get());
        assertEquals(1, generated.get());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void pendingApprovalKeepsOriginalBindingAndConsumedApprovalSurvivesAnotherResume(
            GraphEvolutionMode mode) throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var calls = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("active.authorization", "1"),
                        Duration.ofSeconds(10),
                        Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        Duration.ofSeconds(15), 65536)),
                        request -> {
                            calls.incrementAndGet();
                            return true;
                        });
        var job = activeEvolutionJob(mode, authorization, planners, generated, false);
        StoredRun stored;
        WaitSnapshot approval;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            approval = run.waits().get(0);
            assertEquals(
                    "graphEvolutionApproval",
                    approval.request().metadata().require("kind", String.class));
            assertEquals(0, generated.get());
            var checkpoint = runtime.checkpoint(run);
            assertEquals(
                    "AWAITING_APPROVAL",
                    CheckpointValues.text(
                            CheckpointValues.object(
                                    CheckpointValues.get(evolutionControl(checkpoint), "state")),
                            "phase"));
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var restored = run.waits().get(0);
            assertEquals(approval.waitId(), restored.waitId());
            assertEquals(approval.expiresAt(), restored.expiresAt());
            assertEquals(approval.request().metadata(), restored.request().metadata());
            assertEquals(1, calls.get());
            assertEquals(0, generated.get());
            runtime.signal(
                    run,
                    restored.event(
                            UUID.randomUUID(),
                            Values.copyOf(
                                    Map.of(
                                            "approved",
                                            true,
                                            "contentHash",
                                            approval.request()
                                                    .metadata()
                                                    .require("contentHash", String.class)))));
            eventually(
                    () ->
                            run.waits().size() == 1
                                    && !run.waits().get(0).waitId().equals(approval.waitId()));
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run), 3);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            assertNotEquals(approval.waitId(), wait.waitId());
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(1, generated.get());
        assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 3 : 4, calls.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"BEFORE_COMPILE", "BEFORE_APPLY", "expired"})
    void interruptedAuthorizationResumesItsSavedStageAndCannotRenewAnExpiredTimeout(String phase)
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var calls = new AtomicInteger();
        var block = new AtomicBoolean(true);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stage =
                phase.equals("BEFORE_APPLY")
                        ? GraphEvolutionAuthorization.Stage.BEFORE_APPLY
                        : GraphEvolutionAuthorization.Stage.BEFORE_COMPILE;
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("active.authorization", "1"),
                        phase.equals("expired") ? Duration.ofSeconds(1) : Duration.ofSeconds(15),
                        Optional.empty(),
                        request -> {
                            calls.incrementAndGet();
                            if (request.stage() == stage && block.compareAndSet(true, false)) {
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        var job =
                activeEvolutionJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization,
                        planners,
                        generated,
                        false);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var checkpoint = runtime.checkpoint(run);
                var state =
                        CheckpointValues.object(
                                CheckpointValues.get(evolutionControl(checkpoint), "state"));
                assertEquals("AUTHORIZING", CheckpointValues.text(state, "phase"));
                assertEquals(List.of(stage.name()), CheckpointValues.list(state, "authorization"));
                stored = persisted(run, checkpoint);
                runtime.cancel(run);
                runtime.released();
            } finally {
                release.countDown();
            }
        }
        int before = calls.get();
        if (phase.equals("expired")) Thread.sleep(1100);
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            if (phase.equals("expired")) {
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isFailed());
                assertEquals(before, calls.get());
                assertEquals(0, generated.get());
            } else {
                waiting(run, 1);
                var wait = run.waits().get(0);
                runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                assertEquals(1, generated.get());
            }
            runtime.released();
        }
        assertEquals(1, planners.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "missing_operation",
                "missing_control",
                "phase",
                "source_revision",
                "manifest",
                "budget",
                "extra_validation",
                "applied_cost",
                "generation",
                "operation_epoch",
                "journal",
                "downgrade"
            })
    void corruptActiveEvolutionCannotAdmitResourcesOrInvokeFactories(String corruption)
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var job =
                activeEvolutionJob(
                        GraphEvolutionMode.REWRITE_SELF, null, planners, generated, false);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        var checkpoint = stored.checkpoint();
        var evolution = CheckpointValues.object(CheckpointValues.get(checkpoint, "evolution"));
        var control = evolutionControl(checkpoint);
        var state = CheckpointValues.object(CheckpointValues.get(control, "state"));
        Values invalid =
                switch (corruption) {
                    case "missing_operation" ->
                            with(
                                    checkpoint,
                                    "evolution",
                                    withNested(evolution, "operations", "operations", List.of())
                                            .asMap());
                    case "missing_control" -> with(checkpoint, "controls", List.of());
                    case "phase" ->
                            with(
                                    checkpoint,
                                    "controls",
                                    List.of(
                                            with(
                                                            control,
                                                            "state",
                                                            with(state, "phase", "FOLLOWING")
                                                                    .asMap())
                                                    .asMap()));
                    case "source_revision" ->
                            with(
                                    checkpoint,
                                    "controls",
                                    List.of(
                                            with(
                                                            control,
                                                            "state",
                                                            with(state, "sourceRevision", 1)
                                                                    .asMap())
                                                    .asMap()));
                    case "manifest" -> {
                        var candidate =
                                CheckpointValues.object(
                                        CheckpointValues.list(state, "candidate").get(0));
                        yield with(
                                checkpoint,
                                "controls",
                                List.of(
                                        with(
                                                        control,
                                                        "state",
                                                        with(
                                                                        state,
                                                                        "candidate",
                                                                        List.of(
                                                                                with(
                                                                                                candidate,
                                                                                                "nodes",
                                                                                                2)
                                                                                        .asMap()))
                                                                .asMap())
                                                .asMap()));
                    }
                    case "budget" -> {
                        var resources =
                                CheckpointValues.object(
                                        CheckpointValues.get(checkpoint, "resources"));
                        yield with(
                                checkpoint,
                                "resources",
                                withNested(resources, "evolution", "bytes", 1).asMap());
                    }
                    case "extra_validation", "applied_cost", "generation" -> {
                        var resources =
                                CheckpointValues.object(
                                        CheckpointValues.get(checkpoint, "resources"));
                        String key =
                                corruption.equals("extra_validation")
                                        ? "validations"
                                        : corruption.equals("applied_cost")
                                                ? "nodes"
                                                : "generation";
                        yield with(
                                checkpoint,
                                "resources",
                                withNested(
                                                resources,
                                                "evolution",
                                                key,
                                                corruption.equals("generation") ? 1 : 2)
                                        .asMap());
                    }
                    case "operation_epoch" -> {
                        var operations =
                                CheckpointValues.object(
                                        CheckpointValues.get(evolution, "operations"));
                        var entries =
                                new ArrayList<Object>(
                                        CheckpointValues.list(operations, "operations"));
                        entries.set(
                                0,
                                withNested(
                                                CheckpointValues.object(entries.get(0)),
                                                "source",
                                                "ownerEpoch",
                                                1)
                                        .asMap());
                        yield with(
                                checkpoint,
                                "evolution",
                                with(
                                                evolution,
                                                "operations",
                                                with(operations, "operations", entries).asMap())
                                        .asMap());
                    }
                    case "journal" ->
                            with(
                                    checkpoint,
                                    "evolution",
                                    withNested(evolution, "journal", "operations", List.of())
                                            .asMap());
                    case "downgrade" -> {
                        var data = new LinkedHashMap<>(checkpoint.asMap());
                        data.remove("evolution");
                        data.put("formatVersion", 2);
                        yield Values.copyOf(data);
                    }
                    default -> throw new AssertionError(corruption);
                };
        try (var runtime = new Runtime()) {
            var fresh = runtime.fresh(stored.runId(), job);
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () ->
                                    RunController.restoreSubmission(
                                            fresh,
                                            invalid,
                                            stored.ownerEpoch(),
                                            CONFIG,
                                            (restoredState, ignored) -> {}));
            assertNull(failure.getCause());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(1, generated.get());
    }

    @Test
    void queuedCompilationSnapshotRecompilesTheSavedRequestWithoutReexecutingItsPlanner()
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var job =
                activeEvolutionJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH, null, planners, generated, false);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var firstRelease = new CountDownLatch(1);
            var plannerEntered = new CountDownLatch(1);
            var graph = job.graph();
            var planner = graph.nodes().get("planner");
            var blocking =
                    task(
                            "active.blocking.planner",
                            () ->
                                    context -> {
                                        plannerEntered.countDown();
                                        firstRelease.await();
                                        planners.incrementAndGet();
                                        context.requestGraphEvolution(
                                                new GraphEvolutionRequest(
                                                        "shared",
                                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                        0,
                                                        GraphDocument.of(
                                                                Values.copyOf(
                                                                        Map.of(
                                                                                "schemaVersion",
                                                                                1,
                                                                                "nodes",
                                                                                List.of(
                                                                                        Map.of(
                                                                                                "id",
                                                                                                "fresh",
                                                                                                "tasks",
                                                                                                List
                                                                                                        .of(
                                                                                                                Map
                                                                                                                        .of(
                                                                                                                                "type",
                                                                                                                                "active.generated",
                                                                                                                                "version",
                                                                                                                                "1"))))))),
                                                        Values.empty(),
                                                        null,
                                                        null,
                                                        merak.api.GraphEvolutionRequest
                                                                .FailurePolicy.FAIL_NODE,
                                                        null));
                                    });
            var replacement =
                    new ActorAgentGraph.Node(
                            planner.id(),
                            planner.dependencies(),
                            List.of(blocking),
                            planner.bindings(),
                            planner.executionPolicy(),
                            planner.controls(),
                            planner.fanOuts(),
                            planner.loops(),
                            planner.evolutionPolicy());
            job =
                    MerakJob.of(
                                    job.name(),
                                    published(
                                            graph.withNodes(
                                                    List.of(
                                                            replacement,
                                                            graph.nodes().get("after")))))
                            .withTimeout(job.timeout());
            var run = runtime.submit(job);
            assertTrue(plannerEntered.await(5, TimeUnit.SECONDS));
            var blocked = new CountDownLatch(1);
            var unlock = new CountDownLatch(1);
            try {
                runtime.compilers.execute(
                        () -> {
                            blocked.countDown();
                            try {
                                unlock.await();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        });
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                firstRelease.countDown();
                eventually(() -> runtime.compilers.getQueue().size() == 1);
                var reply = new CompletableFuture<Values>();
                runtime.capture(run, reply);
                eventually(() -> runtime.compilers.getQueue().size() == 2);
                unlock.countDown();
                var checkpoint = reply.get(8, TimeUnit.SECONDS);
                assertEquals(
                        "COMPILING",
                        CheckpointValues.text(
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                evolutionControl(checkpoint), "state")),
                                "phase"));
                stored = persisted(run, checkpoint);
                runtime.cancel(run);
                runtime.released();
            } finally {
                firstRelease.countDown();
                unlock.countDown();
            }
        }
        int previous = generated.get();
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(previous + 1, generated.get());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void nestedRuntimeGeneratedScopesRestoreThroughTheSameOwnerAndBudget(GraphEvolutionMode mode)
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var reference = new TaskReference("nested.generated", "1");
        var leaf =
                Values.copyOf(
                        Map.of(
                                "id",
                                "fresh",
                                "inheritEvolution",
                                true,
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version(),
                                                "config",
                                                Map.of("leaf", true)))));
        var leafDocument =
                GraphDocument.of(
                        Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(leaf.asMap()))));
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            generated.incrementAndGet();
                                            if (config.require("leaf", Boolean.class)) {
                                                context.setResult("answer", 42);
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(20)));
                                            } else
                                                context.requestGraphEvolution(
                                                        new GraphEvolutionRequest(
                                                                "nested",
                                                                mode,
                                                                0,
                                                                leafDocument,
                                                                Values.empty(),
                                                                null,
                                                                null,
                                                                merak.api.GraphEvolutionRequest
                                                                        .FailurePolicy.FAIL_NODE,
                                                                null));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .allowNestedEvolution(true)
                        .build();
        var middle =
                with(
                        leaf,
                        "tasks",
                        List.of(
                                Map.of(
                                        "type",
                                        reference.type(),
                                        "version",
                                        reference.version(),
                                        "config",
                                        Map.of("leaf", false))));
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of("schemaVersion", 1, "nodes", List.of(middle.asMap()))));
        var job =
                MerakJob.of(
                                "nested.restore",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        task(
                                                                "nested.planner",
                                                                () ->
                                                                        context -> {
                                                                            planners
                                                                                    .incrementAndGet();
                                                                            context
                                                                                    .requestGraphEvolution(
                                                                                            new GraphEvolutionRequest(
                                                                                                    "root",
                                                                                                    mode,
                                                                                                    0,
                                                                                                    document,
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    null,
                                                                                                    null,
                                                                                                    merak
                                                                                                            .api
                                                                                                            .GraphEvolutionRequest
                                                                                                            .FailurePolicy
                                                                                                            .FAIL_NODE,
                                                                                                    null));
                                                                        }))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            assertEquals(2, CheckpointValues.list(checkpoint, "controls").size());
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            assertEquals(3, run.index().topologySnapshots().size());
            var checkpoint = runtime.checkpoint(run);
            assertEquals(
                    2,
                    CheckpointValues.number(
                            CheckpointValues.object(
                                    CheckpointValues.get(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(checkpoint, "resources")),
                                            "evolution")),
                            "proposals"));
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(2, generated.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "denied",
                "expired",
                "schema",
                "binding_hash",
                "missing_binding",
                "grant_phase"
            })
    void approvalRejectionExpiryAndCorruptionCannotStartGeneratedTasks(String scenario)
            throws Exception {
        var planners = new AtomicInteger();
        var generated = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("approval", "1"),
                        Duration.ofSeconds(5),
                        Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        scenario.equals("expired")
                                                ? Duration.ofSeconds(1)
                                                : Duration.ofSeconds(15),
                                        65536)),
                        request -> true);
        var job =
                activeEvolutionJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization,
                        planners,
                        generated,
                        false);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        var checkpoint = stored.checkpoint();
        if (scenario.equals("expired")) Thread.sleep(1100);
        if (!scenario.equals("denied") && !scenario.equals("expired")) {
            var control = evolutionControl(checkpoint);
            var state = CheckpointValues.object(CheckpointValues.get(control, "state"));
            var binding = CheckpointValues.object(CheckpointValues.list(state, "approval").get(0));
            switch (scenario) {
                case "schema" ->
                        binding =
                                withNested(
                                        binding,
                                        "request",
                                        "schema",
                                        ConfigurationSchema.anyObject().json());
                case "binding_hash" -> {
                    var request = CheckpointValues.object(CheckpointValues.get(binding, "request"));
                    binding =
                            with(
                                    binding,
                                    "request",
                                    withNested(request, "metadata", "contentHash", "b".repeat(64))
                                            .asMap());
                }
                case "missing_binding" -> {}
                case "grant_phase" ->
                        binding =
                                with(
                                        with(binding, "phase", "RESUMED"),
                                        "acceptedEventId",
                                        List.of(UUID.randomUUID().toString()));
                default -> throw new AssertionError(scenario);
            }
            checkpoint =
                    with(
                            checkpoint,
                            "controls",
                            List.of(
                                    with(
                                                    control,
                                                    "state",
                                                    with(
                                                                    state,
                                                                    "approval",
                                                                    scenario.equals(
                                                                                    "missing_binding")
                                                                            ? List.of()
                                                                            : List.of(
                                                                                    binding
                                                                                            .asMap()))
                                                            .asMap())
                                            .asMap()));
        }
        try (var runtime = new Runtime()) {
            if (scenario.equals("denied") || scenario.equals("expired")) {
                var run = runtime.restore(job, stored.runId(), checkpoint, stored.ownerEpoch());
                if (scenario.equals("denied")) {
                    waiting(run, 1);
                    var wait = run.waits().get(0);
                    runtime.signal(
                            run,
                            wait.event(
                                    UUID.randomUUID(),
                                    Values.copyOf(
                                            Map.of(
                                                    "approved",
                                                    false,
                                                    "contentHash",
                                                    wait.request()
                                                            .metadata()
                                                            .require(
                                                                    "contentHash",
                                                                    String.class)))));
                }
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isFailed());
            } else {
                var fresh = runtime.fresh(stored.runId(), job);
                var invalid = checkpoint;
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        fresh,
                                        invalid,
                                        stored.ownerEpoch(),
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
            }
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(0, generated.get());
    }

    @Test
    void aConcurrentPatchDuringAuthorizationPreservesTheActualCompilationBaseAcrossJdbcRecovery()
            throws Exception {
        var planners = new AtomicInteger();
        var otherWork = new AtomicInteger();
        var rejectedWork = new AtomicInteger();
        var beforeCompile = new CountDownLatch(1);
        var allowCompile = new CountDownLatch(1);
        var beforeApply = new CountDownLatch(1);
        var allowApply = new CountDownLatch(1);
        var firstCompile = new AtomicBoolean(true);
        var firstApply = new AtomicBoolean(true);
        var reference = new TaskReference("baseline.unit", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            String kind = config.require("kind", String.class);
                                            if (kind.equals("other")) otherWork.incrementAndGet();
                                            if (kind.equals("rejected"))
                                                rejectedWork.incrementAndGet();
                                        });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("baseline.authorization", "1"),
                        Duration.ofSeconds(15),
                        Optional.empty(),
                        request -> {
                            if (request.proposal().operationId().equals("a")) {
                                if (request.stage()
                                                == GraphEvolutionAuthorization.Stage.BEFORE_COMPILE
                                        && firstCompile.compareAndSet(true, false)) {
                                    beforeCompile.countDown();
                                    allowCompile.await();
                                }
                                if (request.stage()
                                                == GraphEvolutionAuthorization.Stage.BEFORE_APPLY
                                        && firstApply.compareAndSet(true, false)) {
                                    beforeApply.countDown();
                                    allowApply.await();
                                }
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var replace =
                Values.copyOf(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                List.of("a", "b"),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version(),
                                                "config",
                                                Map.of("kind", "rejected")))));
        var add =
                Values.copyOf(
                        Map.of(
                                "id",
                                "other",
                                "dependsOn",
                                List.of("b"),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version(),
                                                "config",
                                                Map.of("kind", "other")))));
        var proposalA =
                GraphEvolutionRequest.patch(
                                "a", 0, GraphPatch.builder().replaceNode(replace).build())
                        .withFailurePolicy(GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME);
        var proposalB =
                GraphEvolutionRequest.patch("b", 0, GraphPatch.builder().addNode(add).build());
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "a",
                                        List.of(),
                                        policy,
                                        task(
                                                "baseline.a",
                                                () ->
                                                        context -> {
                                                            planners.incrementAndGet();
                                                            context.requestGraphEvolution(
                                                                    proposalA);
                                                        }))
                                .evolvingNode(
                                        "b",
                                        List.of(),
                                        policy,
                                        task(
                                                "baseline.b",
                                                () ->
                                                        context -> {
                                                            assertTrue(
                                                                    beforeCompile.await(
                                                                            5, TimeUnit.SECONDS));
                                                            planners.incrementAndGet();
                                                            context.requestGraphEvolution(
                                                                    proposalB);
                                                        }))
                                .node(
                                        "future",
                                        List.of("a", "b"),
                                        tasks.bind(reference, Values.of("kind", "old")))
                                .node(
                                        "park",
                                        List.of("future"),
                                        task(
                                                "baseline.park",
                                                () ->
                                                        context ->
                                                                context.requestEventWait(
                                                                        request(
                                                                                Duration.ofSeconds(
                                                                                        20)))))
                                .build());
        var job = MerakJob.of("concurrent.baseline", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            try {
                assertTrue(beforeCompile.await(5, TimeUnit.SECONDS));
                eventually(
                        () ->
                                run.index().topologySnapshots().get("/").revision() == 1
                                        && otherWork.get() == 1);
                allowCompile.countDown();
                assertTrue(beforeApply.await(5, TimeUnit.SECONDS));
                stored = persisted(run, runtime.checkpoint(run));
                runtime.cancel(run);
                runtime.released();
            } finally {
                allowCompile.countDown();
                allowApply.countDown();
            }
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed());
            var receipt = GraphEvolutionResult.from(result.outputs().get("a"));
            assertEquals(GraphEvolutionResult.Status.REJECTED, receipt.status());
            assertEquals(
                    Optional.of(GraphEvolutionException.Reason.REVISION_CONFLICT),
                    receipt.failureReason());
            runtime.released();
        }
        assertEquals(2, planners.get());
        assertEquals(1, otherWork.get());
        assertEquals(0, rejectedWork.get());
    }

    private static MerakJob reauthorizedJob(
            GraphEvolutionMode mode,
            GraphEvolutionAuthorization authorization,
            Instant admissionDeadline,
            AtomicInteger planners,
            AtomicInteger firstCalls,
            AtomicInteger factories,
            AtomicInteger sdkCalls) {
        var wait = new TaskReference("reauthorize.wait", "1");
        var sdk = new TaskReference("reauthorize.sdk", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        wait,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            firstCalls.incrementAndGet();
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        sdk,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return (AsyncTask)
                                            context -> {
                                                sdkCalls.incrementAndGet();
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.result(
                                                                Values.of("answer", 42)));
                                            };
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(wait)
                        .allowTask(sdk)
                        .modes(Set.of(mode))
                        .authorization(authorization)
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "first",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        wait.type(),
                                                                        "version",
                                                                        wait.version()))),
                                                Map.of(
                                                        "id",
                                                        "sdk",
                                                        "dependsOn",
                                                        List.of("first"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        sdk.type(),
                                                                        "version",
                                                                        sdk.version())))))));
        var proposed =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "resume",
                                0,
                                GraphPatch.builder()
                                        .addNode(
                                                Values.copyOf(
                                                        Map.of(
                                                                "id",
                                                                "first",
                                                                "dependsOn",
                                                                List.of("planner"),
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                wait.type(),
                                                                                "version",
                                                                                wait.version())))))
                                        .addNode(
                                                Values.copyOf(
                                                        Map.of(
                                                                "id",
                                                                "sdk",
                                                                "dependsOn",
                                                                List.of("first"),
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                sdk.type(),
                                                                                "version",
                                                                                sdk.version())))))
                                        .build())
                        : new GraphEvolutionRequest(
                                "resume",
                                mode,
                                0,
                                document,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var proposal =
                admissionDeadline == null
                        ? proposed
                        : proposed.withAdmissionDeadline(admissionDeadline);
        return MerakJob.of(
                        "reauthorize",
                        published(
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "planner",
                                                List.of(),
                                                policy,
                                                task(
                                                        "reauthorize.planner",
                                                        () ->
                                                                context -> {
                                                                    planners.incrementAndGet();
                                                                    context.requestGraphEvolution(
                                                                            proposal);
                                                                }))
                                        .build()))
                .withTimeout(Duration.ofSeconds(25));
    }

    private record PublicSeed(
            MerakJob job, GraphRegistry graphs, JdbcRunStore store, StoredRun saved)
            implements AutoCloseable {
        RunStore observed(AtomicInteger claims, Runnable afterClaim) {
            return (RunStore)
                    java.lang.reflect.Proxy.newProxyInstance(
                            RunStore.class.getClassLoader(),
                            new Class<?>[] {RunStore.class},
                            (proxy, method, arguments) -> {
                                try {
                                    var result = method.invoke(store, arguments);
                                    if (method.getName().equals("claim")) {
                                        claims.incrementAndGet();
                                        afterClaim.run();
                                    }
                                    return result;
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }

        UUID id() {
            return saved.runId();
        }

        @Override
        public void close() {
            store.close();
        }
    }

    private static PublicSeed publicSeed(MerakJob job) throws Exception {
        return publicSeed(job, ignored -> {});
    }

    private static PublicSeed publicSeed(MerakJob job, Consumer<Run> ready) throws Exception {
        UUID id;
        Values image;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            ready.accept(run);
            id = run.submission().id();
            image = runtime.checkpoint(run);
            runtime.cancel(run);
            runtime.released();
        }
        var graphs = new GraphRegistry();
        var reference = job.graphReference().orElseThrow();
        assertEquals(
                reference,
                graphs.publish(
                                reference.graphId(),
                                reference.graphVersion(),
                                reference.handlerVersion(),
                                job.graph(),
                                null)
                        .reference());
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var store = new JdbcRunStore(database);
        store.initialize();
        var saved =
                new StoredRun(
                        id,
                        0,
                        1,
                        reference,
                        DurableRunSession.CODEC,
                        Instant.now(),
                        Optional.empty(),
                        RunState.valueOf(CheckpointValues.text(image, "runState")),
                        true,
                        Values.copyOf(
                                Map.of(
                                        "formatVersion",
                                        2,
                                        "execution",
                                        merak.runtime.ExecutionDescriptor.selected(
                                                        merak.runtime.BackendId.AKKA,
                                                        "platform",
                                                        merak.MerakConfigurator.defaultConf()
                                                                .executionProfileCatalog(),
                                                        merak.runtime.ExecutionDescriptor
                                                                .SelectionReason.ENGINE_DEFAULT)
                                                .toValues()
                                                .asMap(),
                                        "owner",
                                        image.asMap(),
                                        "terminal",
                                        List.of())));
        assertTrue(store.create(saved));
        return new PublicSeed(job, graphs, store, saved);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void recoveryNotificationRejectionPrecedesAuthorizationClaimAndBusinessAdmission(
            GraphEvolutionMode mode) throws Exception {
        var claims = new AtomicInteger();
        var permissions = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("notification.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.stage()
                                    == GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY)
                                permissions.incrementAndGet();
                            return true;
                        });
        try (var seed =
                        publicSeed(
                                reauthorizedJob(
                                        mode,
                                        authorization,
                                        null,
                                        new AtomicInteger(),
                                        new AtomicInteger(),
                                        factories,
                                        sdk));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .runtime(
                                                new merak.runtime.RuntimeConfiguration(
                                                        merak.runtime.BackendId.AKKA,
                                                        Set.of(merak.runtime.BackendId.AKKA),
                                                        2,
                                                        5,
                                                        16,
                                                        4))
                                        .durability(
                                                DurabilityOptions.using(
                                                        seed.observed(claims, () -> {}),
                                                        seed.graphs()))
                                        .build())) {
            var before = engine.resourceStatistics();
            int previousFactories = factories.get();
            int previousSdk = sdk.get();
            for (int retry = 0; retry < 3; retry++) {
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(seed.id())
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.OVERLOADED,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertEquals(0, claims.get());
                assertEquals(0, permissions.get());
                assertEquals(previousFactories, factories.get());
                assertEquals(previousSdk, sdk.get());
                assertEquals(before, engine.resourceStatistics());
                assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void recoveryPreflightUsesTheOriginalWorkerAndBudgetBeforeTwoPublicClaims(
            GraphEvolutionMode mode) throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var claims = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var checked = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("preclaim.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.stage()
                                    == GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY) {
                                assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("merak-worker-"));
                                checked.add(request);
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        try (var seed =
                        publicSeed(
                                reauthorizedJob(
                                        mode,
                                        authorization,
                                        null,
                                        planners,
                                        first,
                                        factories,
                                        sdk));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        seed.observed(claims, () -> {}),
                                                        seed.graphs()))
                                        .build())) {
            var other =
                    engine.submit(
                            MerakJob.of(
                                    "preclaim.independent",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "park",
                                                    List.of(),
                                                    task(
                                                            "preclaim.park",
                                                            () ->
                                                                    context ->
                                                                            context
                                                                                    .requestEventWait(
                                                                                            request(
                                                                                                    Duration
                                                                                                            .ofSeconds(
                                                                                                                    20)))))
                                            .build()));
            eventually(
                    () ->
                            other.waitSnapshots().size() == 1
                                    && engine.resourceStatistics().reservedNodeCells() == 0);
            var before = engine.resourceStatistics();
            var pending = engine.resume(seed.id()).toCompletableFuture();
            try {
                assertTrue(entered.await(4, TimeUnit.SECONDS));
                assertFalse(pending.isDone());
                assertEquals(0, claims.get());
                assertEquals(before, engine.resourceStatistics());
                assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
                assertEquals(0, factories.get());
                assertEquals(0, sdk.get());
                assertEquals(1, checked.size());
                assertEquals(2, checked.get(0).attempt().ownerEpoch());
                assertEquals("planner", checked.get(0).attempt().node().nodeId());
                assertEquals(
                        seed.job()
                                .graph()
                                .nodes()
                                .get("planner")
                                .evolutionPolicy()
                                .orElseThrow()
                                .contractHash(),
                        checked.get(0).policyHash());
                assertEquals(
                        mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                        checked.get(0).topologyRevision());
            } finally {
                release.countDown();
            }
            pending.get(5, TimeUnit.SECONDS);
            engine.suspend(seed.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
            var saved = seed.store().load(seed.id()).orElseThrow();
            assertEquals(
                    CheckpointValues.get(
                            CheckpointValues.object(
                                    CheckpointValues.get(storedOwner(seed.saved()), "resources")),
                            "evolution"),
                    CheckpointValues.get(
                            CheckpointValues.object(
                                    CheckpointValues.get(storedOwner(saved), "resources")),
                            "evolution"));
            var resumed = engine.resume(seed.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(2, claims.get());
            assertEquals(2, checked.size());
            assertEquals(3, checked.get(1).attempt().ownerEpoch());
            assertEquals(checked.get(0).attempt().id(), checked.get(1).attempt().id());
            assertEquals(
                    checked.get(0).proposal().proposalHash(),
                    checked.get(1).proposal().proposalHash());
            var wait =
                    resumed.waitSnapshots().values().stream()
                            .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst()
                            .orElseThrow();
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    resumed.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .status());
            assertTrue(
                    resumed.completion()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .isSucceed());
            assertEquals(1, planners.get());
            assertEquals(1, first.get());
            assertEquals(1, sdk.get());
            other.cancel();
            other.await();
            eventually(
                    () ->
                            engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().retainedAttemptRecords() == 0);
        } finally {
            release.countDown();
        }
    }

    @Test
    void recoveryPreflightPermissionCannotBeForgedAsAPersistedOwnerAuthorization() {
        var wall = Instant.now();
        var deadline =
                new DeadlineBudget(System.nanoTime(), Duration.ofSeconds(5))
                        .checkpoint(wall, System.nanoTime());
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                new EvolutionControlCheckpoint.Image(
                                        true,
                                        0,
                                        EvolutionControlCheckpoint.Phase.AUTHORIZING,
                                        Optional.of(
                                                GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY),
                                        Optional.of(deadline),
                                        Optional.empty(),
                                        Optional.empty(),
                                        Optional.empty()));
        assertEquals(InvalidCheckpointException.Reason.STATE, failure.reason());
    }

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            abandonedRecoveryCases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                java.util.stream.Stream.of(
                                                "before_timeout",
                                                "before_cancel",
                                                "after_timeout",
                                                "after_cancel")
                                        .map(
                                                scenario ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(mode, scenario)));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("abandonedRecoveryCases")
    void abandonedAuthorizationCannotClaimOrReleaseANewerRecoveryOfTheSameRun(
            GraphEvolutionMode mode, String scenario) throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var claims = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var firstCheck = new AtomicBoolean(true);
        var abandonedStage =
                scenario.startsWith("before")
                        ? GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY
                        : GraphEvolutionAuthorization.Stage.BEFORE_APPLY;
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("abandoned.permission", "1"),
                        scenario.endsWith("timeout")
                                ? Duration.ofMillis(400)
                                : Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0
                                    && request.stage() == abandonedStage
                                    && firstCheck.compareAndSet(true, false)) {
                                entered.countDown();
                                try {
                                    while (release.getCount() != 0)
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                } finally {
                                    exited.countDown();
                                }
                            }
                            return true;
                        });
        try (var seed =
                        publicSeed(
                                reauthorizedJob(
                                        mode,
                                        authorization,
                                        null,
                                        planners,
                                        first,
                                        factories,
                                        sdk));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        seed.observed(claims, () -> {}),
                                                        seed.graphs()))
                                        .build())) {
            var abandoned = engine.resume(seed.id()).toCompletableFuture();
            try {
                assertTrue(entered.await(4, TimeUnit.SECONDS));
                if (scenario.endsWith("cancel")) assertTrue(engine.cancel(seed.id()));
                var failure =
                        assertInstanceOf(
                                DurabilityException.class,
                                assertThrows(
                                                ExecutionException.class,
                                                () -> abandoned.get(4, TimeUnit.SECONDS))
                                        .getCause());
                assertEquals(
                        scenario.endsWith("cancel")
                                ? DurabilityException.Reason.UNAVAILABLE
                                : DurabilityException.Reason.PREFLIGHT,
                        failure.reason());
                int originalClaims = scenario.startsWith("after") ? 1 : 0;
                assertEquals(originalClaims, claims.get());
                eventually(
                        () ->
                                engine.resourceStatistics().admittedNodes() == 0
                                        && engine.resourceStatistics().retainedAttemptRecords()
                                                == 0);
                var current =
                        engine.resume(seed.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(originalClaims + 1, claims.get());
                assertEquals(
                        originalClaims + 2,
                        seed.store().load(seed.id()).orElseThrow().ownerEpoch());
                assertEquals(
                        1,
                        exited.getCount(),
                        "Old host callback must still be running while the new owner is live");
                var resources = engine.resourceStatistics();
                assertTrue(resources.admittedNodes() > 0);
                assertEquals(0, factories.get());
                release.countDown();
                assertTrue(exited.await(3, TimeUnit.SECONDS));
                assertEquals(resources, engine.resourceStatistics());
                assertEquals(originalClaims + 1, claims.get());
                var wait =
                        current.waitSnapshots().values().stream()
                                .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                .findFirst()
                                .orElseThrow();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        current.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
                assertTrue(
                        current.completion()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .isSucceed());
                assertEquals(1, planners.get());
                assertEquals(1, first.get());
                assertEquals(1, factories.get());
                assertEquals(1, sdk.get());
                assertTrue(abandoned.isCompletedExceptionally());
                assertEquals(originalClaims + 1, claims.get());
            } finally {
                release.countDown();
            }
        } finally {
            release.countDown();
        }
    }

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            mixedHistoryCases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                java.util.stream.Stream.of("allow", "deny_before", "deny_after")
                                        .map(
                                                scenario ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(mode, scenario)));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("mixedHistoryCases")
    void retiredFixedParentCannotHideItsOldGeneratedDescendantsFromRecoveryPermission(
            GraphEvolutionMode mode, String scenario) throws Exception {
        var parked = new CompletableFuture<Void>();
        var planners = new AtomicInteger();
        var leaves = new AtomicInteger();
        var replacements = new AtomicInteger();
        var claims = new AtomicInteger();
        var denied = new AtomicBoolean();
        var original = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var recovery = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var leafRef = new TaskReference("retired.history.leaf", "1");
        var parkRef = new TaskReference("retired.history.park", "1");
        var newRef = new TaskReference("retired.history.replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leafRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> leaves.incrementAndGet())
                        .registerVersion(
                                new TaskDescriptor(
                                        parkRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            if (context.parameters().require("n", Integer.class)
                                                    == 1) {
                                                parked.complete(null);
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(20)));
                                            }
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        newRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            replacements.incrementAndGet();
                                            context.setResult("replacement", 42);
                                        });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("retired.history.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() == 0
                                    && request.stage()
                                            == GraphEvolutionAuthorization.Stage.BEFORE_COMPILE)
                                original.add(request);
                            if (request.attempt().ownerEpoch() > 0) {
                                if (request.stage()
                                        == GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY)
                                    recovery.add(request);
                                return !denied.get();
                            }
                            return true;
                        });
        var childPolicy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leafRef)
                        .allowTask(parkRef)
                        .modes(Set.of(mode))
                        .authorization(authorization)
                        .build();
        var fresh =
                Values.copyOf(
                        Map.of(
                                "id",
                                "fresh",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                leafRef.type(),
                                                "version",
                                                leafRef.version()))));
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                fresh.asMap(),
                                                Map.of(
                                                        "id",
                                                        "park",
                                                        "dependsOn",
                                                        List.of("fresh"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        parkRef.type(),
                                                                        "version",
                                                                        parkRef.version())))))));
        var iteration =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                childPolicy,
                                task(
                                        "retired.history.planner",
                                        () ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    int next =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1;
                                                    (next == 2
                                                                    ? LoopStep.finish(
                                                                            Values.of("n", next),
                                                                            Values.empty())
                                                                    : LoopStep.next(
                                                                            Values.of("n", next)))
                                                            .toValues()
                                                            .asMap()
                                                            .forEach(context::setResult);
                                                    context.requestGraphEvolution(
                                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                                    ? GraphEvolutionRequest.patch(
                                                                            "retired.plan",
                                                                            0,
                                                                            GraphPatch.builder()
                                                                                    .replaceNode(
                                                                                            fresh)
                                                                                    .build())
                                                                    : new GraphEvolutionRequest(
                                                                            "retired.plan",
                                                                            mode,
                                                                            0,
                                                                            document,
                                                                            context.parameters(),
                                                                            null,
                                                                            null,
                                                                            merak.api
                                                                                    .GraphEvolutionRequest
                                                                                    .FailurePolicy
                                                                                    .FAIL_NODE,
                                                                            null));
                                                }));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            iteration
                    .node(
                            "fresh",
                            List.of("planner"),
                            task(
                                    "retired.history.unused",
                                    () -> context -> fail("Old pending generation ran")))
                    .node("park", List.of("fresh"), tasks.bind(parkRef, Values.empty()));
        var body =
                ActorAgentGraph.builder()
                        .loopNode(
                                "round",
                                List.of(),
                                new LoopDefinition(
                                        "rounds", iteration.build(), LoopLimits.defaults()),
                                task(
                                        "retired.history.loop",
                                        () ->
                                                context ->
                                                        context.requestLoop(
                                                                new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        java.util.Optional
                                                                                .empty()))))
                        .build();
        var rootPolicy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(newRef)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var replacement =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("replacer"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                newRef.type(),
                                                                "version",
                                                                newRef.version())))))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "target",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        body,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                task(
                                        "retired.history.parent",
                                        () ->
                                                context ->
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "one",
                                                                                        Values
                                                                                                .empty()))))))
                        .evolvingNode(
                                "replacer",
                                List.of(),
                                rootPolicy,
                                task(
                                        "retired.history.replacer",
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                parked.thenCompose(
                                                                                ignored ->
                                                                                        context.evolution()
                                                                                                .prepareEvolution(
                                                                                                        PrepareEvolutionRequest
                                                                                                                .stopping(
                                                                                                                        0,
                                                                                                                        Set
                                                                                                                                .of(
                                                                                                                                        "target"),
                                                                                                                        Duration
                                                                                                                                .ofSeconds(
                                                                                                                                        10))))
                                                                        .thenApply(
                                                                                hold ->
                                                                                        TaskOutcome
                                                                                                .evolving(
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        GraphEvolutionRequest
                                                                                                                .patch(
                                                                                                                        "retire.parent",
                                                                                                                        hold,
                                                                                                                        replacement)))))
                        .node(
                                "done",
                                List.of("replacer"),
                                task(
                                        "retired.history.done",
                                        () ->
                                                context -> {
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
                                                }))
                        .build();
        try (var seed =
                publicSeed(
                        MerakJob.of("retired.history", published(graph))
                                .withTimeout(Duration.ofSeconds(25)),
                        run ->
                                eventually(
                                        () ->
                                                run.waits().stream()
                                                        .anyMatch(
                                                                wait ->
                                                                        wait.attempt()
                                                                                        .node()
                                                                                        .path()
                                                                                        .equals("/")
                                                                                && wait.attempt()
                                                                                        .node()
                                                                                        .nodeId()
                                                                                        .equals(
                                                                                                "done"))))) {
            var archive = scopeHistory(seed.id(), storedOwner(seed.saved()), 2);
            assertEquals(2, original.size());
            assertEquals(2, planners.get());
            assertEquals(2, leaves.get());
            assertEquals(1, replacements.get());
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 6, archive.scopes().size());
            assertTrue(
                    archive.scopes().values().stream()
                            .filter(scope -> !scope.origin().path().equals("/"))
                            .allMatch(ScopeHistoryCheckpoint.Scope::closed));
            assertEquals(1, archive.scopes().get("/").topology().retired().size());
            assertEquals(
                    1, archive.scopes().get("/").topology().active().get("target").generation());
            if (scenario.equals("deny_before")) denied.set(true);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            DurabilityOptions.using(
                                                    seed.observed(
                                                            claims,
                                                            () -> {
                                                                if (scenario.equals("deny_after"))
                                                                    denied.set(true);
                                                            }),
                                                    seed.graphs()))
                                    .build())) {
                var pending = engine.resume(seed.id()).toCompletableFuture();
                if (!scenario.equals("allow")) {
                    assertEquals(
                            DurabilityException.Reason.PREFLIGHT,
                            assertInstanceOf(
                                            DurabilityException.class,
                                            assertThrows(
                                                            ExecutionException.class,
                                                            () -> pending.get(5, TimeUnit.SECONDS))
                                                    .getCause())
                                    .reason());
                    assertEquals(scenario.equals("deny_before") ? 0 : 1, claims.get());
                    if (scenario.equals("deny_before"))
                        assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
                    assertEquals(0, engine.resourceStatistics().admittedNodes());
                } else {
                    var handle = pending.get(5, TimeUnit.SECONDS);
                    assertEquals(2, recovery.size());
                    assertTrue(
                            handle.effectivePlan("/")
                                    .orElseThrow()
                                    .nodes()
                                    .get("target")
                                    .fanOuts()
                                    .isEmpty());
                    var wait =
                            handle.waitSnapshots().values().stream()
                                    .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals("done", wait.attempt().node().nodeId());
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS)
                                    .status());
                    var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                }
                for (var check : recovery) {
                    var initial =
                            original.stream()
                                    .filter(
                                            value ->
                                                    value.attempt()
                                                            .id()
                                                            .equals(check.attempt().id()))
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(initial.policyHash(), check.policyHash());
                    assertEquals(initial.proposal(), check.proposal());
                    assertEquals(initial.attempt().node(), check.attempt().node());
                }
                assertEquals(2, planners.get());
                assertEquals(2, leaves.get());
                assertEquals(1, replacements.get());
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("mixedHistoryCases")
    void closedGeneratedGraphsInsideFanOutLoopsKeepTheirOriginalPermissionAndRetiredInstances(
            GraphEvolutionMode mode, String scenario) throws Exception {
        var planners = new AtomicInteger();
        var leaves = new AtomicInteger();
        var retiredFactories = new AtomicInteger();
        var claims = new AtomicInteger();
        var denied = new AtomicReference<String>();
        var original = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var recovery = new CopyOnWriteArrayList<GraphEvolutionAuthorization.Request>();
        var reference = new TaskReference("history.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            leaves.incrementAndGet();
                                            context.setResult("leaf", 42);
                                        });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("history.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() == 0
                                    && request.stage()
                                            == GraphEvolutionAuthorization.Stage.BEFORE_COMPILE)
                                original.add(request);
                            if (request.attempt().ownerEpoch() > 0) {
                                if (request.stage()
                                        == GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY)
                                    recovery.add(request);
                                if (Objects.equals(denied.get(), request.attempt().node().path()))
                                    return false;
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .authorization(authorization)
                        .build();
        var leaf =
                Values.copyOf(
                        Map.of(
                                "id",
                                "fresh",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "closed.plan", 0, GraphPatch.builder().replaceNode(leaf).build())
                        : new GraphEvolutionRequest(
                                "closed.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(leaf.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var iteration =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                task(
                                        "history.planner",
                                        () ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    int next =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1;
                                                    (next == 2
                                                                    ? LoopStep.finish(
                                                                            Values.of("n", next),
                                                                            Values.of("answer", 42))
                                                                    : LoopStep.next(
                                                                            Values.of("n", next)))
                                                            .toValues()
                                                            .asMap()
                                                            .forEach(context::setResult);
                                                    context.requestGraphEvolution(proposal);
                                                }));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            iteration.node(
                    "fresh",
                    List.of("planner"),
                    task(
                            "history.retired",
                            () -> {
                                retiredFactories.incrementAndGet();
                                throw new AssertionError("Retired factory was called");
                            }));
        var loop =
                new LoopDefinition(
                        "rounds",
                        iteration.build(),
                        new LoopLimits(3, 40, 8, 16000, 1, 16000, 64000));
        var body =
                ActorAgentGraph.builder()
                        .loopNode(
                                "round",
                                List.of(),
                                loop,
                                task(
                                        "history.loop",
                                        () ->
                                                context ->
                                                        context.requestLoop(
                                                                new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        java.util.Optional
                                                                                .empty()))))
                        .build();
        var fanOut =
                new FanOutDefinition(
                        "items",
                        body,
                        new FanOutLimits(2, 200, 8, 2, 16000, 128000),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "items",
                                List.of(),
                                fanOut,
                                task(
                                        "history.items",
                                        () ->
                                                context ->
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "a",
                                                                                        Values
                                                                                                .empty()),
                                                                                new FanOutItem(
                                                                                        "b",
                                                                                        Values
                                                                                                .empty()))))))
                        .node(
                                "wait",
                                List.of("items"),
                                task(
                                        "history.wait",
                                        () ->
                                                context -> {
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
                                                }))
                        .build();
        try (var seed =
                publicSeed(
                        MerakJob.of("history.mixed", published(graph))
                                .withTimeout(Duration.ofSeconds(25)))) {
            assertEquals(4, original.size());
            assertEquals(4, planners.get());
            assertEquals(4, leaves.get());
            assertEquals(0, retiredFactories.get());
            var archive = scopeHistory(seed.id(), storedOwner(seed.saved()), 2);
            assertEquals(mode == GraphEvolutionMode.PATCH_SCOPE ? 7 : 11, archive.scopes().size());
            assertTrue(
                    archive.scopes().values().stream()
                            .filter(scope -> !scope.origin().path().equals("/"))
                            .allMatch(ScopeHistoryCheckpoint.Scope::closed));
            assertEquals(
                    mode == GraphEvolutionMode.PATCH_SCOPE ? 4 : 0,
                    archive.scopes().values().stream()
                            .mapToLong(scope -> scope.topology().retired().size())
                            .sum());
            var expected = new LinkedHashMap<UUID, GraphEvolutionAuthorization.Request>();
            original.forEach(request -> expected.put(request.attempt().id(), request));
            String deniedPath = original.get(3).attempt().node().path();
            if (scenario.equals("deny_before")) denied.set(deniedPath);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            DurabilityOptions.using(
                                                    seed.observed(
                                                            claims,
                                                            () -> {
                                                                if (scenario.equals("deny_after"))
                                                                    denied.set(deniedPath);
                                                            }),
                                                    seed.graphs()))
                                    .build())) {
                var pending = engine.resume(seed.id()).toCompletableFuture();
                if (!scenario.equals("allow")) {
                    assertEquals(
                            DurabilityException.Reason.PREFLIGHT,
                            assertInstanceOf(
                                            DurabilityException.class,
                                            assertThrows(
                                                            ExecutionException.class,
                                                            () -> pending.get(5, TimeUnit.SECONDS))
                                                    .getCause())
                                    .reason());
                    assertEquals(scenario.equals("deny_before") ? 0 : 1, claims.get());
                    if (scenario.equals("deny_before"))
                        assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
                    assertEquals(0, engine.resourceStatistics().admittedNodes());
                    assertEquals(4, planners.get());
                    assertEquals(4, leaves.get());
                } else {
                    var firstOwner = pending.get(5, TimeUnit.SECONDS);
                    var receipts = firstOwner.graphEvolutions(8, 65536).operations();
                    assertEquals(4, receipts.size());
                    assertEquals(
                            4,
                            receipts.stream()
                                    .map(GraphEvolutionSnapshot::scope)
                                    .distinct()
                                    .count());
                    assertTrue(
                            receipts.stream()
                                    .allMatch(
                                            value ->
                                                    value.accepted()
                                                            && value.phase()
                                                                    == GraphEvolutionSnapshot.Phase
                                                                            .COMPLETED
                                                            && value.resultAvailable()));
                    engine.suspend(seed.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    var saved = seed.store().load(seed.id()).orElseThrow();
                    var again = scopeHistory(seed.id(), storedOwner(saved), 3);
                    assertEquals(archive.instanceNodes(), again.instanceNodes());
                    assertEquals(archive.attempts(), again.attempts());
                    assertEquals(archive.controls(), again.controls());
                    archive.scopes()
                            .forEach(
                                    (path, scope) -> {
                                        if (!path.equals("/"))
                                            assertEquals(scope, again.scopes().get(path));
                                    });
                    assertEquals(
                            2,
                            again.scopes()
                                    .get("/")
                                    .nodes()
                                    .get("wait")
                                    .latestAttempt()
                                    .orElseThrow()
                                    .identity()
                                    .ownerEpoch());
                    assertEquals(
                            CheckpointValues.get(
                                    CheckpointValues.object(
                                            CheckpointValues.get(
                                                    storedOwner(seed.saved()), "evolution")),
                                    "operations"),
                            CheckpointValues.get(
                                    CheckpointValues.object(
                                            CheckpointValues.get(storedOwner(saved), "evolution")),
                                    "operations"));
                    var resumed =
                            engine.resume(seed.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertEquals(receipts, resumed.graphEvolutions(8, 65536).operations());
                    var wait =
                            resumed.waitSnapshots().values().stream()
                                    .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals(
                            EventReceipt.Status.ACCEPTED,
                            resumed.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS)
                                    .status());
                    var result =
                            resumed.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(2, claims.get());
                    assertEquals(8, recovery.size());
                    assertEquals(4, planners.get());
                    assertEquals(4, leaves.get());
                }
                for (var check : recovery) {
                    var initial = expected.get(check.attempt().id());
                    assertNotNull(initial);
                    assertEquals(initial.policyHash(), check.policyHash());
                    assertEquals(initial.proposal(), check.proposal());
                    assertEquals(initial.attempt().node(), check.attempt().node());
                    assertEquals(initial.attempt().number(), check.attempt().number());
                    assertEquals(
                            mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                            check.topologyRevision());
                }
                assertEquals(0, retiredFactories.get());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "throw",
                "timeout",
                "late",
                "closed",
                "cancel",
                "exhausted",
                "queued_expired",
                "after_claim"
            })
    void preclaimAuthorizationFailureAndLatePermissionCannotStartBusiness(String scenario)
            throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var claims = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var allowed = new AtomicBoolean(true);
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("preclaim.failure", "1"),
                        Duration.ofMillis(400),
                        Optional.empty(),
                        request -> {
                            if (request.stage()
                                    != GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY)
                                return allowed.get();
                            entered.countDown();
                            try {
                                if (scenario.equals("throw"))
                                    throw new IllegalStateException("private_host_details");
                                if (scenario.equals("after_claim")) return true;
                                if (scenario.equals("late") || scenario.equals("cancel")) {
                                    while (release.getCount() != 0)
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                } else release.await();
                                return true;
                            } finally {
                                exited.countDown();
                            }
                        });
        var pool =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1));
        boolean borrowed = scenario.equals("exhausted") || scenario.equals("queued_expired");
        var busy = new CountDownLatch(1);
        var configuration =
                borrowed
                        ? CONFIG.toBuilder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .workerExecutor(pool)
                                .build()
                        : CONFIG;
        try (var seed =
                publicSeed(
                        reauthorizedJob(
                                scenario.equals("after_claim")
                                        ? GraphEvolutionMode.PATCH_SCOPE
                                        : GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                authorization,
                                null,
                                planners,
                                first,
                                factories,
                                sdk))) {
            if (borrowed) {
                pool.execute(
                        () -> {
                            busy.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException failure) {
                                Thread.currentThread().interrupt();
                            }
                        });
                assertTrue(busy.await(3, TimeUnit.SECONDS));
                if (scenario.equals("exhausted")) pool.execute(() -> {});
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            configuration.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            DurabilityOptions.using(
                                                    seed.observed(claims, () -> allowed.set(false)),
                                                    seed.graphs()))
                                    .build())) {
                var pending = engine.resume(seed.id()).toCompletableFuture();
                CompletableFuture<Void> closed = null;
                try {
                    if (!borrowed) assertTrue(entered.await(3, TimeUnit.SECONDS));
                    if (scenario.equals("closed"))
                        closed = CompletableFuture.runAsync(engine::close);
                    if (scenario.equals("cancel")) assertTrue(engine.cancel(seed.id()));
                    var failure =
                            assertInstanceOf(
                                    DurabilityException.class,
                                    assertThrows(
                                                    ExecutionException.class,
                                                    () -> pending.get(4, TimeUnit.SECONDS))
                                            .getCause());
                    assertEquals(
                            scenario.equals("exhausted")
                                    ? DurabilityException.Reason.OVERLOADED
                                    : scenario.equals("closed") || scenario.equals("cancel")
                                            ? DurabilityException.Reason.UNAVAILABLE
                                            : DurabilityException.Reason.PREFLIGHT,
                            failure.reason());
                    assertNull(failure.getCause());
                    assertFalse(failure.toString().contains("private_host_details"));
                    assertEquals(scenario.equals("after_claim") ? 1 : 0, claims.get());
                    if (!scenario.equals("after_claim"))
                        assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
                    assertEquals(1, planners.get());
                    assertEquals(1, first.get());
                    assertEquals(0, factories.get());
                    assertEquals(0, sdk.get());
                } finally {
                    release.countDown();
                }
                if (closed != null) closed.get(5, TimeUnit.SECONDS);
                else
                    eventually(
                            () ->
                                    engine.resourceStatistics().admittedNodes() == 0
                                            && engine.resourceStatistics().retainedAttemptRecords()
                                                    == 0);
                if (borrowed) assertEquals(1, exited.getCount());
                else assertTrue(exited.await(3, TimeUnit.SECONDS));
                assertEquals(scenario.equals("after_claim") ? 1 : 0, claims.get());
            }
        } finally {
            release.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void actualAgentGraphRecoveryPermissionIsCheckedBeforeClaimWithoutRepeatingItsModel(
            GraphEvolutionMode mode) throws Exception {
        var models = new AtomicInteger();
        var generated = new AtomicInteger();
        var queries = new AtomicInteger();
        var checks = new AtomicInteger();
        var claims = new AtomicInteger();
        var reference = new TaskReference("preclaim.agent.child", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            generated.incrementAndGet();
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "child",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "agent.preclaim", 0, GraphPatch.builder().addNode(node).build())
                        : new GraphEvolutionRequest(
                                "agent.preclaim",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        merak.agent.ReconcilingModelClient client =
                new merak.agent.ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("preclaim.agent.query", "1");
                    }

                    @Override
                    public CompletionStage<
                                    merak.agent.AgentOperationResolution<merak.agent.ModelResponse>>
                            reconcile(
                                    merak.agent.ModelRequest input,
                                    merak.agent.AgentCallContext context) {
                        queries.incrementAndGet();
                        throw new AssertionError("Saved model must not be queried again");
                    }

                    @Override
                    public CompletionStage<merak.agent.ModelResponse> complete(
                            merak.agent.ModelRequest input, merak.agent.AgentCallContext context) {
                        models.incrementAndGet();
                        return CompletableFuture.completedStage(
                                new merak.agent.ModelResponse(
                                        new merak.agent.AgentAction.EvolveGraph(proposal),
                                        new merak.agent.ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var authorization =
                new merak.agent.AgentGraphAuthorizationPolicy(
                        new TaskReference("preclaim.agent.permission", "1"),
                        Set.of("graph.plan"),
                        false,
                        request -> {
                            if (request.stage()
                                    == merak.agent.AgentGraphAuthorizationRequest.Stage
                                            .BEFORE_RECOVERY) {
                                checks.incrementAndGet();
                                assertEquals(
                                        proposal.proposalHash(), request.plan().proposalHash());
                                assertEquals(2, request.attempt().ownerEpoch());
                                return false;
                            }
                            return true;
                        });
        var definition =
                new merak.agent.AgentDefinition(
                                new TaskReference("preclaim.agent.model", "1"),
                                client,
                                Values.empty(),
                                "rules",
                                new merak.agent.ToolRegistry(),
                                Set.of(),
                                Set.of("graph.plan"),
                                ConfigurationSchema.anyObject(),
                                merak.agent.AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(
                                merak.agent.AgentGraphPolicy.of(policy)
                                        .withAuthorization(authorization));
        var raw =
                merak.agent.AgentJobs.job(
                        "agent.preclaim", definition, merak.agent.AgentInput.goal("plan"));
        try (var seed =
                        publicSeed(
                                new MerakJob(
                                        raw.name(),
                                        published(raw.graph()),
                                        raw.parameters(),
                                        Duration.ofSeconds(25)));
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        seed.observed(claims, () -> {}),
                                                        seed.graphs()))
                                        .build())) {
            var failure =
                    assertInstanceOf(
                            DurabilityException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () ->
                                                    engine.resume(seed.id())
                                                            .toCompletableFuture()
                                                            .get(5, TimeUnit.SECONDS))
                                    .getCause());
            assertEquals(DurabilityException.Reason.PREFLIGHT, failure.reason());
            assertEquals(1, checks.get());
            assertEquals(0, claims.get());
            assertEquals(seed.saved(), seed.store().load(seed.id()).orElseThrow());
            assertEquals(1, models.get());
            assertEquals(1, generated.get());
            assertEquals(0, queries.get());
            assertEquals(0, engine.resourceStatistics().admittedNodes());
            assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void publicResumeRejectsRevokedGraphPermissionBeforeClaimOrGlobalAdmission(
            GraphEvolutionMode mode) throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var claims = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("preclaim.permission", "1"),
                        Duration.ofSeconds(5),
                        Optional.empty(),
                        request -> request.attempt().ownerEpoch() == 0);
        var job = reauthorizedJob(mode, authorization, null, planners, first, factories, sdk);
        UUID id;
        Values image;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            id = run.submission().id();
            image = runtime.checkpoint(run);
            runtime.cancel(run);
            runtime.released();
        }
        var graphs = new GraphRegistry();
        var reference = job.graphReference().orElseThrow();
        assertEquals(
                reference,
                graphs.publish(
                                reference.graphId(),
                                reference.graphVersion(),
                                reference.handlerVersion(),
                                job.graph(),
                                null)
                        .reference());
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            var saved =
                    new StoredRun(
                            id,
                            0,
                            1,
                            reference,
                            DurableRunSession.CODEC,
                            Instant.now(),
                            Optional.empty(),
                            RunState.valueOf(CheckpointValues.text(image, "runState")),
                            true,
                            Values.copyOf(
                                    Map.of(
                                            "formatVersion",
                                            2,
                                            "execution",
                                            merak.runtime.ExecutionDescriptor.selected(
                                                            merak.runtime.BackendId.AKKA,
                                                            "platform",
                                                            merak.MerakConfigurator.defaultConf()
                                                                    .executionProfileCatalog(),
                                                            merak.runtime.ExecutionDescriptor
                                                                    .SelectionReason.ENGINE_DEFAULT)
                                                    .toValues()
                                                    .asMap(),
                                            "owner",
                                            image.asMap(),
                                            "terminal",
                                            List.of())));
            assertTrue(store.create(saved));
            var observed =
                    (RunStore)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("claim"))
                                            claims.incrementAndGet();
                                        try {
                                            return method.invoke(store, arguments);
                                        } catch (
                                                java.lang.reflect.InvocationTargetException
                                                        failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(observed, graphs))
                                    .build())) {
                assertThrows(
                        ExecutionException.class,
                        () -> engine.resume(id).toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(0, claims.get());
                assertEquals(saved, store.load(id).orElseThrow());
                assertEquals(0, engine.activeJobCount());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
                assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
                assertEquals(1, planners.get());
                assertEquals(1, first.get());
                assertEquals(0, factories.get());
                assertEquals(0, sdk.get());
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
            value = GraphEvolutionMode.class,
            names = {"EXECUTE_SUBGRAPH", "REWRITE_SELF", "CONTINUE_WITH_GRAPH"})
    void acceptedGraphWaitsForNewOwnerAuthorizationBeforeConsumingEventsOrStartingAnSdk(
            GraphEvolutionMode mode) throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("reauthorize", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0) {
                                assertEquals(
                                        GraphEvolutionAuthorization.Stage.BEFORE_APPLY,
                                        request.stage());
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        var job = reauthorizedJob(mode, authorization, null, planners, first, factories, sdk);
        StoredRun stored;
        Values originalBudget;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            originalBudget = CheckpointValues.object(CheckpointValues.get(checkpoint, "resources"));
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            try {
                assertTrue(
                        entered.await(3, TimeUnit.SECONDS),
                        "New owner must reauthorize the accepted graph");
                eventually(() -> run.waits().size() == 1);
                var wait = run.waits().get(0);
                var signal =
                        runtime.signalAsync(run, wait.event(UUID.randomUUID(), Values.empty()));
                var checkpoint = runtime.checkpoint(run);
                assertFalse(signal.isDone());
                assertEquals(0, factories.get());
                assertEquals(0, sdk.get());
                var overloaded =
                        runtime.signalAsync(run, wait.event(UUID.randomUUID(), Values.empty()));
                assertInstanceOf(
                        RejectedExecutionException.class,
                        assertThrows(
                                        ExecutionException.class,
                                        () -> overloaded.get(2, TimeUnit.SECONDS))
                                .getCause());
                assertEquals(
                        originalBudget,
                        CheckpointValues.object(CheckpointValues.get(checkpoint, "resources")));
                var state =
                        CheckpointValues.object(
                                CheckpointValues.get(evolutionControl(checkpoint), "state"));
                assertEquals("REAUTHORIZING", CheckpointValues.text(state, "phase"));
                var downgraded =
                        with(
                                checkpoint,
                                "controls",
                                List.of(
                                        with(
                                                        evolutionControl(checkpoint),
                                                        "state",
                                                        with(state, "formatVersion", 1).asMap())
                                                .asMap()));
                var statistics = runtime.resources.snapshot(0);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(stored.runId(), job),
                                        downgraded,
                                        4,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(statistics, runtime.resources.snapshot(0));
                release.countDown();
                assertEquals(
                        EventReceipt.Status.ACCEPTED, signal.get(5, TimeUnit.SECONDS).status());
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                runtime.released();
                var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
                assertEquals(1, usage.proposedOperations());
                assertEquals(1, usage.appliedOperations());
            } finally {
                release.countDown();
            }
        }
        assertEquals(1, planners.get());
        assertEquals(1, first.get());
        assertEquals(1, factories.get());
        assertEquals(1, sdk.get());
    }

    @Test
    void revokedRecoveryPermissionFailsAnAcceptedGraphWithoutIssuingItsSdk() throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("reauthorize", "1"),
                        Duration.ofSeconds(5),
                        Optional.empty(),
                        request -> request.attempt().ownerEpoch() == 0);
        var job =
                reauthorizedJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization,
                        null,
                        planners,
                        first,
                        factories,
                        sdk);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            assertTrue(run.result().get(3, TimeUnit.SECONDS).isFailed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(1, first.get());
        assertEquals(0, factories.get());
        assertEquals(0, sdk.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"timeout", "cancel", "expired_admission", "restart_expired"})
    void acceptedRecoveryPreservesAuthorizationTimeoutCancellationAndOriginalAdmissionSemantics(
            String scenario) throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var timeout =
                scenario.equals("timeout")
                        ? Duration.ofSeconds(1)
                        : scenario.equals("restart_expired")
                                ? Duration.ofSeconds(2)
                                : Duration.ofSeconds(10);
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("reauthorize", "1"),
                        timeout,
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0) {
                                calls.incrementAndGet();
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        var job =
                reauthorizedJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization,
                        scenario.equals("expired_admission") ? Instant.now().plusSeconds(2) : null,
                        planners,
                        first,
                        factories,
                        sdk);
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        if (scenario.equals("expired_admission")) Thread.sleep(2100);
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                eventually(() -> run.waits().size() == 1);
                var wait = run.waits().get(0);
                var signal =
                        runtime.signalAsync(run, wait.event(UUID.randomUUID(), Values.empty()));
                var checkpoint = runtime.checkpoint(run);
                assertFalse(signal.isDone());
                assertEquals(0, factories.get());
                if (scenario.equals("cancel") || scenario.equals("restart_expired")) {
                    if (scenario.equals("restart_expired")) stored = persisted(run, checkpoint, 3);
                    runtime.cancel(run);
                } else if (scenario.equals("timeout"))
                    assertTrue(run.result().get(4, TimeUnit.SECONDS).isFailed());
                else {
                    release.countDown();
                    assertEquals(
                            EventReceipt.Status.ACCEPTED, signal.get(4, TimeUnit.SECONDS).status());
                    assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                }
                runtime.released();
                assertTrue(signal.isDone());
                if (!scenario.equals("expired_admission") && !signal.isCompletedExceptionally())
                    assertNotEquals(EventReceipt.Status.ACCEPTED, signal.join().status());
                var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
                assertEquals(1, usage.appliedOperations());
                assertEquals(1, usage.proposedOperations());
            } finally {
                release.countDown();
            }
        }
        if (scenario.equals("restart_expired")) {
            Thread.sleep(2100);
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                assertTrue(run.result().get(4, TimeUnit.SECONDS).isFailed());
                runtime.released();
            }
        }
        assertEquals(1, calls.get());
        assertEquals(1, planners.get());
        assertEquals(1, first.get());
        assertEquals(scenario.equals("expired_admission") ? 1 : 0, sdk.get());
    }

    @Test
    void aRecoveryAuthorizationGateDoesNotBlockIndependentRootWork() throws Exception {
        var planners = new AtomicInteger();
        var first = new AtomicInteger();
        var factories = new AtomicInteger();
        var sdk = new AtomicInteger();
        var independent = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("reauthorize", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0) {
                                entered.countDown();
                                release.await();
                            }
                            return true;
                        });
        var base =
                reauthorizedJob(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        authorization,
                        null,
                        planners,
                        first,
                        factories,
                        sdk);
        var outside =
                new ActorAgentGraph.Node(
                        "outside",
                        Set.of(),
                        List.of(
                                task(
                                        "outside.wait",
                                        () ->
                                                context ->
                                                        context.requestEventWait(
                                                                request(Duration.ofSeconds(20))))),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        var work =
                new ActorAgentGraph.Node(
                        "independent",
                        Set.of("outside"),
                        List.of(
                                task(
                                        "outside.work",
                                        () -> context -> independent.incrementAndGet())),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        var job =
                MerakJob.of(
                                base.name(),
                                published(
                                        base.graph()
                                                .withNodes(
                                                        List.of(
                                                                base.graph().nodes().get("planner"),
                                                                outside,
                                                                work))))
                        .withTimeout(base.timeout());
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 2);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                eventually(() -> run.waits().size() == 2);
                var outer =
                        run.waits().stream()
                                .filter(wait -> wait.attempt().node().path().equals("/"))
                                .findFirst()
                                .orElseThrow();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        runtime.signal(run, outer.event(UUID.randomUUID(), Values.empty()))
                                .status());
                eventually(() -> independent.get() == 1);
                assertEquals(0, factories.get());
                var inner = run.waits().get(0);
                var signal =
                        runtime.signalAsync(run, inner.event(UUID.randomUUID(), Values.empty()));
                runtime.checkpoint(run);
                assertFalse(signal.isDone());
                release.countDown();
                assertEquals(
                        EventReceipt.Status.ACCEPTED, signal.get(5, TimeUnit.SECONDS).status());
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                runtime.released();
            } finally {
                release.countDown();
            }
        }
        assertEquals(1, independent.get());
        assertEquals(1, sdk.get());
    }

    @Test
    void nestedRecoveryAuthorizationWaitsForEachAncestorAndKeepsItsPendingStageInTheCheckpoint()
            throws Exception {
        var outerEntered = new CountDownLatch(1);
        var outerRelease = new CountDownLatch(1);
        var innerEntered = new CountDownLatch(1);
        var innerRelease = new CountDownLatch(1);
        var innerCalls = new AtomicInteger();
        var sdkCalls = new AtomicInteger();
        var generated = new AtomicInteger();
        var step = new TaskReference("nested.reauthorize", "1");
        var sdk = new TaskReference("nested.sdk", "1");
        var leaf =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "fresh",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        step.type(),
                                                                        "version",
                                                                        step.version(),
                                                                        "config",
                                                                        Map.of("leaf", true)))),
                                                Map.of(
                                                        "id",
                                                        "sdk",
                                                        "dependsOn",
                                                        List.of("fresh"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        sdk.type(),
                                                                        "version",
                                                                        sdk.version())))))));
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        step,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        context -> {
                                            generated.incrementAndGet();
                                            if (config.require("leaf", Boolean.class))
                                                context.requestEventWait(
                                                        request(Duration.ofSeconds(20)));
                                            else
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "inner", leaf, Values.empty()));
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        sdk,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    sdkCalls.incrementAndGet();
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.empty());
                                                });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("nested.authorization", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0) {
                                if (request.attempt().node().path().equals("/")) {
                                    outerEntered.countDown();
                                    outerRelease.await();
                                } else {
                                    innerCalls.incrementAndGet();
                                    innerEntered.countDown();
                                    innerRelease.await();
                                }
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(step)
                        .allowTask(sdk)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .authorization(authorization)
                        .build();
        var middle =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "fresh",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        step.type(),
                                                                        "version",
                                                                        step.version(),
                                                                        "config",
                                                                        Map.of(
                                                                                "leaf",
                                                                                false))))))));
        var job =
                MerakJob.of(
                                "nested.reauthorize",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        task(
                                                                "nested.planner",
                                                                () ->
                                                                        context ->
                                                                                context
                                                                                        .requestGraphEvolution(
                                                                                                GraphEvolutionRequest
                                                                                                        .subgraph(
                                                                                                                "outer",
                                                                                                                middle,
                                                                                                                Values
                                                                                                                        .empty()))))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            try {
                assertTrue(outerEntered.await(3, TimeUnit.SECONDS));
                assertEquals(0, innerCalls.get());
                var checkpoint = runtime.checkpoint(run);
                var pendingInner =
                        CheckpointValues.list(checkpoint, "controls").stream()
                                .map(CheckpointValues::object)
                                .filter(
                                        row ->
                                                CheckpointValues.text(row, "definition")
                                                        .equals("inner"))
                                .findFirst()
                                .orElseThrow();
                var state = CheckpointValues.object(CheckpointValues.get(pendingInner, "state"));
                assertEquals("REAUTHORIZING", CheckpointValues.text(state, "phase"));
                assertTrue(CheckpointValues.list(state, "authorization").isEmpty());
                var wait = run.waits().get(0);
                var signal =
                        runtime.signalAsync(run, wait.event(UUID.randomUUID(), Values.empty()));
                runtime.checkpoint(run);
                assertFalse(signal.isDone());
                outerRelease.countDown();
                assertTrue(innerEntered.await(3, TimeUnit.SECONDS));
                runtime.checkpoint(run);
                assertFalse(signal.isDone());
                assertEquals(0, sdkCalls.get());
                innerRelease.countDown();
                assertEquals(
                        EventReceipt.Status.ACCEPTED, signal.get(5, TimeUnit.SECONDS).status());
                assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                runtime.released();
                var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
                assertEquals(2, usage.proposedOperations());
                assertEquals(2, usage.appliedOperations());
            } finally {
                outerRelease.countDown();
                innerRelease.countDown();
            }
        }
        assertEquals(1, innerCalls.get());
        assertEquals(1, sdkCalls.get());
        assertEquals(2, generated.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"resumable_allowed", "resumable_revoked", "retry_allowed", "retry_revoked"})
    void recoveredInFlightAndRetriedTasksCannotPassAnAcceptedGraphAuthorizationGate(String scenario)
            throws Exception {
        boolean resumable = scenario.startsWith("resumable"),
                allowed = scenario.endsWith("allowed");
        var planners = new AtomicInteger();
        var factories = new AtomicInteger();
        var calls = new AtomicInteger();
        var authorizations = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var pending = new CompletableFuture<TaskOutcome>();
        var reference = new TaskReference("reauthorize.inflight", "1");
        java.util.function.Function<Values, Task> factory =
                ignored -> {
                    factories.incrementAndGet();
                    return (AsyncTask)
                            context ->
                                    calls.incrementAndGet() == 1
                                            ? pending
                                            : CompletableFuture.completedFuture(
                                                    TaskOutcome.result(Values.of("answer", 42)));
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                resumable ? (ResumableTaskFactory) factory::apply : factory);
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("reauthorize.inflight.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.attempt().ownerEpoch() > 0) {
                                authorizations.incrementAndGet();
                                entered.countDown();
                                release.await();
                                return allowed;
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .authorization(authorization)
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "sdk",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        reference.type(),
                                                                        "version",
                                                                        reference.version())),
                                                        "executionPolicy",
                                                        Map.of(
                                                                "retry",
                                                                Map.of(
                                                                        "maxAttempts",
                                                                        3,
                                                                        "retryOn",
                                                                        List.of("TRANSIENT"),
                                                                        "maxElapsedMillis",
                                                                        20000)))))));
        var job =
                MerakJob.of(
                                "reauthorize.inflight",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        task(
                                                                "reauthorize.inflight.planner",
                                                                () ->
                                                                        context -> {
                                                                            planners
                                                                                    .incrementAndGet();
                                                                            context
                                                                                    .requestGraphEvolution(
                                                                                            GraphEvolutionRequest
                                                                                                    .subgraph(
                                                                                                            "inflight",
                                                                                                            document,
                                                                                                            Values
                                                                                                                    .empty()));
                                                                        }))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(
                    () ->
                            run.index().snapshots().values().stream()
                                    .anyMatch(
                                            node ->
                                                    node.identity().nodeId().equals("sdk")
                                                            && node.state()
                                                                    == NodeState.ASYNC_WAIT));
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                var checkpoint = runtime.checkpoint(run);
                assertEquals(1, factories.get());
                assertEquals(1, calls.get());
                assertFalse(run.result().isDone());
                assertEquals(
                        "REAUTHORIZING",
                        CheckpointValues.text(
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                evolutionControl(checkpoint), "state")),
                                "phase"));
                release.countDown();
                var result = run.result().get(5, TimeUnit.SECONDS);
                assertEquals(allowed, result.isSucceed(), () -> String.valueOf(result.cause()));
                runtime.released();
                var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
                assertEquals(1, usage.proposedOperations());
                assertEquals(1, usage.appliedOperations());
                var node =
                        run.index().snapshots().values().stream()
                                .filter(value -> value.identity().nodeId().equals("sdk"))
                                .findFirst()
                                .orElseThrow();
                if (allowed) assertEquals(resumable ? 1 : 2, node.attemptsStarted());
            } finally {
                release.countDown();
            }
        }
        assertEquals(1, planners.get());
        assertEquals(1, authorizations.get());
        assertEquals(allowed ? 2 : 1, factories.get());
        assertEquals(allowed ? 2 : 1, calls.get());
    }

    @Test
    void failedHoldPreparationsKeepTheirValidationCostAcrossJdbcOwnersWithoutAnyGraphProposal()
            throws Exception {
        var calls = new AtomicInteger();
        var failures = new AtomicInteger();
        var limits =
                GraphEvolutionLimits.defaults().toBuilder()
                        .maxOperationsPerRun(1)
                        .maxValidationAttempts(3)
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .limits(limits)
                        .build();
        java.util.function.Consumer<MerakTaskContext> invalidPreparation =
                context -> {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            context.evolution()
                                                    .prepareEvolution(
                                                            new PrepareEvolutionRequest(
                                                                    0,
                                                                    Set.of("missing"),
                                                                    Duration.ofSeconds(1),
                                                                    null,
                                                                    false))
                                                    .toCompletableFuture()
                                                    .get(3, TimeUnit.SECONDS));
                    assertEquals(
                            GraphEvolutionException.Reason.INVALID_BOUNDARY,
                            assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                    .reason());
                    failures.incrementAndGet();
                };
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "first",
                                        List.of(),
                                        policy,
                                        task(
                                                "validation.first",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            invalidPreparation.accept(context);
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .evolvingNode(
                                        "second",
                                        List.of("first"),
                                        policy,
                                        task(
                                                "validation.second",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            invalidPreparation.accept(context);
                                                            invalidPreparation.accept(context);
                                                            var failure =
                                                                    assertThrows(
                                                                            ExecutionException
                                                                                    .class,
                                                                            () ->
                                                                                    context.evolution()
                                                                                            .prepareEvolution(
                                                                                                    new PrepareEvolutionRequest(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "missing"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            1),
                                                                                                            null,
                                                                                                            false))
                                                                                            .toCompletableFuture()
                                                                                            .get(
                                                                                                    3,
                                                                                                    TimeUnit
                                                                                                            .SECONDS));
                                                            assertEquals(
                                                                    GraphEvolutionException.Reason
                                                                            .LIMIT,
                                                                    assertInstanceOf(
                                                                                    GraphEvolutionException
                                                                                            .class,
                                                                                    failure
                                                                                            .getCause())
                                                                            .reason());
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .build());
        var job = MerakJob.of("validation.audit", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            assertEquals(5, CheckpointValues.number(checkpoint, "formatVersion"));
            assertEquals(
                    1,
                    run.submission()
                            .resources()
                            .evolutionUsageView()
                            .get()
                            .orElseThrow()
                            .validationAttempts());
            assertValidationAuditRejectsFalseSources(runtime, run, checkpoint);
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            eventually(() -> failures.get() == 3);
            waiting(run, 1);
            var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
            assertEquals(3, usage.validationAttempts());
            assertEquals(0, usage.proposedOperations());
            stored = persisted(run, runtime.checkpoint(run), 3);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
            assertEquals(3, usage.validationAttempts());
            assertEquals(0, usage.proposedOperations());
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(2, calls.get());
        assertEquals(3, failures.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preparationValidationAndAcceptedGraphCostsShareOneRestoredLedger(boolean stopping)
            throws Exception {
        var planners = new AtomicInteger();
        var children = new AtomicInteger();
        var reference = new TaskReference("validation.generated", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            children.incrementAndGet();
                                            context.requestEventWait(
                                                    request(Duration.ofSeconds(20)));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .allowStopping(stopping)
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.PATCH_SCOPE,
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "child",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        reference.type(),
                                                                        "version",
                                                                        reference.version())))))));
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "planner",
                                        List.of(),
                                        policy,
                                        task(
                                                "validation.mixed",
                                                () ->
                                                        context -> {
                                                            planners.incrementAndGet();
                                                            var preparation =
                                                                    stopping
                                                                            ? PrepareEvolutionRequest
                                                                                    .stopping(
                                                                                            0,
                                                                                            Set.of(
                                                                                                    "missing"),
                                                                                            Duration
                                                                                                    .ofSeconds(
                                                                                                            1))
                                                                            : new PrepareEvolutionRequest(
                                                                                    0,
                                                                                    Set.of(
                                                                                            "missing"),
                                                                                    Duration
                                                                                            .ofSeconds(
                                                                                                    1),
                                                                                    null,
                                                                                    false);
                                                            var failure =
                                                                    assertThrows(
                                                                            ExecutionException
                                                                                    .class,
                                                                            () ->
                                                                                    context.evolution()
                                                                                            .prepareEvolution(
                                                                                                    preparation)
                                                                                            .toCompletableFuture()
                                                                                            .get(
                                                                                                    3,
                                                                                                    TimeUnit
                                                                                                            .SECONDS));
                                                            assertEquals(
                                                                    GraphEvolutionException.Reason
                                                                            .INVALID_BOUNDARY,
                                                                    assertInstanceOf(
                                                                                    GraphEvolutionException
                                                                                            .class,
                                                                                    failure
                                                                                            .getCause())
                                                                            .reason());
                                                            context.requestGraphEvolution(
                                                                    GraphEvolutionRequest.subgraph(
                                                                            "after.validation",
                                                                            document,
                                                                            Values.empty()));
                                                        }))
                                .build());
        var job = MerakJob.of("validation.mixed", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            var ledger =
                    CheckpointValues.object(
                            CheckpointValues.get(
                                    CheckpointValues.object(
                                            CheckpointValues.get(checkpoint, "resources")),
                                    "evolution"));
            var audit =
                    CheckpointValues.object(
                            CheckpointValues.list(ledger, "validationSources").get(0));
            assertEquals(stopping ? "STOP" : "PREPARE", CheckpointValues.text(audit, "kind"));
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var usage = run.submission().resources().evolutionUsageView().get().orElseThrow();
            assertEquals(2, usage.validationAttempts());
            assertEquals(1, usage.proposedOperations());
            assertEquals(1, usage.appliedOperations());
            runtime.checkpoint(run);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, planners.get());
        assertEquals(1, children.get());
    }

    private static void assertValidationAuditRejectsFalseSources(
            Runtime runtime, Run run, Values image) {
        var resources = CheckpointValues.object(CheckpointValues.get(image, "resources"));
        var ledger = CheckpointValues.object(CheckpointValues.get(resources, "evolution"));
        var row =
                CheckpointValues.object(CheckpointValues.list(ledger, "validationSources").get(0));
        var source = CheckpointValues.object(CheckpointValues.get(row, "source"));
        var node = CheckpointValues.object(CheckpointValues.get(source, "node"));
        var invalidRows = new ArrayList<Values>();
        invalidRows.add(with(row, "source", with(source, "ownerEpoch", 1).asMap()));
        invalidRows.add(
                with(row, "source", with(source, "id", UUID.randomUUID().toString()).asMap()));
        invalidRows.add(
                with(row, "source", with(source, "createdRevision", Long.MAX_VALUE).asMap()));
        for (var entry :
                Map.<String, Object>of(
                                "runId",
                                UUID.randomUUID().toString(),
                                "nodeId",
                                "missing",
                                "generation",
                                1,
                                "iteration",
                                1,
                                "path",
                                "/missing/")
                        .entrySet())
            invalidRows.add(
                    with(
                            row,
                            "source",
                            with(
                                            source,
                                            "node",
                                            with(node, entry.getKey(), entry.getValue()).asMap())
                                    .asMap()));
        invalidRows.add(with(row, "topologyRevision", 1));
        invalidRows.add(with(row, "policyHash", "b".repeat(64)));
        invalidRows.add(with(row, "kind", "STOP"));
        var invalidLedgers =
                invalidRows.stream()
                        .map(value -> with(ledger, "validationSources", List.of(value.asMap())))
                        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        var downgraded = new LinkedHashMap<>(ledger.asMap());
        downgraded.remove("validationSources");
        downgraded.put("formatVersion", 1);
        invalidLedgers.add(Values.copyOf(downgraded));
        invalidLedgers.add(with(ledger, "validations", 0));
        invalidLedgers.add(with(ledger, "validationSources", List.of()));
        invalidLedgers.add(
                with(
                        with(ledger, "validations", 4),
                        "validationSources",
                        java.util.stream.LongStream.rangeClosed(1, 4)
                                .mapToObj(ordinal -> with(row, "ordinal", ordinal).asMap())
                                .toList()));
        var before = runtime.resources.snapshot(0);
        for (var invalid : invalidLedgers) {
            var bad =
                    with(image, "resources", with(resources, "evolution", invalid.asMap()).asMap());
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void releasingAHoldCannotResetItsTotalQuotaAcrossJdbcOwners(int quota) throws Exception {
        var calls = new AtomicInteger();
        var targets = new AtomicInteger();
        var lease = new AtomicReference<UUID>();
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .holdLimits(
                                new GraphEvolutionHoldLimits(1, quota, 1, Duration.ofSeconds(10)))
                        .build();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "first",
                                        List.of(),
                                        policy,
                                        task(
                                                "closed.hold.first",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            var prepared =
                                                                    context.evolution()
                                                                            .prepareEvolution(
                                                                                    new PrepareEvolutionRequest(
                                                                                            0,
                                                                                            Set.of(
                                                                                                    "target"),
                                                                                            Duration
                                                                                                    .ofSeconds(
                                                                                                            5),
                                                                                            null,
                                                                                            false))
                                                                            .toCompletableFuture()
                                                                            .get(
                                                                                    3,
                                                                                    TimeUnit
                                                                                            .SECONDS);
                                                            lease.set(prepared.leaseId());
                                                            assertTrue(
                                                                    context.evolution()
                                                                            .release(
                                                                                    prepared
                                                                                            .leaseId())
                                                                            .toCompletableFuture()
                                                                            .get(
                                                                                    3,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .evolvingNode(
                                        "second",
                                        List.of("first"),
                                        policy,
                                        task(
                                                "closed.hold.second",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            if (quota == 2) {
                                                                var next =
                                                                        context.evolution()
                                                                                .prepareEvolution(
                                                                                        new PrepareEvolutionRequest(
                                                                                                0,
                                                                                                Set
                                                                                                        .of(
                                                                                                                "target"),
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                5),
                                                                                                null,
                                                                                                false))
                                                                                .toCompletableFuture()
                                                                                .get(
                                                                                        3,
                                                                                        TimeUnit
                                                                                                .SECONDS);
                                                                assertNotEquals(
                                                                        lease.get(),
                                                                        next.leaseId());
                                                                assertTrue(
                                                                        context.evolution()
                                                                                .release(
                                                                                        next
                                                                                                .leaseId())
                                                                                .toCompletableFuture()
                                                                                .get(
                                                                                        3,
                                                                                        TimeUnit
                                                                                                .SECONDS));
                                                            }
                                                            var failure =
                                                                    assertThrows(
                                                                            ExecutionException
                                                                                    .class,
                                                                            () ->
                                                                                    context.evolution()
                                                                                            .prepareEvolution(
                                                                                                    new PrepareEvolutionRequest(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "target"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            5),
                                                                                                            null,
                                                                                                            false))
                                                                                            .toCompletableFuture()
                                                                                            .get(
                                                                                                    3,
                                                                                                    TimeUnit
                                                                                                            .SECONDS));
                                                            assertEquals(
                                                                    GraphEvolutionException.Reason
                                                                            .LIMIT,
                                                                    assertInstanceOf(
                                                                                    GraphEvolutionException
                                                                                            .class,
                                                                                    failure
                                                                                            .getCause())
                                                                            .reason());
                                                            assertFalse(
                                                                    context.evolution()
                                                                            .release(lease.get())
                                                                            .toCompletableFuture()
                                                                            .get(
                                                                                    3,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .node(
                                        "target",
                                        List.of("second"),
                                        task(
                                                "closed.hold.target",
                                                () -> context -> targets.incrementAndGet()))
                                .build());
        var job = MerakJob.of("closed.hold", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            assertTrue(run.index().topologySnapshots().get("/").holds().isEmpty());
            var checkpoint = runtime.checkpoint(run);
            assertClosedHoldRejectsCorruption(runtime, run, checkpoint);
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            eventually(() -> calls.get() == 2);
            waiting(run, 1);
            stored = persisted(run, runtime.checkpoint(run), 3);
            runtime.cancel(run);
            runtime.released();
            assertEquals(0, targets.get());
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(2, calls.get());
        assertEquals(1, targets.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"release", "claim", "expire"})
    void aReleasedOrExpiredEntryBarrierRestoresItsOriginalIssuanceWithoutCreatingANewBarrier(
            String mode) throws Exception {
        var calls = new AtomicInteger();
        var targets = new AtomicInteger();
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .holdLimits(new GraphEvolutionHoldLimits(1, 1, 1, Duration.ofSeconds(10)))
                        .build();
        var ttl = mode.equals("expire") ? Duration.ofMillis(100) : Duration.ofSeconds(5);
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "controller",
                                        List.of(),
                                        policy,
                                        task(
                                                "closed.barrier.controller",
                                                () ->
                                                        context -> {
                                                            calls.incrementAndGet();
                                                            if (mode.equals("expire"))
                                                                assertTimeoutPreemptively(
                                                                        Duration.ofSeconds(3),
                                                                        () -> {
                                                                            while (!context.evolution()
                                                                                    .snapshot()
                                                                                    .toCompletableFuture()
                                                                                    .get(
                                                                                            1,
                                                                                            TimeUnit
                                                                                                    .SECONDS)
                                                                                    .barriers()
                                                                                    .isEmpty())
                                                                                Thread.sleep(5);
                                                                        });
                                                            else {
                                                                var id =
                                                                        mode.equals("claim")
                                                                                ? context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .region(
                                                                                                                0,
                                                                                                                "future"))
                                                                                        .toCompletableFuture()
                                                                                        .get(
                                                                                                3,
                                                                                                TimeUnit
                                                                                                        .SECONDS)
                                                                                        .leaseId()
                                                                                : context.evolution()
                                                                                        .snapshot()
                                                                                        .toCompletableFuture()
                                                                                        .get(
                                                                                                3,
                                                                                                TimeUnit
                                                                                                        .SECONDS)
                                                                                        .barriers()
                                                                                        .get(
                                                                                                "future")
                                                                                        .leaseId();
                                                                assertTrue(
                                                                        context.evolution()
                                                                                .release(id)
                                                                                .toCompletableFuture()
                                                                                .get(
                                                                                        3,
                                                                                        TimeUnit
                                                                                                .SECONDS));
                                                            }
                                                            context.requestEventWait(
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    20)));
                                                        }))
                                .node(
                                        "target",
                                        List.of("controller"),
                                        task(
                                                "closed.barrier.target",
                                                () -> context -> targets.incrementAndGet()))
                                .evolutionRegion(
                                        new EvolutionRegion(
                                                "future", "controller", Set.of("target"), ttl))
                                .build());
        var job = MerakJob.of("closed.barrier", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 1);
            var checkpoint = runtime.checkpoint(run);
            assertClosedHoldRejectsCorruption(runtime, run, checkpoint);
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            waiting(run, 1);
            assertTrue(run.index().topologySnapshots().get("/").barriers().isEmpty());
            var checkpoint = runtime.checkpoint(run);
            var envelope = CheckpointValues.object(CheckpointValues.get(checkpoint, "evolution"));
            var history = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
            assertEquals(1, CheckpointValues.number(history, "issued"));
            var wait = run.waits().get(0);
            runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
            assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
            runtime.released();
        }
        assertEquals(1, calls.get());
        assertEquals(1, targets.get());
    }

    private static void assertClosedHoldRejectsCorruption(Runtime runtime, Run run, Values image) {
        var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var ledger = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
        var row = CheckpointValues.object(CheckpointValues.list(ledger, "issues").get(0));
        var invalidRows = new ArrayList<Values>();
        for (var entry :
                Map.<String, Object>of(
                                "admittedActive",
                                2,
                                "closedAt",
                                0,
                                "topologyRevision",
                                999,
                                "ttlNanos",
                                Duration.ofHours(1).toNanos())
                        .entrySet()) invalidRows.add(with(row, entry.getKey(), entry.getValue()));
        var controller = CheckpointValues.object(CheckpointValues.get(row, "controller"));
        invalidRows.add(with(row, "controller", with(controller, "generation", 1).asMap()));
        var members = CheckpointValues.object(CheckpointValues.get(row, "members"));
        var member = CheckpointValues.object(CheckpointValues.get(members, "target"));
        invalidRows.add(
                with(
                        row,
                        "members",
                        with(
                                        members,
                                        "target",
                                        with(member, "instanceId", UUID.randomUUID().toString())
                                                .asMap())
                                .asMap()));
        invalidRows.add(
                with(
                        row,
                        "members",
                        with(members, "target", with(member, "declarationIndex", 999).asMap())
                                .asMap()));
        var invalid =
                invalidRows.stream()
                        .map(
                                value ->
                                        with(
                                                image,
                                                "evolution",
                                                with(
                                                                envelope,
                                                                "holds",
                                                                with(
                                                                                ledger,
                                                                                "issues",
                                                                                List.of(
                                                                                        value
                                                                                                .asMap()))
                                                                        .asMap())
                                                        .asMap()))
                        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        var downgraded = new LinkedHashMap<>(envelope.asMap());
        downgraded.remove("holds");
        downgraded.put("formatVersion", 1);
        invalid.add(with(image, "evolution", downgraded));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(envelope, "holds", with(ledger, "issued", 2).asMap()).asMap()));
        var resources = CheckpointValues.object(CheckpointValues.get(image, "resources"));
        var budget = CheckpointValues.object(CheckpointValues.get(resources, "evolution"));
        invalid.add(
                with(
                        image,
                        "resources",
                        with(resources, "evolution", with(budget, "holdIssues", 2).asMap())
                                .asMap()));
        var before = runtime.resources.snapshot(0);
        for (var bad : invalid) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"explicit", "region", "claimed", "expired", "skipped", "ready"})
    void liveFutureHoldsRetainTheirDeadlineAndProtectPendingNodesAcrossTwoOwners(String mode)
            throws Exception {
        var planners = new AtomicInteger();
        var targets = new AtomicInteger();
        var original = new AtomicReference<UUID>();
        var expiry = new AtomicReference<Instant>();
        var ttl = mode.equals("expired") ? Duration.ofMillis(500) : Duration.ofSeconds(10);
        boolean explicit = mode.equals("explicit") || mode.equals("skipped"),
                barrier = mode.equals("region") || mode.equals("ready");
        var policy =
                GraphEvolutionPolicy.builder(new TaskRegistry(), "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                task(
                                        "live.hold.planner",
                                        () ->
                                                context -> {
                                                    planners.incrementAndGet();
                                                    if (explicit) {
                                                        var hold =
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                new PrepareEvolutionRequest(
                                                                                        0,
                                                                                        Set.of(
                                                                                                "target"),
                                                                                        ttl,
                                                                                        null,
                                                                                        false))
                                                                        .toCompletableFuture()
                                                                        .get(3, TimeUnit.SECONDS);
                                                        original.set(hold.leaseId());
                                                        expiry.set(hold.expiresAt());
                                                    } else if (mode.equals("claimed")) {
                                                        var hold =
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .region(
                                                                                                0,
                                                                                                "future"))
                                                                        .toCompletableFuture()
                                                                        .get(3, TimeUnit.SECONDS);
                                                        original.set(hold.leaseId());
                                                        expiry.set(hold.expiresAt());
                                                    } else {
                                                        var entryBarrier =
                                                                context.evolution()
                                                                        .snapshot()
                                                                        .toCompletableFuture()
                                                                        .get(3, TimeUnit.SECONDS)
                                                                        .barriers()
                                                                        .get("future");
                                                        original.set(entryBarrier.leaseId());
                                                        expiry.set(entryBarrier.expiresAt());
                                                    }
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
                                                }))
                        .controlledNode(
                                "gate",
                                List.of(),
                                mode.equals("skipped")
                                        ? NodeControls.branch(Map.of("go", "target"))
                                        : NodeControls.defaults(),
                                task(
                                        "live.hold.gate",
                                        () ->
                                                context -> {
                                                    if (mode.equals("skipped"))
                                                        context.selectBranches(Set.of());
                                                    context.requestEventWait(
                                                            request(Duration.ofSeconds(20)));
                                                }))
                        .node(
                                "target",
                                mode.equals("ready") ? List.of() : List.of("gate"),
                                task(
                                        "live.hold.target",
                                        () -> context -> targets.incrementAndGet()));
        if (!explicit)
            builder.evolutionRegion(
                    new EvolutionRegion("future", "planner", Set.of("target"), ttl));
        var job =
                MerakJob.of("live.hold", published(builder.build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            waiting(run, 2);
            var gate =
                    run.waits().stream()
                            .filter(value -> value.attempt().node().nodeId().equals("gate"))
                            .findFirst()
                            .orElseThrow();
            runtime.signal(run, gate.event(UUID.randomUUID(), Values.empty()));
            waiting(run, 1);
            assertEquals(0, targets.get());
            assertEquals(
                    mode.equals("ready") ? NodeState.READY : NodeState.PENDING,
                    run.index().snapshots().get("target").state());
            var checkpoint = runtime.checkpoint(run);
            if (!mode.equals("expired")) assertLiveHoldRejectsCorruption(runtime, run, checkpoint);
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        if (mode.equals("expired")) Thread.sleep(600);
        UUID previous = original.get();
        for (int turn = 0; turn < 2; turn++)
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                waiting(run, 1);
                if (mode.equals("expired")) eventually(() -> targets.get() == 1);
                else {
                    var topology = run.index().topologySnapshots().get("/");
                    var token =
                            barrier
                                    ? topology.barriers().get("future").leaseId()
                                    : topology.holds().keySet().iterator().next();
                    var deadline =
                            barrier
                                    ? topology.barriers().get("future").expiresAt()
                                    : topology.holds().get(token).expiresAt();
                    assertNotEquals(previous, token);
                    assertNotEquals(original.get(), token);
                    assertEquals(expiry.get(), deadline);
                    previous = token;
                    assertEquals(0, targets.get());
                }
                var checkpoint = runtime.checkpoint(run);
                assertEquals(
                        1,
                        EvolutionBudget.restore(
                                        CheckpointValues.object(
                                                CheckpointValues.get(
                                                        CheckpointValues.object(
                                                                CheckpointValues.get(
                                                                        checkpoint, "resources")),
                                                        "evolution")))
                                .holdIssues());
                if (turn == 0) {
                    stored = persisted(run, checkpoint, 3);
                    runtime.cancel(run);
                } else {
                    var wait = run.waits().get(0);
                    runtime.signal(run, wait.event(UUID.randomUUID(), Values.empty()));
                    assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                }
                runtime.released();
            }
        assertEquals(1, planners.get());
        assertEquals(mode.equals("skipped") ? 0 : 1, targets.get());
    }

    private static void assertLiveHoldRejectsCorruption(Runtime runtime, Run run, Values image) {
        var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var history = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
        var live = CheckpointValues.object(CheckpointValues.list(history, "active").get(0));
        var clock = CheckpointValues.object(CheckpointValues.get(live, "deadline"));
        var rows = new ArrayList<Values>();
        rows.add(with(live, "leaseId", UUID.randomUUID().toString()));
        rows.add(with(live, "issueId", UUID.randomUUID().toString()));
        rows.add(with(live, "topologyRevision", 1));
        rows.add(with(live, "expiresAt", Instant.now().plusSeconds(100).toString()));
        rows.add(with(live, "deadline", with(clock, "savedAt", Instant.EPOCH.toString()).asMap()));
        rows.add(
                with(
                        live,
                        "deadline",
                        with(clock, "remainingNanos", Duration.ofHours(1).toNanos()).asMap()));
        if (!CheckpointValues.list(live, "owner").isEmpty()) {
            var owner = CheckpointValues.object(CheckpointValues.list(live, "owner").get(0));
            rows.add(with(live, "owner", List.of(with(owner, "ownerEpoch", 1).asMap())));
            rows.add(
                    with(
                            live,
                            "owner",
                            List.of(with(owner, "id", UUID.randomUUID().toString()).asMap())));
            rows.add(with(live, "owner", List.of()));
        } else {
            var planner =
                    run.waits().stream()
                            .filter(value -> value.attempt().node().nodeId().equals("planner"))
                            .findFirst()
                            .orElseThrow();
            rows.add(with(live, "owner", List.of(CheckpointValues.attempt(planner.attempt()))));
        }
        var invalid =
                rows.stream()
                        .map(
                                row ->
                                        with(
                                                image,
                                                "evolution",
                                                with(
                                                                envelope,
                                                                "holds",
                                                                with(
                                                                                history,
                                                                                "active",
                                                                                List.of(
                                                                                        row
                                                                                                .asMap()))
                                                                        .asMap())
                                                        .asMap()))
                        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(envelope, "holds", with(history, "active", List.of()).asMap())
                                .asMap()));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(
                                        envelope,
                                        "holds",
                                        with(history, "active", List.of(live.asMap(), live.asMap()))
                                                .asMap())
                                .asMap()));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(envelope, "holds", with(history, "formatVersion", 1).asMap())
                                .asMap()));
        var scopes = CheckpointValues.list(image, "scopes");
        var root = CheckpointValues.object(scopes.get(0));
        var coordinator = CheckpointValues.object(CheckpointValues.get(root, "coordinator"));
        invalid.add(
                with(
                        image,
                        "scopes",
                        List.of(
                                with(
                                                root,
                                                "coordinator",
                                                with(
                                                                coordinator,
                                                                "held",
                                                                Map.of(
                                                                        "target",
                                                                        UUID.randomUUID()
                                                                                .toString()))
                                                        .asMap())
                                        .asMap())));
        var downgraded = new LinkedHashMap<>(coordinator.asMap());
        downgraded.remove("held");
        downgraded.put("formatVersion", 2);
        invalid.add(with(image, "scopes", List.of(with(root, "coordinator", downgraded).asMap())));
        var before = runtime.resources.snapshot(0);
        for (var bad : invalid) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aResumedTaskCanUseOnlyTheNewLiveTokenToRewriteItsHeldFuture(boolean stale)
            throws Exception {
        var calls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var prepared = new CompletableFuture<PreparedEvolution>();
        var pending = new CompletableFuture<TaskOutcome>();
        var replacement = new TaskReference("live.replace", "1");
        var planner = new TaskReference("live.resume", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> newCalls.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "future",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                replacement.version())))))
                        .build();
        ResumableTaskFactory factory =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    if (calls.incrementAndGet() == 1)
                                        return context.evolution()
                                                .prepareEvolution(
                                                        new PrepareEvolutionRequest(
                                                                0,
                                                                Set.of("future"),
                                                                Duration.ofSeconds(10),
                                                                null,
                                                                false))
                                                .thenCompose(
                                                        hold -> {
                                                            prepared.complete(hold);
                                                            return pending;
                                                        });
                                    return context.evolution()
                                            .snapshot()
                                            .thenApply(
                                                    snapshot ->
                                                            TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    GraphEvolutionRequest.patch(
                                                                                    "resume.patch",
                                                                                    stale
                                                                                            ? prepared
                                                                                                    .join()
                                                                                            : snapshot.holds()
                                                                                                    .values()
                                                                                                    .iterator()
                                                                                                    .next(),
                                                                                    patch)
                                                                            .withFailurePolicy(
                                                                                    GraphEvolutionRequest
                                                                                            .FailurePolicy
                                                                                            .RETURN_OUTCOME)));
                                };
        var binding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        planner,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                factory)
                        .bind(planner, Values.empty());
        var job =
                MerakJob.of(
                                "live.resume",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode("planner", List.of(), policy, binding)
                                                .node(
                                                        "future",
                                                        List.of("planner"),
                                                        task(
                                                                "live.old",
                                                                () ->
                                                                        context ->
                                                                                oldCalls
                                                                                        .incrementAndGet()))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            prepared.get(3, TimeUnit.SECONDS);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            pending.complete(TaskOutcome.empty());
            runtime.released();
        }
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            var receipt = GraphEvolutionResult.from(result.outputs().get("planner"));
            assertEquals(
                    stale
                            ? GraphEvolutionResult.Status.REJECTED
                            : GraphEvolutionResult.Status.COMPLETED,
                    receipt.status());
            if (stale)
                assertEquals(
                        Optional.of(GraphEvolutionException.Reason.HOLD_EXPIRED),
                        receipt.failureReason());
            runtime.released();
        }
        assertEquals(2, calls.get());
        assertEquals(stale ? 1 : 0, oldCalls.get());
        assertEquals(stale ? 0 : 1, newCalls.get());
    }

    @Test
    void aFrozenHeldPatchKeepsItsProposalIdentityWhileEachOwnerRebindsItsInternalToken()
            throws Exception {
        var planners = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var authorizations = new AtomicInteger();
        var gate = new AtomicReference<>(new CountDownLatch(1));
        var proposal = new AtomicReference<GraphEvolutionRequest>();
        var replacement = new TaskReference("live.frozen.replace", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> newCalls.incrementAndGet());
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("live.frozen.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_APPLY) {
                                authorizations.incrementAndGet();
                                gate.get().await();
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "future",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                replacement.version())))))
                        .build();
        var job =
                MerakJob.of(
                                "live.frozen",
                                published(
                                        ActorAgentGraph.builder()
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        task(
                                                                "live.frozen.planner",
                                                                () ->
                                                                        context -> {
                                                                            planners
                                                                                    .incrementAndGet();
                                                                            var hold =
                                                                                    context.evolution()
                                                                                            .prepareEvolution(
                                                                                                    new PrepareEvolutionRequest(
                                                                                                            0,
                                                                                                            Set
                                                                                                                    .of(
                                                                                                                            "future"),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            10),
                                                                                                            null,
                                                                                                            false))
                                                                                            .toCompletableFuture()
                                                                                            .get(
                                                                                                    3,
                                                                                                    TimeUnit
                                                                                                            .SECONDS);
                                                                            var request =
                                                                                    GraphEvolutionRequest
                                                                                            .patch(
                                                                                                    "frozen",
                                                                                                    hold,
                                                                                                    patch);
                                                                            proposal.set(request);
                                                                            context
                                                                                    .requestGraphEvolution(
                                                                                            request);
                                                                        }))
                                                .node(
                                                        "future",
                                                        List.of("planner"),
                                                        task(
                                                                "live.frozen.old",
                                                                () ->
                                                                        context ->
                                                                                oldCalls
                                                                                        .incrementAndGet()))
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(() -> authorizations.get() == 1);
            stored = persisted(run, runtime.checkpoint(run));
            runtime.cancel(run);
            runtime.released();
        }
        for (int turn = 0; turn < 2; turn++) {
            gate.set(new CountDownLatch(1));
            int expectedAuthorizations = turn + 2;
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                eventually(() -> authorizations.get() == expectedAuthorizations);
                var checkpoint = runtime.checkpoint(run);
                assertEquals(0, oldCalls.get());
                assertEquals(0, newCalls.get());
                assertEquals(
                        proposal.get().proposalHash(),
                        CheckpointValues.text(
                                CheckpointValues.object(
                                        CheckpointValues.list(
                                                        CheckpointValues.object(
                                                                CheckpointValues.get(
                                                                        CheckpointValues.object(
                                                                                CheckpointValues
                                                                                        .get(
                                                                                                checkpoint,
                                                                                                "evolution")),
                                                                        "operations")),
                                                        "operations")
                                                .get(0)),
                                "proposalHash"));
                if (turn == 0) {
                    stored = persisted(run, checkpoint, 3);
                    runtime.cancel(run);
                } else {
                    gate.get().countDown();
                    assertTrue(run.result().get(5, TimeUnit.SECONDS).isSucceed());
                }
                runtime.released();
            }
        }
        assertEquals(1, planners.get());
        assertEquals(0, oldCalls.get());
        assertEquals(1, newCalls.get());
        assertEquals(3, authorizations.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"read", "write", "revoked", "expired", "nested"})
    void confirmedSdkStopProofAndFrozenReplacementSurviveTwoJdbcTakeovers(String effect)
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancellation = new CountDownLatch(1);
        var sdk = new CompletableFuture<TaskOutcome>();
        var sdkControl = new AtomicReference<AsyncTaskControl>();
        var oldCalls = new AtomicInteger();
        var newCalls = new AtomicInteger();
        var planners = new AtomicInteger();
        var authorizationCalls = new AtomicInteger();
        var gate = new AtomicReference<>(new CountDownLatch(1));
        var original = new AtomicReference<PreparedEvolution>();
        var allowed = new AtomicBoolean(true);
        var ttl = effect.equals("expired") ? Duration.ofMillis(800) : Duration.ofSeconds(10);
        var old = new TaskReference("stop.saved.old", "1");
        var replacement = new TaskReference("stop.saved.new", "1");
        boolean write = effect.equals("write");
        var descriptor =
                new TaskDescriptor(
                        old,
                        ConfigurationSchema.anyObject(),
                        write ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                        write ? TaskDescriptor.Recovery.RECONCILE : TaskDescriptor.Recovery.NONE,
                        write
                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                : TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    oldCalls.incrementAndGet();
                                                    sdkControl.set(context.control());
                                                    context.onCancellation(cancellation::countDown);
                                                    entered.complete(null);
                                                    return sdk;
                                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> newCalls.incrementAndGet());
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("stop.saved.permission", "1"),
                        Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_APPLY) {
                                authorizationCalls.incrementAndGet();
                                gate.get().await();
                            }
                            return allowed.get();
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                replacement.version())))))
                        .build();
        var builder = ActorAgentGraph.builder();
        if (effect.equals("nested")) {
            var leaf =
                    ActorAgentGraph.builder()
                            .node("sdk", List.of(), tasks.bind(old, Values.empty()))
                            .build();
            var loop =
                    ActorAgentGraph.builder()
                            .loopNode(
                                    "round",
                                    List.of(),
                                    new LoopDefinition("rounds", leaf, LoopLimits.defaults()),
                                    task(
                                            "stop.saved.loop",
                                            () ->
                                                    context ->
                                                            context.requestLoop(
                                                                    new LoopRequest(
                                                                            "rounds",
                                                                            Values.empty(),
                                                                            java.util.Optional
                                                                                    .empty()))))
                            .build();
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            loop,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    task(
                            "stop.saved.parent",
                            () ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "items",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty()))))));
        } else builder.node("target", List.of(), tasks.bind(old, Values.empty()));
        var graph =
                published(
                        builder.evolvingNode(
                                        "planner",
                                        List.of(),
                                        policy,
                                        task(
                                                "stop.saved.planner",
                                                () ->
                                                        (AsyncTask)
                                                                context -> {
                                                                    planners.incrementAndGet();
                                                                    return entered.thenCompose(
                                                                                    ignored ->
                                                                                            context.evolution()
                                                                                                    .prepareEvolution(
                                                                                                            PrepareEvolutionRequest
                                                                                                                    .stopping(
                                                                                                                            0,
                                                                                                                            Set
                                                                                                                                    .of(
                                                                                                                                            "target"),
                                                                                                                            ttl)))
                                                                            .thenApply(
                                                                                    hold -> {
                                                                                        original
                                                                                                .set(
                                                                                                        hold);
                                                                                        return TaskOutcome
                                                                                                .evolving(
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        Values
                                                                                                                .empty(),
                                                                                                        GraphEvolutionRequest
                                                                                                                .patch(
                                                                                                                        "saved.stop",
                                                                                                                        hold,
                                                                                                                        patch));
                                                                                    });
                                                                }))
                                .build());
        var job = MerakJob.of("stop.saved", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            assertTrue(cancellation.await(5, TimeUnit.SECONDS));
            var failure = assertThrows(ExecutionException.class, () -> runtime.checkpoint(run));
            assertInstanceOf(InvalidCheckpointException.class, failure.getCause());
            sdk.cancel(true);
            assertNull(original.get());
            assertEquals(0, newCalls.get());
            assertInstanceOf(
                    InvalidCheckpointException.class,
                    assertThrows(ExecutionException.class, () -> runtime.checkpoint(run))
                            .getCause());
            assertTrue(sdkControl.get().acknowledgeCancellation());
            eventually(() -> authorizationCalls.get() == 1);
            var checkpoint = runtime.checkpoint(run);
            assertConfirmedStopRejectsCorruption(runtime, run, checkpoint);
            stored = persisted(run, checkpoint);
            runtime.cancel(run);
            runtime.released();
        }
        if (effect.equals("expired")) {
            Thread.sleep(900);
            gate.get().countDown();
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                var result = run.result().get(5, TimeUnit.SECONDS);
                assertTrue(result.isFailed());
                assertEquals(0, newCalls.get());
                assertEquals(1, oldCalls.get());
                assertEquals(0, run.index().topologySnapshots().get("/").revision());
                runtime.released();
            }
            return;
        }
        UUID previous = original.get().leaseId();
        for (int turn = 0; turn < 2; turn++) {
            gate.set(new CountDownLatch(1));
            int expectedCalls = turn + 2;
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                eventually(() -> authorizationCalls.get() == expectedCalls);
                var hold =
                        run.index().topologySnapshots().get("/").holds().values().iterator().next();
                assertEquals(PreparedEvolution.StopPhase.CONFIRMED, hold.stopPhase());
                assertEquals(original.get().expiresAt(), hold.expiresAt());
                assertNotEquals(previous, hold.leaseId());
                previous = hold.leaseId();
                assertEquals(original.get().stoppedAttempts(), hold.stoppedAttempts());
                assertEquals(NodeState.CANCELLED, hold.members().get("target").node().state());
                assertEquals(1, oldCalls.get());
                assertEquals(0, newCalls.get());
                var checkpoint = runtime.checkpoint(run);
                assertEquals(
                        10,
                        CheckpointValues.number(
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                checkpoint, "evolution")),
                                                "holds")),
                                "formatVersion"));
                if (turn == 0) {
                    stored = persisted(run, checkpoint, 3);
                    runtime.cancel(run);
                } else {
                    if (effect.equals("revoked")) allowed.set(false);
                    gate.get().countDown();
                    var result = run.result().get(5, TimeUnit.SECONDS);
                    if (effect.equals("revoked")) {
                        assertTrue(result.isFailed());
                        assertEquals(0, run.index().topologySnapshots().get("/").revision());
                    } else assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                }
                runtime.released();
            }
        }
        assertEquals(1, planners.get());
        assertEquals(1, oldCalls.get());
        assertEquals(effect.equals("revoked") ? 0 : 1, newCalls.get());
    }

    private static void assertConfirmedStopRejectsCorruption(
            Runtime runtime, Run run, Values image) {
        var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var holds = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
        var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
        var proofs = CheckpointValues.list(live, "stopProofs");
        var proof =
                proofs.stream()
                        .map(CheckpointValues::object)
                        .filter(
                                value ->
                                        !CheckpointValues.list(
                                                        CheckpointValues.object(
                                                                CheckpointValues.get(
                                                                        value, "confirmation")),
                                                        "operations")
                                                .isEmpty())
                        .findFirst()
                        .orElseThrow();
        var confirmation = CheckpointValues.object(CheckpointValues.get(proof, "confirmation"));
        var attempt = CheckpointValues.object(CheckpointValues.get(proof, "attempt"));
        var rows = new ArrayList<Values>();
        rows.add(with(live, "stopProofs", List.of()));
        rows.add(with(live, "stopPhase", "NONE"));
        rows.add(with(live, "stopPhase", "STOPPING"));
        rows.add(with(live, "stopProofs", List.of(proof.asMap(), proof.asMap())));
        rows.add(
                with(
                        live,
                        "stopProofs",
                        proofs.stream()
                                .filter(value -> !CheckpointValues.object(value).equals(proof))
                                .toList()));
        rows.add(
                with(
                        live,
                        "stopProofs",
                        List.of(
                                with(
                                                proof,
                                                "attempt",
                                                with(attempt, "id", UUID.randomUUID().toString())
                                                        .asMap())
                                        .asMap())));
        for (var entry :
                Map.<String, Object>of(
                                "ended",
                                false,
                                "actorStopped",
                                false,
                                "workers",
                                1,
                                "unprovenWrites",
                                1,
                                "completedWrite",
                                true)
                        .entrySet())
            rows.add(
                    with(
                            live,
                            "stopProofs",
                            List.of(
                                    with(
                                                    proof,
                                                    "confirmation",
                                                    with(
                                                                    confirmation,
                                                                    entry.getKey(),
                                                                    entry.getValue())
                                                            .asMap())
                                            .asMap())));
        rows.add(
                with(live, "stopProofs", List.of(with(proof, "dispatchState", "REVOKED").asMap())));
        for (var entry :
                Map.<String, Object>of(
                                "ownerEpoch", 100, "createdRevision", Long.MAX_VALUE, "number", 2)
                        .entrySet())
            rows.add(
                    with(
                            live,
                            "stopProofs",
                            List.of(
                                    with(
                                                    proof,
                                                    "attempt",
                                                    with(attempt, entry.getKey(), entry.getValue())
                                                            .asMap())
                                            .asMap())));
        var operation =
                CheckpointValues.object(CheckpointValues.list(confirmation, "operations").get(0));
        rows.add(
                with(
                        live,
                        "stopProofs",
                        List.of(
                                with(
                                                proof,
                                                "confirmation",
                                                with(
                                                                confirmation,
                                                                "operations",
                                                                List.of(
                                                                        with(
                                                                                        operation,
                                                                                        "completed",
                                                                                        false)
                                                                                .asMap()))
                                                        .asMap())
                                        .asMap())));
        if (CheckpointValues.flag(operation, "write"))
            rows.add(
                    with(
                            live,
                            "stopProofs",
                            List.of(
                                    with(
                                                    proof,
                                                    "confirmation",
                                                    with(
                                                                    confirmation,
                                                                    "operations",
                                                                    List.of(
                                                                            with(
                                                                                            operation,
                                                                                            "cancellationAcknowledged",
                                                                                            false)
                                                                                    .asMap()))
                                                            .asMap())
                                            .asMap())));
        var invalid =
                rows.stream()
                        .map(
                                row ->
                                        with(
                                                image,
                                                "evolution",
                                                with(
                                                                envelope,
                                                                "holds",
                                                                with(
                                                                                holds,
                                                                                "active",
                                                                                List.of(
                                                                                        row
                                                                                                .asMap()))
                                                                        .asMap())
                                                        .asMap()))
                        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(envelope, "holds", with(holds, "formatVersion", 2).asMap()).asMap()));
        var before = runtime.resources.snapshot(0);
        for (var bad : invalid) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"read_start", "write_start", "sync_write"})
    void executionStopRetainsTheOriginalBlockedWorkerAcrossTwoTakeovers(String scenario)
            throws Exception {
        boolean write = !scenario.equals("read_start"), synchronous = scenario.equals("sync_write");
        var entered = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var original = new AtomicReference<AttemptIdentity>();
        var calls = new AtomicInteger();
        var replacements = new AtomicInteger();
        var queries = new CopyOnWriteArrayList<CompletableFuture<StopRecoveryStatus>>();
        var receipts = new AtomicInteger();
        var old = new TaskReference("execution.original", "1");
        var replacement = new TaskReference("execution.replacement", "1");
        ExecutionStopRecoveryTaskFactory factory =
                new ExecutionStopRecoveryTaskFactory() {
                    private void block() {
                        try {
                            while (release.getCount() != 0)
                                try {
                                    release.await();
                                } catch (InterruptedException ignored) {
                                }
                        } finally {
                            exited.countDown();
                        }
                    }

                    @Override
                    public Task apply(Values configuration) {
                        if (synchronous)
                            return context -> {
                                calls.incrementAndGet();
                                original.set(context.attemptIdentity().orElseThrow());
                                context.state()
                                        .compareAndSet(
                                                "execution.intent",
                                                0,
                                                Values.of(
                                                        "attempt", original.get().id().toString()))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS);
                                entered.complete(null);
                                block();
                            };
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    original.set(context.attemptIdentity());
                                    context.onCancellation(
                                            () -> {
                                                context.control().acknowledgeCancellation();
                                                cancelled.countDown();
                                            });
                                    context.state()
                                            .compareAndSet(
                                                    "execution.intent",
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            original.get().id().toString()))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS);
                                    entered.complete(null);
                                    block();
                                    return CompletableFuture.completedFuture(TaskOutcome.empty());
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(original.get(), request.attempt());
                        assertTrue(request.execution().isPresent());
                        assertEquals(1, request.execution().orElseThrow().workers());
                        assertFalse(request.execution().orElseThrow().hasExited());
                        assertEquals(
                                original.get().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("execution.intent")
                                        .data()
                                        .require("attempt", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        validateStopRecovery(configuration, context.request());
                        context.onCancellation(context::acknowledgeCancellation);
                        var reply = new CompletableFuture<StopRecoveryStatus>();
                        queries.add(reply);
                        return reply;
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory)
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                "1")))))
                        .build();
        var plannerContexts = new CopyOnWriteArrayList<AsyncTaskContext>();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    plannerContexts.add(context);
                                    return entered.thenCompose(
                                                    value ->
                                                            context.evolution()
                                                                    .prepareEvolution(
                                                                            PrepareEvolutionRequest
                                                                                    .stopping(
                                                                                            0,
                                                                                            Set.of(
                                                                                                    "target"),
                                                                                            Duration
                                                                                                    .ofSeconds(
                                                                                                            20))))
                                            .thenApply(
                                                    hold -> {
                                                        receipts.incrementAndGet();
                                                        return TaskOutcome.evolving(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                GraphEvolutionRequest.patch(
                                                                        "execution.patch",
                                                                        hold,
                                                                        patch));
                                                    });
                                };
        var plannerRef = new TaskReference("execution.planner", "1");
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var job =
                MerakJob.of(
                                "execution.stop",
                                published(
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "target",
                                                        List.of(),
                                                        tasks.bind(old, Values.empty()))
                                                .evolvingNode(
                                                        "planner",
                                                        List.of(),
                                                        policy,
                                                        plannerBinding)
                                                .build()))
                        .withTimeout(Duration.ofSeconds(25));
        try (var first = new Runtime()) {
            try {
                var run = first.submit(job);
                entered.get(5, TimeUnit.SECONDS);
                eventually(
                        () ->
                                run.index().events().events().stream()
                                        .anyMatch(
                                                event ->
                                                        event.taskEvent()
                                                                .map(
                                                                        value ->
                                                                                value.type()
                                                                                        .equals(
                                                                                                "STOP_REQUESTED"))
                                                                .orElse(false)));
                if (!synchronous) assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                assertEquals(1, exited.getCount());
                assertEquals(0, receipts.get());
                assertEquals(1, first.workers.getActiveCount());
                var image = first.checkpoint(run);
                var effect =
                        AttemptEffectCheckpoint.decode(
                                        CheckpointValues.object(
                                                CheckpointValues.get(image, "effectHistory")),
                                        CONFIG.maxAttemptsPerRun())
                                .entries()
                                .get(original.get());
                assertNotNull(effect);
                assertFalse(effect.confirmed());
                assertEquals(1, CheckpointValues.number(effect.local(), "workers"));
                assertTrue(effect.recoveryView().isPresent());
                StopRecoveryTaskFactory legacy =
                        new StopRecoveryTaskFactory() {
                            @Override
                            public Task apply(Values configuration) {
                                throw new AssertionError("Preflight created a task");
                            }

                            @Override
                            public void validateStopRecovery(
                                    Values configuration, StopRecoveryRequest request) {
                                throw new AssertionError(
                                        "Preflight accepted a downgraded contract");
                            }

                            @Override
                            public CompletionStage<StopRecoveryStatus> recoverStop(
                                    Values configuration, StopRecoveryContext context) {
                                throw new AssertionError("Preflight queried an SDK");
                            }
                        };
                var legacyBinding =
                        new TaskRegistry()
                                .registerVersion(
                                        tasks.bind(old, Values.empty()).descriptor(), legacy)
                                .bind(old, Values.empty());
                var previous = job.graph().nodes().get("target");
                var downgraded =
                        new ActorAgentGraph.Node(
                                previous.id(),
                                previous.dependencies(),
                                List.of(legacyBinding),
                                previous.bindings(),
                                previous.executionPolicy(),
                                previous.controls(),
                                previous.fanOuts(),
                                previous.loops(),
                                previous.evolutionPolicy());
                var incompatible =
                        MerakJob.of(
                                        job.name(),
                                        published(
                                                job.graph()
                                                        .withNodes(
                                                                List.of(
                                                                        downgraded,
                                                                        job.graph()
                                                                                .nodes()
                                                                                .get("planner")))))
                                .withTimeout(job.timeout());
                assertEquals(job.graphReference(), incompatible.graphReference());
                var before = first.resources.snapshot(0);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        first.fresh(run.submission().id(), incompatible),
                                        image,
                                        2,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, first.resources.snapshot(0));
                var stored = persisted(run, image);
                first.cancel(run);
                assertEquals(1, exited.getCount());
                for (int turn = 0; turn < 2; turn++)
                    try (var runtime = new Runtime()) {
                        var restored =
                                runtime.restore(
                                        job,
                                        stored.runId(),
                                        stored.checkpoint(),
                                        stored.ownerEpoch());
                        int expected = turn + 1;
                        eventually(() -> queries.size() == expected);
                        assertEquals(0, receipts.get());
                        assertEquals(0, replacements.get());
                        assertEquals(1, calls.get());
                        assertEquals(1, first.workers.getActiveCount());
                        if (turn == 0) {
                            long epoch = stored.ownerEpoch();
                            eventually(
                                    () ->
                                            plannerContexts.stream()
                                                    .anyMatch(
                                                            context ->
                                                                    context.attemptIdentity()
                                                                                    .ownerEpoch()
                                                                            == epoch));
                            var current =
                                    plannerContexts.stream()
                                            .filter(
                                                    context ->
                                                            context.attemptIdentity().ownerEpoch()
                                                                    == epoch)
                                            .findFirst()
                                            .orElseThrow();
                            assertTrue(
                                    current.state()
                                            .compareAndSet(
                                                    "execution.intent",
                                                    1,
                                                    Values.of("attempt", "new.owner.metadata"))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS)
                                            .applied());
                            stored = persisted(restored, runtime.checkpoint(restored), 3);
                            runtime.cancel(restored);
                        } else {
                            queries.get(0).complete(StopRecoveryStatus.EFFECT_OBSERVED);
                            assertEquals(0, receipts.get());
                            queries.get(1).complete(StopRecoveryStatus.PENDING);
                            eventually(() -> queries.size() == 3);
                            assertEquals(0, receipts.get());
                            assertEquals(1, exited.getCount());
                            release.countDown();
                            assertTrue(exited.await(5, TimeUnit.SECONDS));
                            eventually(() -> first.workers.getActiveCount() == 0);
                            queries.get(2).complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                            var result = restored.result().get(5, TimeUnit.SECONDS);
                            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                            assertEquals(1, receipts.get());
                            assertEquals(1, replacements.get());
                            runtime.released();
                        }
                    }
                assertEquals(1, calls.get());
                first.released();
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "read",
                "write",
                "pending",
                "unknown",
                "effect",
                "expired",
                "cancel",
                "nested",
                "budget",
                "resolved"
            })
    void stoppingSdkIntentIsReconciledAcrossTwoOwnersWithoutReexecutingTheOriginalTask(
            String scenario) throws Exception {
        boolean write = scenario.equals("write"), nested = scenario.equals("nested");
        var ttl = scenario.equals("expired") ? Duration.ofSeconds(2) : Duration.ofSeconds(15);
        var entered = new CompletableFuture<Void>();
        var cancelled = new CountDownLatch(1);
        var sdk = new CompletableFuture<TaskOutcome>();
        var originalControl = new AtomicReference<AsyncTaskControl>();
        var normalCalls = new AtomicInteger();
        var planners = new AtomicInteger();
        var replacements = new AtomicInteger();
        var recoveries = new AtomicInteger();
        var validations = new AtomicInteger();
        var response = new AtomicReference<>(new CompletableFuture<StopRecoveryStatus>());
        var authorizationCalls = new AtomicInteger();
        var authorized = new CountDownLatch(1);
        var queryCancelled = new CountDownLatch(1);
        var old = new TaskReference("pending.sdk", "1");
        var replacement = new TaskReference("pending.replacement", "1");
        var descriptor =
                new TaskDescriptor(
                        old,
                        ConfigurationSchema.anyObject(),
                        write ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.RECONCILE,
                        write
                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                : TaskDescriptor.StopContract.NONE);
        StopRecoveryTaskFactory sdkFactory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    normalCalls.incrementAndGet();
                                    originalControl.set(context.control());
                                    context.onCancellation(cancelled::countDown);
                                    return context.state()
                                            .compareAndSet(
                                                    "pending.intent",
                                                    0,
                                                    Values.of(
                                                            "attemptId",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .thenCompose(
                                                    state -> {
                                                        entered.complete(null);
                                                        return sdk;
                                                    });
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        validations.incrementAndGet();
                        var state = request.checkpoint().taskStates().get("pending.intent");
                        if (state == null
                                || state.revision() != 1
                                || !state.data()
                                        .require("attemptId", String.class)
                                        .equals(request.attempt().id().toString()))
                            throw new IllegalArgumentException("Missing exact SDK intent");
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        recoveries.incrementAndGet();
                        assertEquals(
                                originalControl.get().attemptIdentity(),
                                context.request().attempt());
                        assertTrue(
                                context.request().ownerEpoch()
                                        > context.request().attempt().ownerEpoch());
                        context.onCancellation(
                                () -> {
                                    context.acknowledgeCancellation();
                                    queryCancelled.countDown();
                                });
                        return response.get();
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(descriptor, sdkFactory)
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var limits =
                scenario.equals("budget")
                        ? GraphEvolutionLimits.defaults().toBuilder()
                                .maxOperationsPerRun(1)
                                .maxValidationAttempts(2)
                                .build()
                        : GraphEvolutionLimits.defaults();
        var policyBuilder =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .limits(limits)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (scenario.equals("resolved"))
            policyBuilder.authorization(
                    new GraphEvolutionAuthorization(
                            new TaskReference("pending.authorization", "1"),
                            Duration.ofSeconds(10),
                            Optional.empty(),
                            request -> {
                                if (request.stage()
                                        == GraphEvolutionAuthorization.Stage.BEFORE_APPLY) {
                                    authorizationCalls.incrementAndGet();
                                    authorized.await();
                                }
                                return true;
                            }));
        var policy = policyBuilder.build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                replacement.version())))))
                        .build();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    planners.incrementAndGet();
                                    return entered.thenCompose(
                                                    value ->
                                                            context.evolution()
                                                                    .prepareEvolution(
                                                                            PrepareEvolutionRequest
                                                                                    .stopping(
                                                                                            0,
                                                                                            Set.of(
                                                                                                    "target"),
                                                                                            ttl)))
                                            .thenApply(
                                                    hold ->
                                                            TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    GraphEvolutionRequest.patch(
                                                                            "pending.patch",
                                                                            hold,
                                                                            patch)));
                                };
        var plannerRef = new TaskReference("pending.planner", "1");
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var builder = ActorAgentGraph.builder();
        if (nested) {
            var leaf =
                    ActorAgentGraph.builder()
                            .node("sdk", List.of(), tasks.bind(old, Values.empty()))
                            .build();
            var loop =
                    ActorAgentGraph.builder()
                            .loopNode(
                                    "round",
                                    List.of(),
                                    new LoopDefinition("rounds", leaf, LoopLimits.defaults()),
                                    task(
                                            "pending.loop",
                                            () ->
                                                    context ->
                                                            context.requestLoop(
                                                                    new LoopRequest(
                                                                            "rounds",
                                                                            Values.empty(),
                                                                            java.util.Optional
                                                                                    .empty()))))
                            .build();
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            loop,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    task(
                            "pending.parent",
                            () ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "items",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty()))))));
        } else builder.node("target", List.of(), tasks.bind(old, Values.empty()));
        var graph =
                published(
                        builder.evolvingNode("planner", List.of(), policy, plannerBinding).build());
        var job = MerakJob.of("pending.sdk", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        Instant expires;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            Values image = null;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (image == null)
                try {
                    image = runtime.checkpoint(run);
                } catch (ExecutionException notQuiescent) {
                    assertInstanceOf(InvalidCheckpointException.class, notQuiescent.getCause());
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            var hold = run.index().topologySnapshots().get("/").holds().values().iterator().next();
            assertEquals(PreparedEvolution.StopPhase.STOPPING, hold.stopPhase());
            expires = hold.expiresAt();
            assertEquals(0, recoveries.get());
            assertEquals(0, replacements.get());
            var before = runtime.resources.snapshot(0);
            var bad = new LinkedHashMap<>(image.asMap());
            bad.remove("taskStates");
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), job),
                                    Values.copyOf(bad),
                                    2,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
            assertPendingStopRejectsCorruption(runtime, run, image);
            if (!nested) {
                var absent =
                        new TaskRegistry()
                                .registerVersion(
                                        descriptor,
                                        ignored -> {
                                            throw new AssertionError(
                                                    "Preflight invoked the original task factory");
                                        })
                                .bind(old, Values.empty());
                var target = graph.nodes().get("target");
                var missing =
                        new ActorAgentGraph.Node(
                                target.id(),
                                target.dependencies(),
                                List.of(absent),
                                target.bindings(),
                                target.executionPolicy(),
                                target.controls(),
                                target.fanOuts(),
                                target.loops(),
                                target.evolutionPolicy());
                var incompatible =
                        MerakJob.of(
                                        job.name(),
                                        published(
                                                graph.withNodes(
                                                        List.of(
                                                                missing,
                                                                graph.nodes().get("planner")))))
                                .withTimeout(job.timeout());
                assertEquals(job.graphReference(), incompatible.graphReference());
                var captured = image;
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(run.submission().id(), incompatible),
                                        captured,
                                        2,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, runtime.resources.snapshot(0));
            }
            stored = persisted(run, image);
            runtime.cancel(run);
            assertTrue(originalControl.get().acknowledgeCancellation());
            sdk.complete(TaskOutcome.empty());
            runtime.released();
        }
        UUID previous = null;
        for (int turn = 0; turn < 2; turn++) {
            response.set(new CompletableFuture<>());
            int expectedRecoveries = turn + 1;
            if (turn == 1 && scenario.equals("budget")) {
                try (var runtime = new Runtime()) {
                    var run =
                            runtime.restore(
                                    job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                    var result = run.result().get(5, TimeUnit.SECONDS);
                    assertTrue(result.isFailed());
                    assertEquals(
                            GraphEvolutionException.Reason.LIMIT,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                    assertEquals(1, recoveries.get());
                    assertEquals(0, replacements.get());
                    runtime.released();
                }
                return;
            }
            if (turn == 1 && scenario.equals("expired")) {
                Thread.sleep(2100);
                try (var runtime = new Runtime()) {
                    var run =
                            runtime.restore(
                                    job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                    assertTrue(run.result().get(5, TimeUnit.SECONDS).isFailed());
                    assertEquals(1, recoveries.get());
                    assertEquals(0, replacements.get());
                    runtime.released();
                }
                return;
            }
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                eventually(
                        () ->
                                recoveries.get() == expectedRecoveries
                                        && planners.get() == expectedRecoveries + 1);
                var hold =
                        run.index().topologySnapshots().get("/").holds().values().iterator().next();
                assertEquals(PreparedEvolution.StopPhase.STOPPING, hold.stopPhase());
                assertEquals(expires, hold.expiresAt());
                assertNotEquals(previous, hold.leaseId());
                previous = hold.leaseId();
                assertEquals(1, normalCalls.get());
                assertEquals(0, replacements.get());
                assertEquals(
                        1,
                        runtime.resources
                                .operations()
                                .snapshot()
                                .inFlightByCategory()
                                .get("stopRecovery"));
                assertEquals(
                        originalControl.get().attemptIdentity(),
                        run.index()
                                .snapshots()
                                .get(
                                        IndexCheckpoint.key(
                                                originalControl.get().attemptIdentity().node()))
                                .latestAttempt()
                                .orElseThrow()
                                .identity());
                var image = runtime.checkpoint(run);
                assertEquals(
                        1,
                        EvolutionBudget.restore(
                                        CheckpointValues.object(
                                                CheckpointValues.get(
                                                        CheckpointValues.object(
                                                                CheckpointValues.get(
                                                                        image, "resources")),
                                                        "evolution")))
                                .holdIssues());
                if (turn == 0) {
                    stored = persisted(run, image, 3);
                    runtime.cancel(run);
                    assertTrue(queryCancelled.await(5, TimeUnit.SECONDS));
                } else if (scenario.equals("cancel")) {
                    runtime.cancel(run);
                    response.get().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                    assertEquals(0, replacements.get());
                } else {
                    if (scenario.equals("pending")) {
                        var first = response.getAndSet(new CompletableFuture<>());
                        first.complete(StopRecoveryStatus.PENDING);
                        eventually(() -> recoveries.get() == 3);
                        assertEquals(0, replacements.get());
                    }
                    response.get()
                            .complete(
                                    scenario.equals("unknown")
                                            ? StopRecoveryStatus.UNKNOWN
                                            : scenario.equals("effect")
                                                    ? StopRecoveryStatus.EFFECT_OBSERVED
                                                    : StopRecoveryStatus.STOPPED_NO_EFFECT);
                    if (scenario.equals("resolved")) {
                        eventually(() -> authorizationCalls.get() == 1);
                        var confirmed = runtime.checkpoint(run);
                        var live =
                                CheckpointValues.object(
                                        CheckpointValues.list(
                                                        CheckpointValues.object(
                                                                CheckpointValues.get(
                                                                        CheckpointValues.object(
                                                                                CheckpointValues
                                                                                        .get(
                                                                                                confirmed,
                                                                                                "evolution")),
                                                                        "holds")),
                                                        "active")
                                                .get(0));
                        assertEquals("CONFIRMED", CheckpointValues.text(live, "stopPhase"));
                        assertTrue(CheckpointValues.list(live, "stopPending").isEmpty());
                        var proof =
                                CheckpointValues.object(
                                        CheckpointValues.list(live, "stopProofs").get(0));
                        assertTrue(
                                StopRecoveryCheckpoint.recovered(
                                        CheckpointValues.object(
                                                CheckpointValues.get(proof, "confirmation"))));
                        var finalStored = persisted(run, confirmed, 5);
                        runtime.cancel(run);
                        runtime.released();
                        try (var finalRuntime = new Runtime()) {
                            var restored =
                                    finalRuntime.restore(
                                            job,
                                            finalStored.runId(),
                                            finalStored.checkpoint(),
                                            finalStored.ownerEpoch());
                            eventually(() -> authorizationCalls.get() == 2);
                            assertEquals(2, recoveries.get());
                            assertEquals(3, planners.get());
                            assertEquals(0, replacements.get());
                            authorized.countDown();
                            var result = restored.result().get(6, TimeUnit.SECONDS);
                            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                            finalRuntime.released();
                        }
                        assertEquals(1, normalCalls.get());
                        assertEquals(1, replacements.get());
                        return;
                    }
                    var result = run.result().get(6, TimeUnit.SECONDS);
                    if (scenario.equals("unknown") || scenario.equals("effect")) {
                        assertTrue(result.isFailed());
                        assertEquals(
                                scenario.equals("effect")
                                        ? GraphEvolutionException.Reason.STOP_UNSUPPORTED
                                        : GraphEvolutionException.Reason.STOP_NOT_CONFIRMED,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                        assertEquals(0, run.index().topologySnapshots().get("/").revision());
                    } else assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                }
                runtime.released();
            }
        }
        assertEquals(1, normalCalls.get());
        assertEquals(
                Set.of("unknown", "effect", "cancel").contains(scenario) ? 0 : 1,
                replacements.get());
        assertEquals(3, planners.get());
        assertEquals(scenario.equals("pending") ? 3 : 2, recoveries.get());
        assertTrue(validations.get() >= 3);
        sdk.complete(TaskOutcome.empty());
    }

    private static void assertPendingStopRejectsCorruption(Runtime runtime, Run run, Values image) {
        assertHistoricalViewsRejectCorruption(runtime, run, image);
        var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var holds = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
        var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
        var target = CheckpointValues.object(CheckpointValues.list(live, "stopPending").get(0));
        var local = CheckpointValues.object(CheckpointValues.get(target, "local"));
        var binding = CheckpointValues.object(CheckpointValues.list(target, "bindings").get(0));
        var targets = new ArrayList<Values>();
        targets.add(with(target, "bindings", List.of()));
        targets.add(with(target, "local", with(local, "workers", 1).asMap()));
        targets.add(
                with(
                        target,
                        "bindings",
                        List.of(with(binding, "configurationHash", "b".repeat(64)).asMap())));
        targets.add(with(target, "bindings", List.of(with(binding, "pipelineIndex", 9).asMap())));
        targets.add(
                with(
                        target,
                        "bindings",
                        List.of(
                                with(binding, "task", Map.of("type", "pending.sdk", "version", "2"))
                                        .asMap())));
        var liveRows = new ArrayList<Values>();
        for (var row : targets) liveRows.add(with(live, "stopPending", List.of(row.asMap())));
        liveRows.add(with(live, "stopPending", List.of()));
        liveRows.add(with(live, "stopPending", List.of(target.asMap(), target.asMap())));
        var invalid =
                liveRows.stream()
                        .map(
                                row ->
                                        with(
                                                image,
                                                "evolution",
                                                with(
                                                                envelope,
                                                                "holds",
                                                                with(
                                                                                holds,
                                                                                "active",
                                                                                List.of(
                                                                                        row
                                                                                                .asMap()))
                                                                        .asMap())
                                                        .asMap()))
                        .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(envelope, "holds", with(holds, "formatVersion", 3).asMap()).asMap()));
        var scopes = CheckpointValues.list(image, "scopes");
        var root = CheckpointValues.object(scopes.get(0));
        var coordinator = CheckpointValues.object(CheckpointValues.get(root, "coordinator"));
        invalid.add(
                with(
                        image,
                        "scopes",
                        List.of(
                                with(
                                                root,
                                                "coordinator",
                                                with(coordinator, "stopping", Map.of()).asMap())
                                        .asMap())));
        var before = runtime.resources.snapshot(0);
        for (var bad : invalid) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    private static void assertHistoricalViewsRejectCorruption(
            Runtime runtime, Run run, Values image) {
        var history = CheckpointValues.object(CheckpointValues.get(image, "effectHistory"));
        var entries = CheckpointValues.list(history, "entries");
        var original =
                entries.stream()
                        .map(CheckpointValues::object)
                        .filter(entry -> !CheckpointValues.list(entry, "recoveryView").isEmpty())
                        .findFirst()
                        .orElseThrow();
        var view = CheckpointValues.object(CheckpointValues.list(original, "recoveryView").get(0));
        var badEntries = new ArrayList<Values>();
        badEntries.add(with(original, "recoveryView", List.of()));
        badEntries.add(with(original, "recoveryView", List.of(view.asMap(), view.asMap())));
        var missingParents = new LinkedHashMap<>(view.asMap());
        missingParents.remove("scopeParents");
        badEntries.add(with(original, "recoveryView", List.of(missingParents)));
        if (CheckpointValues.object(CheckpointValues.get(view, "scopeParents")).size() > 0) {
            badEntries.add(
                    with(
                            original,
                            "recoveryView",
                            List.of(with(view, "scopeParents", Map.of()).asMap())));
        }
        for (var entry :
                Map.<String, Object>of(
                                "formatVersion",
                                2,
                                "runId",
                                UUID.randomUUID().toString(),
                                "ownerEpoch",
                                Long.MAX_VALUE,
                                "scopeParameters",
                                Map.of(),
                                "parameters",
                                ExpansionValues.document(Values.of("wrong", true)),
                                "unknown",
                                true)
                        .entrySet())
            badEntries.add(
                    with(
                            original,
                            "recoveryView",
                            List.of(with(view, entry.getKey(), entry.getValue()).asMap())));
        var before = runtime.resources.snapshot(0);
        for (var bad : badEntries) {
            var rows =
                    entries.stream()
                            .map(
                                    value ->
                                            CheckpointValues.object(value).equals(original)
                                                    ? bad.asMap()
                                                    : value)
                            .toList();
            var invalid = with(image, "effectHistory", with(history, "entries", rows).asMap());
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    invalid,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    private static final class StopCommitGate {
        final Predicate<StoreCommit> predicate;
        final CountDownLatch entered = new CountDownLatch(1), released = new CountDownLatch(1);
        final AtomicReference<StoreCommit> observed = new AtomicReference<>();

        StopCommitGate(Predicate<StoreCommit> predicate) {
            this.predicate = predicate;
        }

        void await() throws Exception {
            assertTrue(entered.await(5, TimeUnit.SECONDS), "Stop commit gate not reached");
        }

        void open() {
            released.countDown();
        }
    }

    private static final class StopCommitStore implements RunStore {
        final JdbcRunStore delegate;
        final AtomicReference<StopCommitGate> gate = new AtomicReference<>();
        final AtomicReference<Predicate<StoreCommit>> failBefore = new AtomicReference<>(),
                failAfter = new AtomicReference<>();

        StopCommitStore() {
            var database = new JdbcDataSource();
            database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            delegate = new JdbcRunStore(database);
            delegate.initialize();
        }

        StopCommitGate block(Predicate<StoreCommit> predicate) {
            var next = new StopCommitGate(predicate);
            gate.set(next);
            return next;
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
            var pending = gate.get();
            if (pending != null
                    && pending.predicate.test(commit)
                    && gate.compareAndSet(pending, null)) {
                pending.observed.set(commit);
                pending.entered.countDown();
                try {
                    if (!pending.released.await(8, TimeUnit.SECONDS))
                        throw new IllegalStateException("Stop commit test gate expired");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            }
            var before = failBefore.get();
            if (before != null && before.test(commit) && failBefore.compareAndSet(before, null))
                throw new IllegalStateException("Injected before commit");
            var result = delegate.commit(commit);
            var after = failAfter.get();
            if (after != null && after.test(commit) && failAfter.compareAndSet(after, null))
                throw new IllegalStateException("Injected lost commit response");
            return result;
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
            var pending = gate.getAndSet(null);
            if (pending != null) pending.open();
            delegate.close();
        }
    }

    private record StopSeed(
            MerakJob job,
            GraphRegistry graphs,
            UUID runId,
            AtomicInteger sdkCalls,
            AtomicInteger queries,
            AtomicInteger receipts,
            Map<String, CompletableFuture<StopRecoveryStatus>> responses,
            Map<String, AtomicInteger> targetQueries) {
        CompletableFuture<StopRecoveryStatus> response() {
            return responses.get("target");
        }
    }

    private static Values storedOwner(StoredRun run) {
        return CheckpointValues.object(CheckpointValues.get(run.checkpoint(), "owner"));
    }

    private static boolean dispatchAdmission(StoreCommit commit, boolean resume) {
        var owner = storedOwner(commit.next());
        var resources = CheckpointValues.object(CheckpointValues.get(owner, "resources"));
        return !CheckpointValues.list(owner, "active").isEmpty()
                && (!resume
                        || resources
                                .get("recoveryRecords")
                                .map(value -> ((Number) value).intValue() == 1)
                                .orElse(false));
    }

    private static final class DispatchProbe
            implements ResumableTaskFactory, StopRecoveryTaskFactory, AutoCloseable {
        final AtomicInteger factories = new AtomicInteger(), sdkCalls = new AtomicInteger();
        final List<AsyncTaskControl> controls = new CopyOnWriteArrayList<>();
        final List<CompletableFuture<TaskOutcome>> sdks = new CopyOnWriteArrayList<>();

        @Override
        public Task apply(Values configuration) {
            factories.incrementAndGet();
            return (AsyncTask)
                    context -> {
                        sdkCalls.incrementAndGet();
                        var pending = new CompletableFuture<TaskOutcome>();
                        controls.add(context.control());
                        sdks.add(pending);
                        context.onCancellation(
                                () -> {
                                    context.control().acknowledgeCancellation();
                                    pending.complete(TaskOutcome.empty());
                                });
                        return pending;
                    };
        }

        @Override
        public void validateStopRecovery(Values configuration, StopRecoveryRequest request) {}

        @Override
        public CompletionStage<StopRecoveryStatus> recoverStop(
                Values configuration, StopRecoveryContext context) {
            return CompletableFuture.completedFuture(StopRecoveryStatus.STOPPED_NO_EFFECT);
        }

        @Override
        public void close() {
            controls.forEach(AsyncTaskControl::acknowledgeCancellation);
            sdks.forEach(sdk -> sdk.complete(TaskOutcome.empty()));
        }
    }

    private static MerakJob dispatchJob(
            DispatchProbe probe,
            GraphRegistry graphs,
            TaskDescriptor.Effect effect,
            NodeExecutionPolicy execution,
            Duration timeout) {
        var reference = new TaskReference("dispatch.probe", "1");
        boolean write = effect == TaskDescriptor.Effect.WRITE;
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        effect,
                                        write
                                                ? TaskDescriptor.Recovery.RECONCILE
                                                : TaskDescriptor.Recovery.REPLAY_SAFE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                probe);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                graphs.publish(
                                "dispatch.probe",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .evolvingNode(
                                                "task",
                                                List.of(),
                                                NodeBindings.none(),
                                                execution,
                                                policy,
                                                tasks.bind(reference, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        return MerakJob.of("dispatch.probe", graph).withTimeout(timeout);
    }

    private static UUID seedDispatch(DispatchProbe probe, StopCommitStore store, MerakJob job)
            throws Exception {
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            var id = run.submission().id();
            eventually(
                    () ->
                            Optional.ofNullable(run.index().snapshots().get("task"))
                                    .map(node -> node.state() == NodeState.ASYNC_WAIT)
                                    .orElse(false));
            var image = runtime.checkpoint(run);
            assertTrue(
                    store.create(
                            new StoredRun(
                                    id,
                                    0,
                                    1,
                                    job.graphReference().orElseThrow(),
                                    DurableRunSession.CODEC,
                                    Instant.now(),
                                    Optional.empty(),
                                    RunState.valueOf(CheckpointValues.text(image, "runState")),
                                    true,
                                    Values.copyOf(
                                            Map.of(
                                                    "formatVersion",
                                                    2,
                                                    "execution",
                                                    merak.runtime.ExecutionDescriptor.selected(
                                                                    merak.runtime.BackendId.AKKA,
                                                                    "platform",
                                                                    merak.MerakConfigurator
                                                                            .defaultConf()
                                                                            .executionProfileCatalog(),
                                                                    merak.runtime
                                                                            .ExecutionDescriptor
                                                                            .SelectionReason
                                                                            .ENGINE_DEFAULT)
                                                            .toValues()
                                                            .asMap(),
                                                    "owner",
                                                    image.asMap(),
                                                    "terminal",
                                                    List.of())))));
            runtime.cancel(run);
            probe.close();
            runtime.released();
            return id;
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "initial_pure",
                "initial_read",
                "initial_write",
                "resume_pure",
                "resume_read",
                "resume_write"
            })
    void durableDispatchPersistsIssuedEffectAndRecoveryChargeBeforeAnyFactoryCall(String scenario)
            throws Exception {
        boolean resume = scenario.startsWith("resume"), write = scenario.endsWith("write");
        var effect =
                write
                        ? TaskDescriptor.Effect.WRITE
                        : scenario.endsWith("read")
                                ? TaskDescriptor.Effect.READ_ONLY
                                : TaskDescriptor.Effect.PURE;
        var graphs = new GraphRegistry();
        try (var probe = new DispatchProbe();
                var store = new StopCommitStore()) {
            var job =
                    dispatchJob(
                            probe,
                            graphs,
                            effect,
                            NodeExecutionPolicy.defaults(),
                            Duration.ofSeconds(25));
            UUID id = resume ? seedDispatch(probe, store, job) : null;
            var gate = store.block(commit -> dispatchAdmission(commit, resume));
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var submission =
                        (resume ? engine.resume(id) : engine.submitDurable(job))
                                .toCompletableFuture();
                try {
                    gate.await();
                    assertEquals(
                            resume ? 1 : 0,
                            probe.factories.get(),
                            "Factory started before dispatch admission commit");
                    assertEquals(
                            resume ? 1 : 0,
                            probe.sdkCalls.get(),
                            "SDK started before dispatch admission commit");
                    var saved = gate.observed.get().next();
                    var owner = storedOwner(saved);
                    var resources =
                            CheckpointValues.object(CheckpointValues.get(owner, "resources"));
                    var effects =
                            AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(owner, "effectHistory")),
                                    CONFIG.maxRetainedAttemptRecords());
                    assertEquals(
                            resume ? 2 : 1,
                            effects.entries().size(),
                            "Committed active attempts must have complete effect coverage");
                    var issued =
                            effects.entries().values().stream()
                                    .filter(
                                            entry ->
                                                    entry.attempt().ownerEpoch()
                                                            == saved.ownerEpoch())
                                    .findFirst()
                                    .orElseThrow();
                    assertEquals("ISSUED", issued.dispatchState());
                    assertEquals(0, CheckpointValues.number(issued.local(), "workers"));
                    assertTrue(CheckpointValues.list(issued.local(), "operations").isEmpty());
                    assertEquals(1, CheckpointValues.number(resources, "attemptRecords"));
                    assertEquals(
                            resume ? 1 : 0,
                            resources
                                    .get("recoveryRecords")
                                    .map(value -> ((Number) value).intValue())
                                    .orElse(0));
                    try (var review = new Runtime()) {
                        var prepared =
                                RunController.restoreSubmission(
                                        review.fresh(saved.runId(), job),
                                        owner,
                                        saved.ownerEpoch() + 1,
                                        CONFIG,
                                        (restoredState, ignored) -> {});
                        prepared.resources().close();
                        assertEquals(0, review.resources.snapshot(0).retainedAttemptRecords());
                    }
                    assertEquals(resume ? 1 : 0, probe.factories.get());
                } finally {
                    gate.open();
                }
                var handle = submission.get(5, TimeUnit.SECONDS);
                eventually(() -> probe.sdkCalls.get() == (resume ? 2 : 1));
                engine.suspend(handle.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                probe.close();
                eventually(() -> engine.resourceStatistics().retainedAttemptRecords() == 0);
            } finally {
                gate.open();
                probe.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "initial_before",
                "initial_after",
                "resume_before",
                "resume_after",
                "initial_cancel",
                "resume_cancel",
                "initial_suspend",
                "resume_suspend",
                "initial_expire",
                "resume_expire",
                "initial_queue",
                "resume_attempt",
                "initial_timeout",
                "resume_timeout"
            })
    void dispatchCommitFailureCancellationAndExpiryNeverReleaseThePreparedFactory(String scenario)
            throws Exception {
        boolean resume = scenario.startsWith("resume");
        var outcome = scenario.substring(scenario.indexOf('_') + 1);
        var graphs = new GraphRegistry();
        try (var probe = new DispatchProbe();
                var store = new StopCommitStore()) {
            var execution =
                    outcome.equals("attempt")
                            ? new NodeExecutionPolicy(
                                    Duration.ofMillis(600), Duration.ZERO, RetryPolicy.none(), null)
                            : outcome.equals("queue")
                                    ? new NodeExecutionPolicy(
                                            Duration.ZERO,
                                            Duration.ofMillis(600),
                                            RetryPolicy.none(),
                                            null)
                                    : NodeExecutionPolicy.defaults();
            var job =
                    dispatchJob(
                            probe,
                            graphs,
                            TaskDescriptor.Effect.PURE,
                            execution,
                            outcome.equals("expire")
                                    ? Duration.ofMillis(1500)
                                    : Duration.ofSeconds(25));
            UUID id = resume ? seedDispatch(probe, store, job) : null;
            var gate = store.block(commit -> dispatchAdmission(commit, resume));
            var options =
                    outcome.equals("timeout")
                            ? new DurabilityOptions(
                                    store, graphs, 2, 32, 64, 128, Duration.ofSeconds(1))
                            : DurabilityOptions.using(store, graphs);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var submitted =
                        (resume ? engine.resume(id) : engine.submitDurable(job))
                                .toCompletableFuture();
                var completion =
                        submitted.thenCompose(handle -> handle.completion().toCompletableFuture());
                CompletableFuture<Void> suspended = null;
                try {
                    gate.await();
                    id = gate.observed.get().next().runId();
                    assertEquals(resume ? 1 : 0, probe.factories.get());
                    assertEquals(resume ? 1 : 0, probe.sdkCalls.get());
                    if (outcome.equals("before"))
                        store.failBefore.set(commit -> dispatchAdmission(commit, resume));
                    else if (outcome.equals("after"))
                        store.failAfter.set(commit -> dispatchAdmission(commit, resume));
                    else if (outcome.equals("cancel")) assertTrue(engine.cancel(id));
                    else if (outcome.equals("suspend"))
                        suspended = engine.suspend(id).toCompletableFuture();
                    else if (Set.of("expire", "attempt", "queue").contains(outcome))
                        Thread.sleep(outcome.equals("expire") ? 1650 : 750);
                    else {
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () -> completion.get(5, TimeUnit.SECONDS));
                        assertEquals(
                                DurabilityException.Reason.UNKNOWN_COMMIT,
                                assertInstanceOf(DurabilityException.class, failure.getCause())
                                        .reason());
                    }
                } finally {
                    gate.open();
                }
                if (suspended != null) {
                    suspended.get(5, TimeUnit.SECONDS);
                    assertInstanceOf(
                            RunSuspendedException.class,
                            assertThrows(
                                            ExecutionException.class,
                                            () -> completion.get(5, TimeUnit.SECONDS))
                                    .getCause());
                } else if (Set.of("before", "after", "timeout").contains(outcome)) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> completion.get(5, TimeUnit.SECONDS));
                    assertEquals(
                            DurabilityException.Reason.UNKNOWN_COMMIT,
                            assertInstanceOf(DurabilityException.class, failure.getCause())
                                    .reason());
                } else {
                    var result = completion.get(5, TimeUnit.SECONDS);
                    assertEquals(
                            outcome.equals("cancel")
                                    ? MerakJobResult.Status.CANCELLED
                                    : outcome.equals("expire")
                                            ? MerakJobResult.Status.TIMED_OUT
                                            : MerakJobResult.Status.FAILED,
                            result.status());
                    if (outcome.equals("attempt") || outcome.equals("queue"))
                        assertEquals(
                                outcome.equals("queue")
                                        ? AttemptTimeoutException.Phase.QUEUE
                                        : AttemptTimeoutException.Phase.EXECUTION,
                                assertInstanceOf(AttemptTimeoutException.class, result.cause())
                                        .phase());
                }
                assertEquals(resume ? 1 : 0, probe.factories.get());
                assertEquals(resume ? 1 : 0, probe.sdkCalls.get());
                eventually(
                        () ->
                                engine.resourceStatistics().retainedAttemptRecords() == 0
                                        && engine.resourceStatistics().reservedNodeCells() == 0);
                if (outcome.equals("timeout")) {
                    var runId = id;
                    eventually(
                            () ->
                                    store.load(runId)
                                            .orElseThrow()
                                            .checkpoint()
                                            .equals(gate.observed.get().next().checkpoint()));
                    assertEquals(resume ? 1 : 0, probe.factories.get());
                }
            } finally {
                gate.open();
                probe.close();
            }
            if (Set.of("before", "after", "timeout", "suspend").contains(outcome)) {
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    eventually(() -> probe.sdkCalls.get() == (resume ? 2 : 1));
                    engine.suspend(handle.id()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    probe.close();
                    eventually(() -> engine.resourceStatistics().retainedAttemptRecords() == 0);
                }
            }
        }
    }

    private static List<Values> invalidConfirmedDispatchImages(Values image) {
        var control = CheckpointValues.object(CheckpointValues.list(image, "controls").get(0));
        var state = CheckpointValues.object(CheckpointValues.get(control, "state"));
        var dispatch = CheckpointValues.object(CheckpointValues.list(state, "dispatch").get(0));
        assertEquals(7, CheckpointValues.number(state, "formatVersion"));
        Function<Values, Values> changedControl =
                value ->
                        with(
                                image,
                                "controls",
                                List.of(with(control, "state", value.asMap()).asMap()));
        var invalid = new ArrayList<Values>();
        invalid.add(
                changedControl.apply(
                        with(
                                state,
                                "dispatch",
                                List.of(with(dispatch, "reservedNodes", 2).asMap()))));
        invalid.add(
                changedControl.apply(
                        with(
                                state,
                                "dispatch",
                                List.of(
                                        with(dispatch, "issueId", UUID.randomUUID().toString())
                                                .asMap()))));
        var missingDispatch = new LinkedHashMap<>(state.asMap());
        missingDispatch.remove("dispatch");
        missingDispatch.put("formatVersion", 1);
        invalid.add(changedControl.apply(Values.copyOf(missingDispatch)));
        var resources = CheckpointValues.object(CheckpointValues.get(image, "resources"));
        invalid.add(with(image, "resources", with(resources, "reservedNodes", 2).asMap()));
        var budget = new LinkedHashMap<>(resources.asMap());
        budget.remove("reservedNodes");
        budget.remove("recoveryRecords");
        budget.put("formatVersion", 2);
        invalid.add(with(image, "resources", budget));
        var evolution = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var holds = CheckpointValues.object(CheckpointValues.get(evolution, "holds"));
        assertEquals(10, CheckpointValues.number(holds, "formatVersion"));
        Function<Values, Values> changedHolds =
                value -> with(image, "evolution", with(evolution, "holds", value.asMap()).asMap());
        invalid.add(changedHolds.apply(with(holds, "formatVersion", 5)));
        var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
        var proof = CheckpointValues.object(CheckpointValues.list(live, "stopProofs").get(0));
        var confirmation = CheckpointValues.object(CheckpointValues.get(proof, "confirmation"));
        for (var bad :
                List.of(
                        with(proof, "dispatchState", "CLAIMED"),
                        with(
                                proof,
                                "confirmation",
                                with(confirmation, "actorStopped", false).asMap()),
                        with(proof, "confirmation", with(confirmation, "workers", 1).asMap())))
            invalid.add(
                    changedHolds.apply(
                            with(
                                    holds,
                                    "active",
                                    List.of(
                                            with(live, "stopProofs", List.of(bad.asMap()))
                                                    .asMap()))));
        invalid.add(
                changedHolds.apply(
                        with(
                                holds,
                                "active",
                                List.of(with(live, "stopProofs", List.of()).asMap()))));
        return invalid;
    }

    private static List<Values> invalidRevocationImages(Values image) {
        var evolution = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var holds = CheckpointValues.object(CheckpointValues.get(evolution, "holds"));
        var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
        Function<Values, Values> changedLive =
                row ->
                        with(
                                image,
                                "evolution",
                                with(
                                                evolution,
                                                "holds",
                                                with(holds, "active", List.of(row.asMap())).asMap())
                                        .asMap());
        var invalid = new ArrayList<Values>();
        var pending = CheckpointValues.list(live, "dispatchPending");
        var missing = new LinkedHashMap<>(live.asMap());
        missing.remove("dispatchPending");
        invalid.add(changedLive.apply(Values.copyOf(missing)));
        var downgraded = with(holds, "formatVersion", 6);
        invalid.add(with(image, "evolution", with(evolution, "holds", downgraded.asMap()).asMap()));
        invalid.add(
                with(
                        image,
                        "evolution",
                        with(
                                        evolution,
                                        "holds",
                                        with(downgraded, "active", List.of(missing)).asMap())
                                .asMap()));
        AttemptIdentity target;
        if (!pending.isEmpty()) {
            var row = CheckpointValues.object(pending.get(0));
            target = CheckpointValues.attempt(CheckpointValues.get(row, "attempt"));
            var local = CheckpointValues.object(CheckpointValues.get(row, "local"));
            invalid.add(changedLive.apply(with(live, "dispatchPending", List.of())));
            invalid.add(
                    changedLive.apply(
                            with(live, "dispatchPending", List.of(row.asMap(), row.asMap()))));
            invalid.add(changedLive.apply(with(live, "stopPhase", "CONFIRMED")));
            for (var bad :
                    List.of(
                            with(row, "dispatchState", "CLAIMED"),
                            with(
                                    row,
                                    "attempt",
                                    CheckpointValues.attempt(
                                            new AttemptIdentity(
                                                    target.node(),
                                                    target.number(),
                                                    UUID.randomUUID(),
                                                    target.ownerEpoch(),
                                                    target.createdRevision()))),
                            with(row, "local", with(local, "workers", 1).asMap()),
                            with(row, "local", with(local, "ended", true).asMap()),
                            with(
                                    row,
                                    "local",
                                    with(with(local, "actorStopped", true), "ended", true).asMap()),
                            with(
                                    row,
                                    "local",
                                    with(
                                                    local,
                                                    "operations",
                                                    List.of(
                                                            Map.of(
                                                                    "pipelineIndex",
                                                                    0,
                                                                    "write",
                                                                    true,
                                                                    "completed",
                                                                    false,
                                                                    "cancellationAcknowledged",
                                                                    false)))
                                            .asMap())))
                invalid.add(changedLive.apply(with(live, "dispatchPending", List.of(bad.asMap()))));
        } else {
            var proof = CheckpointValues.object(CheckpointValues.list(live, "stopProofs").get(0));
            target = CheckpointValues.attempt(CheckpointValues.get(proof, "attempt"));
            var confirmation = CheckpointValues.object(CheckpointValues.get(proof, "confirmation"));
            var local = CheckpointValues.object(CheckpointValues.get(confirmation, "local"));
            var root = CheckpointValues.object(CheckpointValues.list(image, "scopes").get(0));
            long epoch =
                    CoordinatorCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(root, "coordinator")))
                            .protocol()
                            .ownerEpoch();
            invalid.add(changedLive.apply(with(live, "stopProofs", List.of())));
            invalid.add(
                    changedLive.apply(
                            with(live, "stopProofs", List.of(proof.asMap(), proof.asMap()))));
            for (var bad :
                    List.of(
                            with(proof, "dispatchState", "CLAIMED"),
                            with(
                                    proof,
                                    "confirmation",
                                    with(confirmation, "ownerEpoch", target.ownerEpoch()).asMap()),
                            with(
                                    proof,
                                    "confirmation",
                                    with(confirmation, "ownerEpoch", epoch + 1).asMap()),
                            with(proof, "confirmation", with(confirmation, "kind", "SDK").asMap()),
                            with(
                                    proof,
                                    "confirmation",
                                    with(
                                                    confirmation,
                                                    "local",
                                                    with(
                                                                    with(
                                                                            local,
                                                                            "actorStopped",
                                                                            true),
                                                                    "ended",
                                                                    true)
                                                            .asMap())
                                            .asMap())))
                invalid.add(changedLive.apply(with(live, "stopProofs", List.of(bad.asMap()))));
        }
        var effects = CheckpointValues.object(CheckpointValues.get(image, "effectHistory"));
        var rows = CheckpointValues.list(effects, "entries");
        var legacy = new LinkedHashMap<>(image.asMap());
        legacy.remove("effectHistory");
        legacy.put("formatVersion", 3);
        invalid.add(Values.copyOf(legacy));
        invalid.add(
                with(
                        image,
                        "effectHistory",
                        with(
                                        effects,
                                        "entries",
                                        rows.stream()
                                                .filter(
                                                        raw ->
                                                                !CheckpointValues.attempt(
                                                                                CheckpointValues
                                                                                        .get(
                                                                                                CheckpointValues
                                                                                                        .object(
                                                                                                                raw),
                                                                                                "attempt"))
                                                                        .equals(target))
                                                .toList())
                                .asMap()));
        invalid.add(
                with(
                        image,
                        "effectHistory",
                        with(
                                        effects,
                                        "entries",
                                        rows.stream()
                                                .map(
                                                        raw -> {
                                                            var row = CheckpointValues.object(raw);
                                                            return CheckpointValues.attempt(
                                                                                    CheckpointValues
                                                                                            .get(
                                                                                                    row,
                                                                                                    "attempt"))
                                                                            .equals(target)
                                                                    ? with(
                                                                                    row,
                                                                                    "dispatchState",
                                                                                    "CLAIMED")
                                                                            .asMap()
                                                                    : raw;
                                                        })
                                                .toList())
                                .asMap()));
        if (pending.isEmpty())
            invalid.add(
                    with(
                            image,
                            "effectHistory",
                            with(
                                            effects,
                                            "entries",
                                            rows.stream()
                                                    .map(
                                                            raw -> {
                                                                var row =
                                                                        CheckpointValues.object(
                                                                                raw);
                                                                return CheckpointValues.attempt(
                                                                                        CheckpointValues
                                                                                                .get(
                                                                                                        row,
                                                                                                        "attempt"))
                                                                                .equals(target)
                                                                        ? with(
                                                                                        row,
                                                                                        "resolvedEpoch",
                                                                                        0)
                                                                                .asMap()
                                                                        : raw;
                                                            })
                                                    .toList())
                                    .asMap()));
        var control = evolutionControl(image);
        var state = CheckpointValues.object(CheckpointValues.get(control, "state"));
        invalid.add(
                with(
                        image,
                        "controls",
                        List.of(
                                with(
                                                control,
                                                "state",
                                                with(
                                                                state,
                                                                "phase",
                                                                pending.isEmpty()
                                                                        ? "REVOKING"
                                                                        : "AUTHORIZING")
                                                        .asMap())
                                        .asMap())));
        var reservation = CheckpointValues.object(CheckpointValues.list(state, "dispatch").get(0));
        invalid.add(
                with(
                        image,
                        "controls",
                        List.of(
                                with(
                                                control,
                                                "state",
                                                with(
                                                                state,
                                                                "dispatch",
                                                                List.of(
                                                                        with(
                                                                                        reservation,
                                                                                        "reservedNodes",
                                                                                        2)
                                                                                .asMap()))
                                                        .asMap())
                                        .asMap())));
        return invalid;
    }

    private static void assertRevocationCorruptions(Run run, Values image) throws Exception {
        var root = CheckpointValues.object(CheckpointValues.list(image, "scopes").get(0));
        long epoch =
                CoordinatorCheckpoint.decode(
                                CheckpointValues.object(CheckpointValues.get(root, "coordinator")))
                        .protocol()
                        .ownerEpoch();
        try (var review = new Runtime()) {
            var before = review.resources.snapshot(0);
            for (var invalid : invalidRevocationImages(image)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        review.fresh(run.submission().id(), run.submission().job()),
                                        invalid,
                                        epoch + 1,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, review.resources.snapshot(0));
            }
        }
        var job = run.submission().job();
        var graphs = new GraphRegistry();
        var reference = job.graphReference().orElseThrow();
        assertEquals(
                reference,
                graphs.publish(
                                reference.graphId(),
                                reference.graphVersion(),
                                reference.handlerVersion(),
                                job.graph(),
                                null)
                        .reference());
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            var seed =
                    new StoredRun(
                            run.submission().id(),
                            0,
                            1,
                            reference,
                            DurableRunSession.CODEC,
                            Instant.now(),
                            Optional.empty(),
                            RunState.valueOf(CheckpointValues.text(image, "runState")),
                            true,
                            Values.copyOf(
                                    Map.of(
                                            "formatVersion",
                                            2,
                                            "execution",
                                            merak.runtime.ExecutionDescriptor.selected(
                                                            merak.runtime.BackendId.AKKA,
                                                            "platform",
                                                            merak.MerakConfigurator.defaultConf()
                                                                    .executionProfileCatalog(),
                                                            merak.runtime.ExecutionDescriptor
                                                                    .SelectionReason.ENGINE_DEFAULT)
                                                    .toValues()
                                                    .asMap(),
                                            "owner",
                                            image.asMap(),
                                            "terminal",
                                            List.of())));
            assertTrue(store.create(seed));
            while (seed.ownerEpoch() < epoch)
                seed = store.claim(seed.runId(), seed.revision(), seed.ownerEpoch()).orElseThrow();
            var original = seed;
            var loaded = new AtomicReference<>(original);
            var claims = new AtomicInteger();
            RunStore observed =
                    (RunStore)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("load"))
                                            return Optional.of(loaded.get());
                                        if (method.getName().equals("claim")) {
                                            claims.incrementAndGet();
                                            throw new AssertionError(
                                                    "Invalid revocation reached claim");
                                        }
                                        try {
                                            return method.invoke(store, arguments);
                                        } catch (
                                                java.lang.reflect.InvocationTargetException
                                                        failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(observed, graphs))
                                    .build())) {
                for (var invalid : invalidRevocationImages(image)) {
                    loaded.set(
                            new StoredRun(
                                    original.runId(),
                                    original.revision(),
                                    original.ownerEpoch(),
                                    reference,
                                    DurableRunSession.CODEC,
                                    original.createdAt(),
                                    original.deadline(),
                                    original.state(),
                                    true,
                                    Values.copyOf(
                                            Map.of(
                                                    "formatVersion",
                                                    2,
                                                    "execution",
                                                    merak.runtime.ExecutionDescriptor.selected(
                                                                    merak.runtime.BackendId.AKKA,
                                                                    "platform",
                                                                    merak.MerakConfigurator
                                                                            .defaultConf()
                                                                            .executionProfileCatalog(),
                                                                    merak.runtime
                                                                            .ExecutionDescriptor
                                                                            .SelectionReason
                                                                            .ENGINE_DEFAULT)
                                                            .toValues()
                                                            .asMap(),
                                                    "owner",
                                                    invalid.asMap(),
                                                    "terminal",
                                                    List.of()))));
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            engine.resume(original.runId())
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertEquals(
                            DurabilityException.Reason.INVALID_CHECKPOINT,
                            assertInstanceOf(DurabilityException.class, failure.getCause())
                                    .reason());
                    assertEquals(0, engine.resourceStatistics().admittedNodes());
                    assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
                    assertEquals(0, engine.activeJobCount());
                    assertEquals(0, claims.get());
                    assertEquals(original, store.load(original.runId()).orElseThrow());
                }
            }
        }
    }

    private static void exerciseRevocationStoreBoundary(
            Run run, Values image, boolean proof, AtomicInteger permissions) throws Exception {
        var job = run.submission().job();
        var graphs = new GraphRegistry();
        var reference = job.graphReference().orElseThrow();
        assertEquals(
                reference,
                graphs.publish(
                                reference.graphId(),
                                reference.graphVersion(),
                                reference.handlerVersion(),
                                job.graph(),
                                null)
                        .reference());
        try (var store = new StopCommitStore()) {
            store.initialize();
            var id = run.submission().id();
            assertTrue(
                    store.create(
                            new StoredRun(
                                    id,
                                    0,
                                    1,
                                    reference,
                                    DurableRunSession.CODEC,
                                    Instant.now(),
                                    Optional.empty(),
                                    RunState.valueOf(CheckpointValues.text(image, "runState")),
                                    true,
                                    Values.copyOf(
                                            Map.of(
                                                    "formatVersion",
                                                    2,
                                                    "execution",
                                                    merak.runtime.ExecutionDescriptor.selected(
                                                                    merak.runtime.BackendId.AKKA,
                                                                    "platform",
                                                                    merak.MerakConfigurator
                                                                            .defaultConf()
                                                                            .executionProfileCatalog(),
                                                                    merak.runtime
                                                                            .ExecutionDescriptor
                                                                            .SelectionReason
                                                                            .ENGINE_DEFAULT)
                                                            .toValues()
                                                            .asMap(),
                                                    "owner",
                                                    image.asMap(),
                                                    "terminal",
                                                    List.of())))));
            var gate =
                    store.block(
                            commit -> {
                                var controls =
                                        CheckpointValues.list(
                                                storedOwner(commit.next()), "controls");
                                if (controls.isEmpty()) return false;
                                var state =
                                        CheckpointValues.object(
                                                CheckpointValues.get(
                                                        CheckpointValues.object(controls.get(0)),
                                                        "state"));
                                return CheckpointValues.text(state, "phase")
                                        .equals(proof ? "AUTHORIZING" : "REVOKING");
                            });
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var admission = engine.resume(id).toCompletableFuture();
                try {
                    gate.await();
                    if (proof) eventually(() -> permissions.get() == 1);
                    else assertEquals(0, permissions.get());
                    if (!proof)
                        assertFalse(
                                admission.isDone(),
                                "Unconfirmed initial StoreCommit released the recovery");
                    var candidate = gate.observed.get().next();
                    var owner = storedOwner(candidate);
                    var state =
                            CheckpointValues.object(
                                    CheckpointValues.get(evolutionControl(owner), "state"));
                    assertEquals(
                            proof ? "AUTHORIZING" : "REVOKING",
                            CheckpointValues.text(state, "phase"));
                    var holds =
                            CheckpointValues.object(
                                    CheckpointValues.get(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(owner, "evolution")),
                                            "holds"));
                    assertEquals(10, CheckpointValues.number(holds, "formatVersion"));
                    var live =
                            CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
                    assertEquals(
                            proof ? "CONFIRMED" : "STOPPING",
                            CheckpointValues.text(live, "stopPhase"));
                    assertEquals(
                            5,
                            CheckpointValues.number(
                                    CheckpointValues.object(
                                            CheckpointValues.get(owner, "effectHistory")),
                                    "formatVersion"));
                    try (var review = new Runtime()) {
                        var prepared =
                                RunController.restoreSubmission(
                                        review.fresh(id, job),
                                        owner,
                                        candidate.ownerEpoch() + 1,
                                        CONFIG,
                                        (restoredState, ignored) -> {});
                        prepared.resources().close();
                        review.released();
                    }
                    var suspended = engine.suspend(id).toCompletableFuture();
                    gate.open();
                    suspended.get(5, TimeUnit.SECONDS);
                    admission.get(5, TimeUnit.SECONDS);
                    assertTrue(store.load(id).orElseThrow().suspended());
                    eventually(
                            () ->
                                    engine.resourceStatistics().admittedNodes() == 0
                                            && engine.resourceStatistics().retainedAttemptRecords()
                                                    == 0);
                    assertEquals(proof ? 1 : 0, permissions.get());
                    var saved = store.load(id).orElseThrow();
                    try (var review = new Runtime()) {
                        var prepared =
                                RunController.restoreSubmission(
                                        review.fresh(id, job),
                                        storedOwner(saved),
                                        saved.ownerEpoch() + 1,
                                        CONFIG,
                                        (restoredState, ignored) -> {});
                        prepared.resources().close();
                        review.released();
                    }
                } finally {
                    gate.open();
                }
            } finally {
                gate.open();
            }
        }
    }

    private static ThreadPoolExecutor pendingRevocationWorkers(
            int targetSubmission,
            CountDownLatch beforeClaim,
            CountDownLatch workerRelease,
            CountDownLatch actorStopping,
            CountDownLatch actorRelease) {
        var submissions = new AtomicInteger();
        var target = new AtomicReference<Runnable>();
        return new ThreadPoolExecutor(
                targetSubmission - 1,
                targetSubmission - 1,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(32)) {
            @Override
            public void execute(Runnable action) {
                if (submissions.getAndIncrement() == targetSubmission - 1) target.set(action);
                super.execute(action);
            }

            private void waitFor(CountDownLatch latch) {
                boolean interrupted = false;
                while (latch.getCount() != 0)
                    try {
                        assertTrue(latch.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                if (interrupted) Thread.currentThread().interrupt();
            }

            @Override
            protected void beforeExecute(Thread thread, Runnable action) {
                if (action == target.get()) {
                    beforeClaim.countDown();
                    waitFor(workerRelease);
                }
            }

            @Override
            public boolean remove(Runnable action) {
                if (action == target.get()) {
                    actorStopping.countDown();
                    waitFor(actorRelease);
                }
                return super.remove(action);
            }
        };
    }

    static Values pendingRevocationSeed(
            UUID id,
            MerakJob job,
            CountDownLatch beforeClaim,
            CountDownLatch workerRelease,
            CountDownLatch actorStopping,
            CountDownLatch actorRelease)
            throws Exception {
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        2,
                        4096,
                        4096,
                        1);
        try (var runtime =
                new Runtime(
                        CONFIG,
                        pendingRevocationWorkers(
                                3, beforeClaim, workerRelease, actorStopping, actorRelease),
                        dispatcher)) {
            var run = runtime.submit(runtime.fresh(id, job));
            try {
                assertTrue(actorStopping.await(5, TimeUnit.SECONDS));
                eventually(() -> runtime.resources.snapshot(0).reservedNodeCells() == 1);
                return runtime.checkpoint(run);
            } finally {
                runtime.requestCancel(id);
                try {
                    eventually(() -> run.submission().snapshot().get().state().terminal());
                } finally {
                    actorRelease.countDown();
                    workerRelease.countDown();
                }
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        run.result().get(5, TimeUnit.SECONDS).status());
                runtime.released();
            }
        } finally {
            actorRelease.countDown();
            workerRelease.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "allow",
                "deny",
                "cancel",
                "permission_expired",
                "hold_expired",
                "no_authorization",
                "public_initial",
                "public_proof",
                "conflict",
                "remove"
            })
    void unconfirmedRevocationSurvivesTwoOwnersWithoutInventingTheOriginalActorsExit(String ending)
            throws Exception {
        var sourceCalls = new AtomicInteger();
        var oldFactories = new AtomicInteger();
        var replacements = new AtomicInteger();
        var permissions = new AtomicInteger();
        var sourceEntered = new CountDownLatch(1);
        var beforeClaim = new CountDownLatch(1);
        var workerRelease = new CountDownLatch(1);
        var actorStopping = new CountDownLatch(1);
        var actorRelease = new CountDownLatch(1);
        var permissionGate = new AtomicReference<>(new CountDownLatch(1));
        var allowed = new AtomicBoolean(true);
        boolean conflict = ending.equals("conflict");
        var releaseRegistered = new CountDownLatch(1);
        var otherCalls = new AtomicInteger();
        var replacement = new TaskReference("pending.dispatch.replacement", "1");
        var old = new TaskReference("pending.dispatch.old", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            replacements.incrementAndGet();
                                            context.setResult("answer", 42);
                                        })
                        .registerVersion(
                                new TaskDescriptor(
                                        old,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    oldFactories.incrementAndGet();
                                    return context -> fail("Revoked task entered business");
                                });
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("pending.dispatch.permission", "1"),
                        ending.equals("permission_expired")
                                ? Duration.ofSeconds(2)
                                : Duration.ofSeconds(15),
                        Optional.empty(),
                        request -> {
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_COMMIT
                                    && request.attempt().node().nodeId().equals("source")) {
                                permissions.incrementAndGet();
                                permissionGate.get().await();
                            }
                            return allowed.get();
                        });
        var policies =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (!ending.equals("no_authorization")) policies.authorization(authorization);
        if (ending.equals("hold_expired"))
            policies.holdLimits(new GraphEvolutionHoldLimits(2, 4, 4, Duration.ofSeconds(2)));
        var policy = policies.build();
        var patch =
                ending.equals("remove")
                        ? GraphPatch.builder().removeNode("target").build()
                        : GraphPatch.builder()
                                .replaceNode(
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "target",
                                                        "dependsOn",
                                                        List.of("source"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        replacement.type(),
                                                                        "version",
                                                                        replacement.version())))))
                                .build();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy,
                                task(
                                        "pending.dispatch.source",
                                        () ->
                                                context -> {
                                                    sourceEntered.countDown();
                                                    assertTrue(
                                                            beforeClaim.await(5, TimeUnit.SECONDS));
                                                    sourceCalls.incrementAndGet();
                                                    context.requestGraphEvolution(
                                                            GraphEvolutionRequest.patch(
                                                                    "pending.dispatch", 0, patch));
                                                }))
                        .node(
                                "opener",
                                List.of(),
                                task(
                                        "pending.dispatch.opener",
                                        () ->
                                                context -> {
                                                    assertTrue(
                                                            sourceEntered.await(
                                                                    5, TimeUnit.SECONDS));
                                                    if (conflict)
                                                        assertTrue(
                                                                releaseRegistered.await(
                                                                        5, TimeUnit.SECONDS));
                                                }));
        if (conflict)
            builder.node(
                    "release",
                    List.of(),
                    task(
                            "pending.dispatch.release",
                            () ->
                                    context -> {
                                        releaseRegistered.countDown();
                                        context.requestEventWait(request(Duration.ofSeconds(20)));
                                    }));
        builder.node("target", List.of("opener"), tasks.bind(old, Values.empty()));
        if (conflict)
            builder.evolvingNode(
                    "other",
                    List.of("release"),
                    policy,
                    task(
                            "pending.dispatch.other",
                            () ->
                                    context -> {
                                        otherCalls.incrementAndGet();
                                        context.requestGraphEvolution(
                                                GraphEvolutionRequest.patch(
                                                        "pending.other",
                                                        0,
                                                        GraphPatch.builder()
                                                                .addNode(
                                                                        Values.copyOf(
                                                                                Map.of(
                                                                                        "id",
                                                                                        "added",
                                                                                        "dependsOn",
                                                                                        List.of(
                                                                                                "source"),
                                                                                        "tasks",
                                                                                        List.of(
                                                                                                Map
                                                                                                        .of(
                                                                                                                "type",
                                                                                                                replacement
                                                                                                                        .type(),
                                                                                                                "version",
                                                                                                                replacement
                                                                                                                        .version())))))
                                                                .build()));
                                    }));
        var graph = published(builder.build());
        var job = MerakJob.of("pending.dispatch", graph).withTimeout(Duration.ofSeconds(25));
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        2,
                        4096,
                        4096,
                        1);
        try (var original =
                new Runtime(
                        CONFIG,
                        pendingRevocationWorkers(
                                conflict ? 4 : 3,
                                beforeClaim,
                                workerRelease,
                                actorStopping,
                                actorRelease),
                        dispatcher)) {
            var run = original.submit(job);
            try {
                assertTrue(actorStopping.await(5, TimeUnit.SECONDS));
                eventually(() -> original.resources.snapshot(0).reservedNodeCells() == 1);
                if (conflict) {
                    eventually(() -> run.waits().size() == 1);
                    original.signal(
                            run, run.waits().get(0).event(UUID.randomUUID(), Values.empty()));
                    eventually(
                            () ->
                                    run.index().topologySnapshots().get("/").revision() == 1
                                            && original.resources.snapshot(0).reservedNodeCells()
                                                    == 1);
                }
                var image = original.checkpoint(run);
                var state =
                        CheckpointValues.object(
                                CheckpointValues.get(evolutionControl(image), "state"));
                assertEquals("REVOKING", CheckpointValues.text(state, "phase"));
                assertEquals(7, CheckpointValues.number(state, "formatVersion"));
                var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
                var holds = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
                assertEquals(10, CheckpointValues.number(holds, "formatVersion"));
                var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
                var pending =
                        CheckpointValues.object(
                                CheckpointValues.list(live, "dispatchPending").get(0));
                var local = CheckpointValues.object(CheckpointValues.get(pending, "local"));
                assertFalse(CheckpointValues.flag(local, "actorStopped"));
                assertFalse(CheckpointValues.flag(local, "ended"));
                assertEquals(0, permissions.get());
                if (ending.equals("allow")) assertRevocationCorruptions(run, image);
                var stored = persisted(run, image);
                if (ending.startsWith("public_"))
                    exerciseRevocationStoreBoundary(
                            run, image, ending.equals("public_proof"), permissions);
                if (conflict)
                    try (var successor = new Runtime()) {
                        var resumed =
                                successor.restore(
                                        job,
                                        stored.runId(),
                                        stored.checkpoint(),
                                        stored.ownerEpoch());
                        var result = resumed.result().get(5, TimeUnit.SECONDS);
                        assertTrue(result.isFailed());
                        assertEquals(
                                GraphEvolutionException.Reason.REVISION_CONFLICT,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                        assertEquals(1, resumed.index().topologySnapshots().get("/").revision());
                        assertTrue(
                                resumed.index()
                                        .topologySnapshots()
                                        .get("/")
                                        .active()
                                        .containsKey("added"));
                        assertEquals(1, otherCalls.get());
                        assertEquals(0, permissions.get());
                        assertEquals(0, replacements.get());
                        successor.released();
                    }
                if (ending.equals("no_authorization"))
                    try (var successor = new Runtime()) {
                        var resumed =
                                successor.restore(
                                        job,
                                        stored.runId(),
                                        stored.checkpoint(),
                                        stored.ownerEpoch());
                        var result = resumed.result().get(5, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(0, permissions.get());
                        assertEquals(1, replacements.get());
                        successor.released();
                    }
                if (!ending.equals("no_authorization")
                        && !ending.startsWith("public_")
                        && !conflict)
                    for (int turn = 0; turn < 2; turn++) {
                        permissionGate.set(new CountDownLatch(1));
                        int expected = turn + 1;
                        boolean expired = turn == 1 && ending.endsWith("expired");
                        if (expired) Thread.sleep(2200);
                        try (var successor = new Runtime()) {
                            var resumed =
                                    successor.restore(
                                            job,
                                            stored.runId(),
                                            stored.checkpoint(),
                                            stored.ownerEpoch());
                            if (expired) {
                                var result = resumed.result().get(5, TimeUnit.SECONDS);
                                assertEquals(MerakJobResult.Status.FAILED, result.status());
                                assertEquals(
                                        ending.equals("hold_expired")
                                                ? GraphEvolutionException.Reason.HOLD_EXPIRED
                                                : GraphEvolutionException.Reason.DEADLINE,
                                        assertInstanceOf(
                                                        GraphEvolutionException.class,
                                                        result.cause())
                                                .reason());
                                assertEquals(1, permissions.get());
                                successor.released();
                                continue;
                            }
                            eventually(() -> permissions.get() == expected);
                            assertEquals(1, sourceCalls.get());
                            assertEquals(0, oldFactories.get());
                            assertEquals(0, replacements.get());
                            assertEquals(1, original.resources.snapshot(0).reservedNodeCells());
                            assertEquals(
                                    ending.equals("remove") ? 3 : 4,
                                    successor.resources.snapshot(0).admittedNodes());
                            var restored = successor.checkpoint(resumed);
                            var restoredHolds =
                                    CheckpointValues.object(
                                            CheckpointValues.get(
                                                    CheckpointValues.object(
                                                            CheckpointValues.get(
                                                                    restored, "evolution")),
                                                    "holds"));
                            var restoredLive =
                                    CheckpointValues.object(
                                            CheckpointValues.list(restoredHolds, "active").get(0));
                            var proof =
                                    CheckpointValues.object(
                                            CheckpointValues.list(restoredLive, "stopProofs")
                                                    .get(0));
                            var confirmation =
                                    CheckpointValues.object(
                                            CheckpointValues.get(proof, "confirmation"));
                            assertEquals(
                                    "UNCLAIMED_REVOCATION",
                                    CheckpointValues.text(confirmation, "kind"));
                            assertFalse(
                                    CheckpointValues.flag(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(confirmation, "local")),
                                            "actorStopped"));
                            if (ending.equals("allow"))
                                assertRevocationCorruptions(resumed, restored);
                            if (turn == 0) {
                                stored = persisted(resumed, restored, 3);
                                successor.cancel(resumed);
                            } else if (ending.equals("cancel")) successor.cancel(resumed);
                            else {
                                allowed.set(!ending.equals("deny"));
                                permissionGate.get().countDown();
                                var result = resumed.result().get(5, TimeUnit.SECONDS);
                                if (ending.equals("deny")) {
                                    assertTrue(result.isFailed());
                                    assertEquals(
                                            GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                                            assertInstanceOf(
                                                            GraphEvolutionException.class,
                                                            result.cause())
                                                    .reason());
                                } else {
                                    assertTrue(result.isSucceed());
                                    assertEquals(
                                            ending.equals("remove") ? 0 : 1, replacements.get());
                                }
                            }
                            successor.released();
                        } finally {
                            permissionGate.get().countDown();
                        }
                    }
                assertEquals(0, oldFactories.get());
                assertEquals(1, original.resources.snapshot(0).reservedNodeCells());
            } finally {
                original.requestCancel(run.submission().id());
                try {
                    eventually(() -> run.submission().snapshot().get().state().terminal());
                } finally {
                    actorRelease.countDown();
                    workerRelease.countDown();
                }
                assertEquals(
                        ending.equals("hold_expired")
                                ? MerakJobResult.Status.FAILED
                                : MerakJobResult.Status.CANCELLED,
                        run.result().get(5, TimeUnit.SECONDS).status());
                original.released();
            }
        } finally {
            actorRelease.countDown();
            workerRelease.countDown();
            permissionGate.get().countDown();
        }
        assertEquals(1, sourceCalls.get());
        assertEquals(0, oldFactories.get());
        assertEquals(
                ending.equals("allow") || ending.equals("no_authorization") ? 1 : 0,
                replacements.get());
        assertEquals(conflict ? 1 : 0, otherCalls.get());
    }

    private static ThreadPoolExecutor queuedTargetWorkers(
            int count, CountDownLatch beforeClaim, CountDownLatch release) {
        return queuedTargetWorkers(count, 2, beforeClaim, release);
    }

    private static ThreadPoolExecutor queuedTargetWorkers(
            int count, int targetSubmission, CountDownLatch beforeClaim, CountDownLatch release) {
        var submissions = new AtomicInteger();
        var targetWork = new AtomicReference<Runnable>();
        return new ThreadPoolExecutor(
                count, count, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32)) {
            @Override
            public void execute(Runnable task) {
                if (submissions.getAndIncrement() == targetSubmission - 1) targetWork.set(task);
                super.execute(task);
            }

            @Override
            protected void beforeExecute(Thread thread, Runnable task) {
                if (task != targetWork.get()) return;
                beforeClaim.countDown();
                boolean interrupted = false;
                while (release.getCount() != 0)
                    try {
                        assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                if (interrupted) thread.interrupt();
            }
        };
    }

    @Test
    void aConcurrentRevisionDoesNotTurnAPendingRevocationIntoAnUnrecoverableCheckpoint()
            throws Exception {
        var beforeClaim = new CountDownLatch(1);
        var workerRelease = new CountDownLatch(1);
        var otherReady = new CountDownLatch(1);
        var permissionGate = new AtomicReference<>(new CountDownLatch(1));
        var permissions = new AtomicInteger();
        var sources = new AtomicInteger();
        var others = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var replacements = new AtomicInteger();
        var reference = new TaskReference("dispatch.conflict.replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("dispatch.conflict.permission", "1"),
                        Duration.ofSeconds(15),
                        Optional.empty(),
                        request -> {
                            if (request.stage() == GraphEvolutionAuthorization.Stage.BEFORE_COMMIT
                                    && request.attempt().node().nodeId().equals("source")) {
                                permissions.incrementAndGet();
                                permissionGate.get().await();
                            }
                            return true;
                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization)
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("source"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                reference.type(),
                                                                "version",
                                                                reference.version())))))
                        .build();
        var otherPatch =
                GraphPatch.builder()
                        .addNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "added",
                                                "dependsOn",
                                                List.of("source"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                reference.type(),
                                                                "version",
                                                                reference.version())))))
                        .build();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "source",
                                        List.of(),
                                        policy,
                                        task(
                                                "dispatch.conflict.source",
                                                () ->
                                                        context -> {
                                                            assertTrue(
                                                                    beforeClaim.await(
                                                                            5, TimeUnit.SECONDS));
                                                            sources.incrementAndGet();
                                                            context.requestGraphEvolution(
                                                                    GraphEvolutionRequest.patch(
                                                                            "dispatch.conflict",
                                                                            0,
                                                                            patch));
                                                        }))
                                .node(
                                        "target",
                                        List.of(),
                                        task(
                                                "dispatch.conflict.old",
                                                () -> context -> oldCalls.incrementAndGet()))
                                .evolvingNode(
                                        "other",
                                        List.of(),
                                        policy,
                                        task(
                                                "dispatch.conflict.other",
                                                () ->
                                                        context -> {
                                                            assertTrue(
                                                                    otherReady.await(
                                                                            5, TimeUnit.SECONDS));
                                                            others.incrementAndGet();
                                                            context.requestGraphEvolution(
                                                                    GraphEvolutionRequest.patch(
                                                                            "dispatch.other",
                                                                            0,
                                                                            otherPatch));
                                                        }))
                                .build());
        var job = MerakJob.of("dispatch.conflict", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        1,
                        4096,
                        4096,
                        1);
        try (var runtime =
                new Runtime(
                        CONFIG, queuedTargetWorkers(3, beforeClaim, workerRelease), dispatcher)) {
            var run = runtime.submit(job);
            try {
                eventually(() -> permissions.get() == 1);
                otherReady.countDown();
                eventually(() -> run.index().topologySnapshots().get("/").revision() == 1);
                var image = runtime.checkpoint(run);
                assertEquals(
                        1,
                        CheckpointValues.number(
                                CheckpointValues.object(CheckpointValues.get(image, "resources")),
                                "reservedNodes"));
                stored = persisted(run, image);
                assertEquals(0, replacements.get());
                assertEquals(0, oldCalls.get());
            } finally {
                workerRelease.countDown();
                otherReady.countDown();
            }
            runtime.cancel(run);
            runtime.released();
        } finally {
            workerRelease.countDown();
            otherReady.countDown();
        }
        permissionGate.set(new CountDownLatch(1));
        try (var runtime = new Runtime()) {
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            eventually(() -> permissions.get() == 2);
            assertEquals(5, runtime.resources.snapshot(0).admittedNodes());
            permissionGate.get().countDown();
            var result = run.result().get(5, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertEquals(
                    GraphEvolutionException.Reason.REVISION_CONFLICT,
                    assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
            runtime.released();
        } finally {
            permissionGate.get().countDown();
        }
        assertEquals(1, sources.get());
        assertEquals(1, others.get());
        assertEquals(0, oldCalls.get());
        assertEquals(0, replacements.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"allow", "deny", "cancel", "permission_expired", "hold_expired"})
    void aConfirmedInternalRevocationAndItsReservationSurviveTwoOwnersAtBeforeCommit(String ending)
            throws Exception {
        var sourceCalls = new AtomicInteger();
        var oldCalls = new AtomicInteger();
        var replacements = new AtomicInteger();
        var permissions = new AtomicInteger();
        var beforeClaim = new CountDownLatch(1);
        var workerRelease = new CountDownLatch(1);
        var permissionGate = new AtomicReference<>(new CountDownLatch(1));
        var permissionAllowed = new AtomicBoolean(true);
        var workers = queuedTargetWorkers(2, beforeClaim, workerRelease);
        var reference = new TaskReference("dispatch.replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("dispatch.permission", "1"),
                        ending.equals("permission_expired")
                                ? Duration.ofSeconds(2)
                                : Duration.ofSeconds(10),
                        Optional.empty(),
                        request -> {
                            if (request.stage()
                                    == GraphEvolutionAuthorization.Stage.BEFORE_COMMIT) {
                                permissions.incrementAndGet();
                                permissionGate.get().await();
                            }
                            return permissionAllowed.get();
                        });
        var capability =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .authorization(authorization);
        if (ending.equals("hold_expired"))
            capability.holdLimits(new GraphEvolutionHoldLimits(2, 4, 4, Duration.ofSeconds(2)));
        var policy = capability.build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("source"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                reference.type(),
                                                                "version",
                                                                reference.version())))))
                        .build();
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .evolvingNode(
                                        "source",
                                        List.of(),
                                        policy,
                                        task(
                                                "dispatch.source",
                                                () ->
                                                        context -> {
                                                            assertTrue(
                                                                    beforeClaim.await(
                                                                            5, TimeUnit.SECONDS));
                                                            sourceCalls.incrementAndGet();
                                                            context.requestGraphEvolution(
                                                                    GraphEvolutionRequest.patch(
                                                                            "dispatch.restore",
                                                                            0,
                                                                            patch));
                                                        }))
                                .node(
                                        "target",
                                        List.of(),
                                        task(
                                                "dispatch.old",
                                                () -> context -> oldCalls.incrementAndGet()))
                                .build());
        var job = MerakJob.of("dispatch.restore", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        Values originalClock;
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        1,
                        4096,
                        4096,
                        1);
        try (var runtime = new Runtime(CONFIG, workers, dispatcher)) {
            var run = runtime.submit(job);
            try {
                assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
                eventually(() -> permissions.get() == 1);
                var image = runtime.checkpoint(run);
                originalClock =
                        CheckpointValues.object(
                                CheckpointValues.list(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                CheckpointValues.object(
                                                                        CheckpointValues.list(
                                                                                        image,
                                                                                        "controls")
                                                                                .get(0)),
                                                                "state")),
                                                "authorizationDeadline")
                                        .get(0));
                assertEquals(
                        1,
                        CheckpointValues.number(
                                CheckpointValues.object(CheckpointValues.get(image, "resources")),
                                "reservedNodes"));
                try (var review = new Runtime()) {
                    var before = review.resources.snapshot(0);
                    for (var invalid : invalidConfirmedDispatchImages(image)) {
                        assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        RunController.restoreSubmission(
                                                review.fresh(run.submission().id(), job),
                                                invalid,
                                                2,
                                                CONFIG,
                                                (restoredState, ignored) -> {}));
                        assertEquals(before, review.resources.snapshot(0));
                    }
                }
                stored = persisted(run, image);
                assertEquals(0, oldCalls.get());
                assertEquals(0, replacements.get());
            } finally {
                workerRelease.countDown();
            }
            runtime.cancel(run);
            runtime.released();
        } finally {
            workerRelease.countDown();
        }
        for (int turn = 0; turn < 2; turn++) {
            permissionGate.set(new CountDownLatch(1));
            int expected = turn + 2;
            boolean expired = turn == 1 && ending.endsWith("expired");
            if (expired) Thread.sleep(2200);
            try (var runtime = new Runtime()) {
                var run =
                        runtime.restore(
                                job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                if (expired) {
                    var result = run.result().get(5, TimeUnit.SECONDS);
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertEquals(
                            ending.equals("hold_expired")
                                    ? GraphEvolutionException.Reason.HOLD_EXPIRED
                                    : GraphEvolutionException.Reason.DEADLINE,
                            assertInstanceOf(GraphEvolutionException.class, result.cause())
                                    .reason());
                    assertEquals(2, permissions.get());
                    runtime.released();
                    continue;
                }
                eventually(() -> permissions.get() == expected);
                assertEquals(1, sourceCalls.get());
                assertEquals(0, oldCalls.get());
                assertEquals(0, replacements.get());
                assertEquals(3, runtime.resources.snapshot(0).admittedNodes());
                var image = runtime.checkpoint(run);
                var control =
                        CheckpointValues.object(
                                CheckpointValues.get(
                                        CheckpointValues.object(
                                                CheckpointValues.list(image, "controls").get(0)),
                                        "state"));
                var clock =
                        CheckpointValues.object(
                                CheckpointValues.list(control, "authorizationDeadline").get(0));
                assertFalse(
                        Instant.parse((String) CheckpointValues.list(clock, "expiresAt").get(0))
                                .isAfter(
                                        Instant.parse(
                                                (String)
                                                        CheckpointValues.list(
                                                                        originalClock, "expiresAt")
                                                                .get(0))));
                assertTrue(
                        CheckpointValues.number(clock, "remainingNanos")
                                <= CheckpointValues.number(originalClock, "remainingNanos"));
                if (turn == 0) {
                    stored = persisted(run, image, 2);
                    runtime.cancel(run);
                } else if (ending.equals("cancel")) runtime.cancel(run);
                else {
                    permissionAllowed.set(!ending.equals("deny"));
                    permissionGate.get().countDown();
                    var result = run.result().get(5, TimeUnit.SECONDS);
                    assertEquals(
                            ending.equals("allow")
                                    ? MerakJobResult.Status.SUCCEEDED
                                    : MerakJobResult.Status.FAILED,
                            result.status());
                    if (ending.equals("deny"))
                        assertEquals(
                                GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                }
                runtime.released();
            } finally {
                permissionGate.get().countDown();
            }
        }
        assertEquals(1, sourceCalls.get());
        assertEquals(0, oldCalls.get());
        assertEquals(ending.equals("allow") ? 1 : 0, replacements.get());
    }

    private static long stopValidations(StoredRun run) {
        var resources =
                CheckpointValues.object(CheckpointValues.get(storedOwner(run), "resources"));
        return EvolutionBudget.restore(
                        CheckpointValues.object(CheckpointValues.get(resources, "evolution")))
                .snapshot(run.runId(), 0, 0, 0, false)
                .validationAttempts();
    }

    private static String storedStopPhase(StoredRun run) {
        var evolution =
                CheckpointValues.object(CheckpointValues.get(storedOwner(run), "evolution"));
        var holds = CheckpointValues.object(CheckpointValues.get(evolution, "holds"));
        var live = CheckpointValues.list(holds, "active");
        return live.isEmpty()
                ? "CLOSED"
                : CheckpointValues.text(CheckpointValues.object(live.get(0)), "stopPhase");
    }

    private static boolean hasStopPhase(StoredRun run, String phase) {
        var evolution = storedOwner(run).get("evolution");
        if (evolution.isEmpty()) return false;
        var holds = CheckpointValues.object(evolution.orElseThrow()).get("holds");
        if (holds.isEmpty()) return false;
        var data = CheckpointValues.object(holds.orElseThrow());
        return CheckpointValues.list(data, "active").stream()
                .map(CheckpointValues::object)
                .anyMatch(live -> CheckpointValues.text(live, "stopPhase").equals(phase));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"read", "write", "read_mixed", "write_mixed", "nested_read", "nested_write"})
    void firstStopIntentWithLostCommitResponseSurvivesTwoPublicOwnersWithoutOldTaskReplay(
            String scenario) throws Exception {
        boolean write = scenario.contains("write"),
                mixed = scenario.endsWith("mixed"),
                nested = scenario.startsWith("nested");
        var entered = new CompletableFuture<Void>();
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var beforeClaim = new CountDownLatch(1);
        var queuedRelease = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        var planners = new AtomicInteger();
        var receipts = new AtomicInteger();
        var replacements = new AtomicInteger();
        var original = new AtomicReference<AttemptIdentity>();
        var queries = new CopyOnWriteArrayList<CompletableFuture<StopRecoveryStatus>>();
        var reference = new TaskReference("public.stop.lost.original", "1");
        var replacement = new TaskReference("public.stop.lost.next", "1");
        ExecutionStopRecoveryTaskFactory factory =
                new ExecutionStopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    original.set(context.attemptIdentity());
                                    context.onCancellation(
                                            context.control()::acknowledgeCancellation);
                                    context.state()
                                            .compareAndSet(
                                                    "public.stop.lost.intent",
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS);
                                    entered.complete(null);
                                    while (release.getCount() != 0)
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                    return CompletableFuture.completedFuture(TaskOutcome.empty());
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(original.get(), request.attempt());
                        assertEquals(1, request.execution().orElseThrow().workers());
                        assertEquals(
                                original.get().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("public.stop.lost.intent")
                                        .data()
                                        .require("attempt", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        context.onCancellation(context::acknowledgeCancellation);
                        var response = new CompletableFuture<StopRecoveryStatus>();
                        queries.add(response);
                        return response;
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory)
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patchBuilder =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                "1")))));
        if (mixed)
            patchBuilder.replaceNode(
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    "queued",
                                    "dependsOn",
                                    List.of("planner"),
                                    "tasks",
                                    List.of(Map.of("type", replacement.type(), "version", "1")))));
        var patch = patchBuilder.build();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    planners.incrementAndGet();
                                    if (mixed) assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
                                    return entered.thenCompose(
                                                    value ->
                                                            context.evolution()
                                                                    .prepareEvolution(
                                                                            PrepareEvolutionRequest
                                                                                    .stopping(
                                                                                            0,
                                                                                            mixed
                                                                                                    ? Set
                                                                                                            .of(
                                                                                                                    "target",
                                                                                                                    "queued")
                                                                                                    : Set
                                                                                                            .of(
                                                                                                                    "target"),
                                                                                            Duration
                                                                                                    .ofSeconds(
                                                                                                            20))))
                                            .thenApply(
                                                    hold -> {
                                                        receipts.incrementAndGet();
                                                        return TaskOutcome.evolving(
                                                                Values.empty(),
                                                                Values.empty(),
                                                                GraphEvolutionRequest.patch(
                                                                        "public.stop.lost.patch",
                                                                        hold,
                                                                        patch));
                                                    });
                                };
        var plannerRef = new TaskReference("public.stop.lost.planner", "1");
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var builder = ActorAgentGraph.builder();
        if (nested) {
            var body =
                    ActorAgentGraph.builder()
                            .node("leaf", List.of(), tasks.bind(reference, Values.empty()))
                            .build();
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            body,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    task(
                            "public.stop.lost.parent",
                            () ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "items",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty()))))));
        } else builder.node("target", List.of(), tasks.bind(reference, Values.empty()));
        if (mixed) {
            var queuedRef = new TaskReference("public.stop.lost.queued", "1");
            ResumableTaskFactory queued = ignored -> context -> queuedCalls.incrementAndGet();
            builder.node(
                    "admit",
                    List.of(),
                    task(
                            "public.stop.lost.admit",
                            () -> context -> entered.get(5, TimeUnit.SECONDS)));
            builder.node(
                    "queued",
                    List.of("admit"),
                    new TaskRegistry()
                            .registerVersion(
                                    new TaskDescriptor(
                                            queuedRef,
                                            ConfigurationSchema.anyObject(),
                                            TaskDescriptor.Effect.WRITE,
                                            TaskDescriptor.Recovery.RECONCILE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    queued)
                            .bind(queuedRef, Values.empty()));
        }
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "public.stop.lost",
                                "1",
                                "handlers.1",
                                builder.evolvingNode("planner", List.of(), policy, plannerBinding)
                                        .build(),
                                null)
                        .graph();
        var pool =
                mixed
                        ? queuedTargetWorkers(4, 4, beforeClaim, queuedRelease)
                        : Runtime.pool(2, "public-stop-original");
        var originalConfiguration =
                CONFIG.toBuilder().workerThreads(mixed ? 4 : 2).workerExecutor(pool).build();
        try (var store = new StopCommitStore();
                var first =
                        MerakEngine.createAndStart(
                                originalConfiguration.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            try {
                store.failAfter.set(commit -> hasStopPhase(commit.next(), "STOPPING"));
                var handle =
                        first.submitDurable(
                                        MerakJob.of("public.stop.lost", graph)
                                                .withTimeout(Duration.ofSeconds(25)))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                var failed =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        handle.completion()
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertInstanceOf(DurabilityException.class, failed.getCause());
                var saved = store.load(handle.id()).orElseThrow();
                assertTrue(hasStopPhase(saved, "STOPPING"));
                var firstHold =
                        CheckpointValues.object(
                                CheckpointValues.list(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                CheckpointValues.object(
                                                                        CheckpointValues.get(
                                                                                storedOwner(saved),
                                                                                "evolution")),
                                                                "holds")),
                                                "active")
                                        .get(0));
                var expires = Instant.parse(CheckpointValues.text(firstHold, "expiresAt"));
                var tokens = new HashSet<UUID>();
                tokens.add(UUID.fromString(CheckpointValues.text(firstHold, "leaseId")));
                assertTrue(
                        CheckpointValues.list(storedOwner(saved), "active").stream()
                                .map(CheckpointValues::object)
                                .map(
                                        row ->
                                                CheckpointValues.attempt(
                                                        CheckpointValues.get(
                                                                CheckpointValues.object(
                                                                        CheckpointValues.get(
                                                                                row, "activation")),
                                                                "attempt")))
                                .noneMatch(
                                        attempt ->
                                                attempt.equals(original.get())
                                                        || attempt.node()
                                                                .nodeId()
                                                                .equals("target")));
                assertEquals(mixed ? 2 : 1, pool.getActiveCount());
                assertEquals(0, receipts.get());
                assertEquals(0, queuedCalls.get());
                if (mixed)
                    assertEquals(
                            10,
                            CheckpointValues.number(
                                    CheckpointValues.object(
                                            CheckpointValues.get(
                                                    CheckpointValues.object(
                                                            CheckpointValues.get(
                                                                    storedOwner(saved),
                                                                    "evolution")),
                                                    "holds")),
                                    "formatVersion"));
                for (int turn = 0; turn < 2; turn++)
                    try (var engine =
                            MerakEngine.createAndStart(
                                    CONFIG.toBuilder()
                                            .extensions(new ExtensionRegistry())
                                            .durability(DurabilityOptions.using(store, graphs))
                                            .build())) {
                        var resumed =
                                engine.resume(handle.id())
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS);
                        int expected = turn + 1;
                        eventually(
                                () -> queries.size() == expected && planners.get() == expected + 1);
                        assertEquals(1, calls.get());
                        assertEquals(0, receipts.get());
                        var held =
                                resumed.topologySnapshots()
                                        .get("/")
                                        .holds()
                                        .values()
                                        .iterator()
                                        .next();
                        assertEquals(expires, held.expiresAt());
                        assertTrue(tokens.add(held.leaseId()));
                        assertEquals(
                                expected + 1,
                                stopValidations(store.load(handle.id()).orElseThrow()));
                        if (mixed) {
                            var current =
                                    CheckpointValues.object(
                                            CheckpointValues.list(
                                                            CheckpointValues.object(
                                                                    CheckpointValues.get(
                                                                            CheckpointValues.object(
                                                                                    CheckpointValues
                                                                                            .get(
                                                                                                    storedOwner(
                                                                                                            store.load(
                                                                                                                            handle
                                                                                                                                    .id())
                                                                                                                    .orElseThrow()),
                                                                                                    "evolution")),
                                                                            "holds")),
                                                            "active")
                                                    .get(0));
                            assertEquals(1, CheckpointValues.list(current, "stopPending").size());
                            assertTrue(CheckpointValues.list(current, "dispatchPending").isEmpty());
                            assertEquals(1, CheckpointValues.list(current, "stopProofs").size());
                        }
                        if (turn == 0)
                            engine.suspend(handle.id())
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                        else {
                            queries.get(0).complete(StopRecoveryStatus.EFFECT_OBSERVED);
                            assertEquals(0, receipts.get());
                            queries.get(1).complete(StopRecoveryStatus.PENDING);
                            eventually(() -> queries.size() == 3);
                            assertEquals(mixed ? 2 : 1, pool.getActiveCount());
                            assertEquals(4, stopValidations(store.load(handle.id()).orElseThrow()));
                            release.countDown();
                            eventually(() -> pool.getActiveCount() == (mixed ? 1 : 0));
                            queries.get(2).complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                            var result =
                                    resumed.completion()
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS);
                            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                            assertEquals(mixed ? 2 : 1, replacements.get());
                            assertEquals(1, receipts.get());
                            assertEquals(1, calls.get());
                            assertEquals(0, queuedCalls.get());
                        }
                    }
            } finally {
                release.countDown();
                queuedRelease.countDown();
            }
        } finally {
            release.countDown();
            queuedRelease.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void firstPublicDurableStopConfirmsIntentBeforeCancellationAndProofBeforeReply(boolean write)
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var receipts = new AtomicInteger();
        var replacements = new AtomicInteger();
        var queries = new AtomicInteger();
        var original = new AtomicReference<AttemptIdentity>();
        var reference = new TaskReference("public.stop.original", "1");
        var replacement = new TaskReference("public.stop.next", "1");
        ExecutionStopRecoveryTaskFactory factory =
                new ExecutionStopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    original.set(context.attemptIdentity());
                                    context.onCancellation(
                                            () -> {
                                                context.control().acknowledgeCancellation();
                                                cancelled.countDown();
                                            });
                                    context.state()
                                            .compareAndSet(
                                                    "public.stop.intent",
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS);
                                    entered.complete(null);
                                    while (release.getCount() != 0)
                                        try {
                                            release.await();
                                        } catch (InterruptedException ignored) {
                                        }
                                    return CompletableFuture.completedFuture(TaskOutcome.empty());
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(
                                original.get().id().toString(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("public.stop.intent")
                                        .data()
                                        .require("attempt", String.class));
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        return CompletableFuture.completedFuture(StopRecoveryStatus.UNKNOWN);
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory)
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> replacements.incrementAndGet());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(replacement)
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("planner"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                replacement.type(),
                                                                "version",
                                                                "1")))))
                        .build();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context ->
                                        entered.thenCompose(
                                                        value ->
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .stopping(
                                                                                                0,
                                                                                                Set
                                                                                                        .of(
                                                                                                                "target"),
                                                                                                Duration
                                                                                                        .ofSeconds(
                                                                                                                15))))
                                                .thenApply(
                                                        hold -> {
                                                            receipts.incrementAndGet();
                                                            return TaskOutcome.evolving(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    GraphEvolutionRequest.patch(
                                                                            "public.stop.patch",
                                                                            hold,
                                                                            patch));
                                                        });
        var plannerRef = new TaskReference("public.stop.planner", "1");
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "public.stop",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "target",
                                                List.of(),
                                                tasks.bind(reference, Values.empty()))
                                        .evolvingNode("planner", List.of(), policy, plannerBinding)
                                        .build(),
                                null)
                        .graph();
        try (var store = new StopCommitStore()) {
            var intent = store.block(commit -> hasStopPhase(commit.next(), "STOPPING"));
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                try {
                    var handle =
                            engine.submitDurable(
                                            MerakJob.of("public.stop", graph)
                                                    .withTimeout(Duration.ofSeconds(25)))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                    intent.await();
                    assertEquals(1, cancelled.getCount());
                    assertEquals(0, receipts.get());
                    assertEquals(0, replacements.get());
                    assertFalse(hasStopPhase(store.load(handle.id()).orElseThrow(), "STOPPING"));
                    var effects =
                            AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(
                                                    storedOwner(intent.observed.get().next()),
                                                    "effectHistory")),
                                    CONFIG.maxAttemptsPerRun());
                    assertEquals(
                            1,
                            CheckpointValues.number(
                                    effects.entries().get(original.get()).local(), "workers"));
                    var proof = store.block(commit -> hasStopPhase(commit.next(), "CONFIRMED"));
                    intent.open();
                    try {
                        assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                        assertEquals(0, receipts.get());
                        assertEquals(0, replacements.get());
                        release.countDown();
                        proof.await();
                        assertEquals(0, receipts.get());
                        assertEquals(0, replacements.get());
                        assertTrue(hasStopPhase(store.load(handle.id()).orElseThrow(), "STOPPING"));
                    } finally {
                        proof.open();
                    }
                    var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(1, receipts.get());
                    assertEquals(1, replacements.get());
                    assertEquals(1, calls.get());
                    assertEquals(0, queries.get());
                } finally {
                    intent.open();
                    release.countDown();
                }
            }
        } finally {
            release.countDown();
        }
    }

    private static StopSeed stopSeed(StopCommitStore store) throws Exception {
        return stopSeed(store, false, 1, Duration.ofSeconds(15));
    }

    private static StopSeed stopSeed(
            StopCommitStore store, boolean write, int targets, Duration ttl) throws Exception {
        var entered = new ConcurrentHashMap<String, CompletableFuture<Void>>();
        var cancelled = new CountDownLatch(targets);
        var sdks = new ConcurrentHashMap<String, CompletableFuture<TaskOutcome>>();
        var controls = new ConcurrentHashMap<String, AsyncTaskControl>();
        var responses = new LinkedHashMap<String, CompletableFuture<StopRecoveryStatus>>();
        var targetQueries = new LinkedHashMap<String, AtomicInteger>();
        for (int i = 0; i < targets; i++) {
            var name = i == 0 ? "target" : "target" + (i + 1);
            entered.put(name, new CompletableFuture<>());
            sdks.put(name, new CompletableFuture<>());
            responses.put(name, new CompletableFuture<>());
            targetQueries.put(name, new AtomicInteger());
        }
        var sdkCalls = new AtomicInteger();
        var queries = new AtomicInteger();
        var receipts = new AtomicInteger();
        var sdkRef = new TaskReference("commit.sdk", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    var name = context.attemptIdentity().node().nodeId();
                                    sdkCalls.incrementAndGet();
                                    controls.put(name, context.control());
                                    context.onCancellation(cancelled::countDown);
                                    return context.state()
                                            .compareAndSet(
                                                    "commit.intent." + name,
                                                    0,
                                                    Values.of(
                                                            "attempt",
                                                            context.attemptIdentity()
                                                                    .id()
                                                                    .toString()))
                                            .thenCompose(
                                                    ignored -> {
                                                        entered.get(name).complete(null);
                                                        return sdks.get(name);
                                                    });
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        var state =
                                request.checkpoint()
                                        .taskStates()
                                        .get("commit.intent." + request.attempt().node().nodeId());
                        if (state == null
                                || !state.data()
                                        .require("attempt", String.class)
                                        .equals(request.attempt().id().toString()))
                            throw new IllegalArgumentException("Missing original SDK intent");
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        var name = context.request().attempt().node().nodeId();
                        queries.incrementAndGet();
                        targetQueries.get(name).incrementAndGet();
                        context.onCancellation(context::acknowledgeCancellation);
                        return responses.get(name);
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        sdkRef,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.RECONCILE,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context ->
                                        CompletableFuture.allOf(
                                                        entered.values()
                                                                .toArray(CompletableFuture[]::new))
                                                .thenCompose(
                                                        value ->
                                                                context.evolution()
                                                                        .prepareEvolution(
                                                                                PrepareEvolutionRequest
                                                                                        .stopping(
                                                                                                0,
                                                                                                responses
                                                                                                        .keySet(),
                                                                                                ttl)))
                                                .thenApply(
                                                        hold -> {
                                                            receipts.incrementAndGet();
                                                            return TaskOutcome.waiting(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    request(
                                                                            Duration.ofSeconds(
                                                                                    15)));
                                                        });
        var plannerRef = new TaskReference("commit.planner", "1");
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var builder = ActorAgentGraph.builder();
        for (var name : responses.keySet())
            builder.node(name, List.of(), tasks.bind(sdkRef, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "commit.stop",
                                "1",
                                "handlers.1",
                                builder.evolvingNode("planner", List.of(), policy, plannerBinding)
                                        .build(),
                                null)
                        .graph();
        var job = MerakJob.of("commit.stop", graph).withTimeout(Duration.ofSeconds(25));
        UUID id;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            id = run.submission().id();
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            Values image = null;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (image == null)
                try {
                    image = runtime.checkpoint(run);
                } catch (ExecutionException notQuiescent) {
                    assertInstanceOf(InvalidCheckpointException.class, notQuiescent.getCause());
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            assertTrue(
                    store.create(
                            new StoredRun(
                                    id,
                                    0,
                                    1,
                                    job.graphReference().orElseThrow(),
                                    DurableRunSession.CODEC,
                                    Instant.now(),
                                    Optional.empty(),
                                    RunState.valueOf(CheckpointValues.text(image, "runState")),
                                    true,
                                    Values.copyOf(
                                            Map.of(
                                                    "formatVersion",
                                                    2,
                                                    "execution",
                                                    merak.runtime.ExecutionDescriptor.selected(
                                                                    merak.runtime.BackendId.AKKA,
                                                                    "platform",
                                                                    merak.MerakConfigurator
                                                                            .defaultConf()
                                                                            .executionProfileCatalog(),
                                                                    merak.runtime
                                                                            .ExecutionDescriptor
                                                                            .SelectionReason
                                                                            .ENGINE_DEFAULT)
                                                            .toValues()
                                                            .asMap(),
                                                    "owner",
                                                    image.asMap(),
                                                    "terminal",
                                                    List.of())))));
            runtime.cancel(run);
            for (var control : controls.values()) assertTrue(control.acknowledgeCancellation());
            sdks.values().forEach(sdk -> sdk.complete(TaskOutcome.empty()));
            runtime.released();
        }
        return new StopSeed(job, graphs, id, sdkCalls, queries, receipts, responses, targetQueries);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void durableStopAdmissionAndConfirmationReceiptsWaitForTheirOwnStoreCommit(boolean write)
            throws Exception {
        try (var store = new StopCommitStore()) {
            var seed = stopSeed(store, write, 1, Duration.ofSeconds(15));
            var admission = store.block(commit -> stopValidations(commit.next()) > 1);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                JobHandle handle;
                try {
                    handle =
                            engine.resume(seed.runId())
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                    admission.await();
                    assertEquals(0, seed.queries().get());
                    assertEquals(0, seed.receipts().get());
                    assertEquals(1, stopValidations(store.load(seed.runId()).orElseThrow()));
                } finally {
                    admission.open();
                }
                eventually(() -> seed.queries().get() == 1);
                var proof =
                        store.block(commit -> storedStopPhase(commit.next()).equals("CONFIRMED"));
                try {
                    seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                    proof.await();
                    assertEquals(0, seed.receipts().get());
                    assertEquals(
                            "STOPPING", storedStopPhase(store.load(seed.runId()).orElseThrow()));
                    assertEquals(
                            PreparedEvolution.StopPhase.STOPPING,
                            handle.topologySnapshots()
                                    .get("/")
                                    .holds()
                                    .values()
                                    .iterator()
                                    .next()
                                    .stopPhase());
                } finally {
                    proof.open();
                }
                eventually(
                        () ->
                                seed.receipts().get() == 1
                                        && handle.waitSnapshots().values().stream()
                                                .anyMatch(
                                                        wait ->
                                                                wait.phase()
                                                                        == WaitSnapshot.Phase
                                                                                .WAITING));
                assertEquals(1, seed.sdkCalls().get());
                assertEquals(1, seed.queries().get());
                assertEquals("CONFIRMED", storedStopPhase(store.load(seed.runId()).orElseThrow()));
                var wait =
                        handle.waitSnapshots().values().stream()
                                .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                                .findFirst()
                                .orElseThrow();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
                assertTrue(handle.await().isSucceed());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"admission_before", "admission_after", "proof_before", "proof_after"})
    void durableStopCommitFailureNeverPublishesReceiptAndTakeoverReusesOnlyStoredProof(
            String scenario) throws Exception {
        try (var store = new StopCommitStore()) {
            var seed = stopSeed(store);
            boolean proof = scenario.startsWith("proof"), after = scenario.endsWith("after");
            Predicate<StoreCommit> fail =
                    commit ->
                            proof
                                    ? storedStopPhase(commit.next()).equals("CONFIRMED")
                                    : stopValidations(commit.next()) > 1;
            if (!proof) (after ? store.failAfter : store.failBefore).set(fail);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (proof) {
                    eventually(() -> seed.queries().get() == 1);
                    (after ? store.failAfter : store.failBefore).set(fail);
                    seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                }
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        handle.completion()
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.UNKNOWN_COMMIT,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertEquals(proof ? 1 : 0, seed.queries().get());
                assertEquals(0, seed.receipts().get());
                assertEquals(1, seed.sdkCalls().get());
                assertEquals(
                        proof && after ? "CONFIRMED" : "STOPPING",
                        storedStopPhase(store.load(seed.runId()).orElseThrow()));
            }
            int queries = seed.queries().get();
            seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(
                        () ->
                                seed.receipts().get() == 1
                                        && handle.waitSnapshots().values().stream()
                                                .anyMatch(
                                                        wait ->
                                                                wait.phase()
                                                                        == WaitSnapshot.Phase
                                                                                .WAITING));
                assertEquals(queries + (proof && after ? 0 : 1), seed.queries().get());
                assertEquals(1, seed.sdkCalls().get());
                finishStopSeed(handle);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "admission_cancel",
                "admission_suspend",
                "admission_expire",
                "proof_cancel",
                "proof_suspend",
                "proof_expire"
            })
    void durableStopCommitCannotGrantPermissionAfterCancellationSuspensionOrExpiry(String scenario)
            throws Exception {
        try (var store = new StopCommitStore()) {
            boolean proof = scenario.startsWith("proof");
            var seed = stopSeed(store, false, 1, Duration.ofSeconds(5));
            var gate = proof ? null : store.block(commit -> stopValidations(commit.next()) > 1);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (proof) {
                    eventually(() -> seed.queries().get() == 1);
                    gate =
                            store.block(
                                    commit -> storedStopPhase(commit.next()).equals("CONFIRMED"));
                    seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                }
                CompletableFuture<Void> suspended = null;
                try {
                    gate.await();
                    assertEquals(0, seed.receipts().get());
                    if (scenario.endsWith("cancel")) assertTrue(handle.cancel());
                    else if (scenario.endsWith("suspend"))
                        suspended = engine.suspend(handle.id()).toCompletableFuture();
                    else {
                        var holds =
                                CheckpointValues.object(
                                        CheckpointValues.get(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                storedOwner(
                                                                        store.load(seed.runId())
                                                                                .orElseThrow()),
                                                                "evolution")),
                                                "holds"));
                        var live =
                                CheckpointValues.object(
                                        CheckpointValues.list(holds, "active").get(0));
                        long remaining =
                                Duration.between(
                                                Instant.now(),
                                                Instant.parse(
                                                        CheckpointValues.text(live, "expiresAt")))
                                        .toMillis();
                        if (remaining > 0) Thread.sleep(remaining + 30);
                    }
                } finally {
                    gate.open();
                }
                if (suspended != null) {
                    suspended.get(7, TimeUnit.SECONDS);
                    assertTrue(store.load(seed.runId()).orElseThrow().suspended());
                }
                if (scenario.endsWith("cancel"))
                    assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                else if (scenario.endsWith("expire"))
                    assertEquals(
                            MerakJobResult.Status.FAILED,
                            handle.completion()
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                                    .status());
                else
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
                assertEquals(0, seed.receipts().get());
                assertEquals(proof ? 1 : 0, seed.queries().get());
                assertEquals(1, seed.sdkCalls().get());
            }
        }
    }

    @Test
    void durablePartialStopProofIsCommittedBeforeTakeoverAndOnlyUnresolvedTargetIsQueried()
            throws Exception {
        try (var store = new StopCommitStore()) {
            var seed = stopSeed(store, true, 2, Duration.ofSeconds(15));
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(() -> seed.queries().get() == 2);
                var gate =
                        store.block(
                                commit -> {
                                    var evolution =
                                            CheckpointValues.object(
                                                    CheckpointValues.get(
                                                            storedOwner(commit.next()),
                                                            "evolution"));
                                    var holds =
                                            CheckpointValues.object(
                                                    CheckpointValues.get(evolution, "holds"));
                                    var live = CheckpointValues.list(holds, "active");
                                    return !live.isEmpty()
                                            && CheckpointValues.list(
                                                                    CheckpointValues.object(
                                                                            live.get(0)),
                                                                    "stopProofs")
                                                            .size()
                                                    == 1;
                                });
                try {
                    seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                    gate.await();
                    assertEquals(0, seed.receipts().get());
                } finally {
                    gate.open();
                }
                engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var holds =
                        CheckpointValues.object(
                                CheckpointValues.get(
                                        CheckpointValues.object(
                                                CheckpointValues.get(
                                                        storedOwner(
                                                                store.load(seed.runId())
                                                                        .orElseThrow()),
                                                        "evolution")),
                                        "holds"));
                var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
                assertEquals(1, CheckpointValues.list(live, "stopProofs").size());
                assertEquals(1, CheckpointValues.list(live, "stopPending").size());
            }
            seed.responses().get("target2").complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(
                        () ->
                                seed.receipts().get() == 1
                                        && handle.waitSnapshots().values().stream()
                                                .anyMatch(
                                                        wait ->
                                                                wait.phase()
                                                                        == WaitSnapshot.Phase
                                                                                .WAITING));
                assertEquals(1, seed.targetQueries().get("target").get());
                assertEquals(2, seed.targetQueries().get("target2").get());
                assertEquals(2, seed.sdkCalls().get());
                finishStopSeed(handle);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timedOutStopCommitCannotPublishLateReceiptOrStartUncommittedQuery(boolean proof)
            throws Exception {
        try (var store = new StopCommitStore()) {
            var seed = stopSeed(store);
            var gate = proof ? null : store.block(commit -> stopValidations(commit.next()) > 1);
            var options =
                    new DurabilityOptions(
                            store, seed.graphs(), 2, 32, 64, 128, Duration.ofSeconds(1));
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (proof) {
                    eventually(() -> seed.queries().get() == 1);
                    gate =
                            store.block(
                                    commit -> storedStopPhase(commit.next()).equals("CONFIRMED"));
                    seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                }
                try {
                    gate.await();
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            handle.completion()
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertEquals(
                            DurabilityException.Reason.UNKNOWN_COMMIT,
                            assertInstanceOf(DurabilityException.class, failure.getCause())
                                    .reason());
                    assertEquals(0, seed.receipts().get());
                    assertEquals(proof ? 1 : 0, seed.queries().get());
                } finally {
                    gate.open();
                }
                eventually(
                        () ->
                                proof
                                        ? storedStopPhase(store.load(seed.runId()).orElseThrow())
                                                .equals("CONFIRMED")
                                        : stopValidations(store.load(seed.runId()).orElseThrow())
                                                > 1);
                assertEquals(0, seed.receipts().get());
                assertEquals(proof ? 1 : 0, seed.queries().get());
            }
            seed.response().complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, seed.graphs()))
                                    .build())) {
                var handle =
                        engine.resume(seed.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(
                        () ->
                                seed.receipts().get() == 1
                                        && handle.waitSnapshots().values().stream()
                                                .anyMatch(
                                                        wait ->
                                                                wait.phase()
                                                                        == WaitSnapshot.Phase
                                                                                .WAITING));
                assertEquals(1, seed.queries().get());
                assertEquals(1, seed.sdkCalls().get());
                finishStopSeed(handle);
            }
        }
    }

    private static void finishStopSeed(JobHandle handle) throws Exception {
        var wait =
                handle.waitSnapshots().values().stream()
                        .filter(value -> value.phase() == WaitSnapshot.Phase.WAITING)
                        .findFirst()
                        .orElseThrow();
        assertEquals(
                EventReceipt.Status.ACCEPTED,
                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
        assertTrue(handle.await().isSucceed());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "retry_read",
                "retry_write",
                "event_read",
                "event_write",
                "nested_read",
                "nested_write",
                "legacy_read",
                "legacy_write"
            })
    void
            restoredHistoricalEffectsKeepCompletedWritesAndAllowProvenReadsAcrossRetryEventAndChildControl(
                    String scenario) throws Exception {
        boolean write = scenario.endsWith("write"),
                nested = scenario.startsWith("nested"),
                event = nested || scenario.startsWith("event"),
                legacy = scenario.startsWith("legacy");
        var calls = new AtomicInteger();
        var access = new AtomicReference<>(new CompletableFuture<GraphEvolutionAccess>());
        var pending = new CompletableFuture<TaskOutcome>();
        var sdkRef = new TaskReference("history.sdk", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        sdkRef,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.empty());
                                                });
        var fail =
                task(
                        "history.fail",
                        () ->
                                new Task() {
                                    @Override
                                    public void execute(merak.api.MerakTaskContext context)
                                            throws Exception {
                                        throw new RetryableTaskException(
                                                "retry after SDK returned");
                                    }
                                });
        var plannerRef = new TaskReference("history.planner", "1");
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                context -> {
                                    access.get().complete(context.evolution());
                                    return pending;
                                };
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(15),
                        1,
                        0,
                        Duration.ofSeconds(25),
                        Set.of(RetryPolicy.FailureKind.TRANSIENT));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var waitTask =
                task(
                        "history.wait",
                        () -> context -> context.requestEventWait(request(Duration.ofSeconds(20))));
        var builder = ActorAgentGraph.builder();
        if (nested)
            builder.fanOutNode(
                    "target",
                    List.of(),
                    new FanOutDefinition(
                            "children",
                            ActorAgentGraph.builder()
                                    .node(
                                            "sdk",
                                            List.of(),
                                            tasks.bind(sdkRef, Values.empty()),
                                            waitTask)
                                    .build(),
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    task(
                            "history.parent",
                            () ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "children",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty()))))));
        else if (event)
            builder.node("target", List.of(), tasks.bind(sdkRef, Values.empty()), waitTask);
        else
            builder.policyNode(
                    "target",
                    List.of(),
                    new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, retry, null),
                    tasks.bind(sdkRef, Values.empty()),
                    fail);
        var graph =
                published(
                        builder.evolvingNode("planner", List.of(), policy, plannerBinding).build());
        var job = MerakJob.of("history.retry", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            access.get().get(5, TimeUnit.SECONDS);
            eventually(
                    () ->
                            run.index().snapshots().get("target").state()
                                    == (nested
                                            ? NodeState.CHILD_WAIT
                                            : event
                                                    ? NodeState.WAITING_EVENT
                                                    : NodeState.RETRY_WAIT));
            if (event) eventually(() -> run.waits().size() == 1);
            eventually(() -> runtime.resources.snapshot(0).reservedNodeCells() == 1);
            var image = runtime.checkpoint(run);
            assertEffectHistoryCorruptionRejected(runtime, run, image);
            if (legacy) {
                var document = new LinkedHashMap<>(image.asMap());
                document.remove("effectHistory");
                document.put("formatVersion", 2);
                image = Values.copyOf(document);
            }
            stored = persisted(run, image);
            runtime.cancel(run);
            runtime.released();
        }
        access.set(new CompletableFuture<>());
        try (var runtime = new Runtime()) {
            if (legacy) {
                var before = runtime.resources.snapshot(0);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(stored.runId(), job),
                                        stored.checkpoint(),
                                        stored.ownerEpoch(),
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, runtime.resources.snapshot(0));
                assertEquals(1, calls.get());
                return;
            }
            var run =
                    runtime.restore(job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
            var current = access.get().get(5, TimeUnit.SECONDS);
            var stopping =
                    current.prepareEvolution(
                                    PrepareEvolutionRequest.stopping(
                                            0, Set.of("target"), Duration.ofSeconds(3)))
                            .toCompletableFuture();
            if (write || legacy) {
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> stopping.get(5, TimeUnit.SECONDS));
                assertEquals(
                        GraphEvolutionException.Reason.STOP_UNSUPPORTED,
                        assertInstanceOf(GraphEvolutionException.class, failure.getCause())
                                .reason());
                assertEquals(
                        nested
                                ? NodeState.CHILD_WAIT
                                : event ? NodeState.WAITING_EVENT : NodeState.RETRY_WAIT,
                        run.index().snapshots().get("target").state());
                assertTrue(run.index().topologySnapshots().get("/").holds().isEmpty());
            } else {
                assertEquals(
                        PreparedEvolution.StopPhase.CONFIRMED,
                        stopping.get(5, TimeUnit.SECONDS).stopPhase());
                var image = runtime.checkpoint(run);
                var envelope = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
                var holds = CheckpointValues.object(CheckpointValues.get(envelope, "holds"));
                var live = CheckpointValues.object(CheckpointValues.list(holds, "active").get(0));
                assertEquals(nested ? 2 : 1, CheckpointValues.list(live, "stopProofs").size());
                assertEquals(10, CheckpointValues.number(holds, "formatVersion"));
                var aliases = CheckpointValues.list(live, "stopAliases");
                assertEquals(1, aliases.size());
                var invalidAlias =
                        with(
                                CheckpointValues.object(aliases.get(0)),
                                "execution",
                                CheckpointValues.get(
                                        CheckpointValues.object(aliases.get(0)), "metadata"));
                var badLive =
                        List.of(with(live, "stopAliases", List.of(invalidAlias.asMap())).asMap());
                var badImage =
                        with(
                                image,
                                "evolution",
                                with(envelope, "holds", with(holds, "active", badLive).asMap())
                                        .asMap());
                var before = runtime.resources.snapshot(0);
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(run.submission().id(), job),
                                        badImage,
                                        4,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, runtime.resources.snapshot(0));
                var missingEvolution = new LinkedHashMap<>(image.asMap());
                missingEvolution.remove("evolution");
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(run.submission().id(), job),
                                        Values.copyOf(missingEvolution),
                                        4,
                                        CONFIG,
                                        (restoredState, ignored) -> {}));
                assertEquals(before, runtime.resources.snapshot(0));
                var again = persisted(run, image, 3);
                runtime.cancel(run);
                runtime.released();
                access.set(new CompletableFuture<>());
                try (var successor = new Runtime()) {
                    var resumed =
                            successor.restore(
                                    job, again.runId(), again.checkpoint(), again.ownerEpoch());
                    access.get().get(5, TimeUnit.SECONDS);
                    successor.cancel(resumed);
                    successor.released();
                }
                assertEquals(1, calls.get());
                return;
            }
            assertEquals(1, calls.get());
            runtime.cancel(run);
            runtime.released();
        } finally {
            pending.complete(TaskOutcome.empty());
        }
    }

    private static void assertEffectHistoryCorruptionRejected(
            Runtime runtime, Run run, Values image) {
        var effects = CheckpointValues.object(CheckpointValues.get(image, "effectHistory"));
        var rows = CheckpointValues.list(effects, "entries");
        var target =
                rows.stream()
                        .map(CheckpointValues::object)
                        .filter(
                                row ->
                                        !CheckpointValues.attempt(
                                                                CheckpointValues.get(
                                                                        row, "attempt"))
                                                        .node()
                                                        .nodeId()
                                                        .equals("planner")
                                                && !CheckpointValues.list(
                                                                CheckpointValues.object(
                                                                        CheckpointValues.get(
                                                                                row, "local")),
                                                                "operations")
                                                        .isEmpty())
                        .findFirst()
                        .orElseThrow();
        var altered = new ArrayList<Values>();
        altered.add(with(effects, "entries", List.of()));
        altered.add(with(effects, "entries", List.of(target.asMap(), target.asMap())));
        altered.add(with(effects, "formatVersion", 3));
        var badRows = new ArrayList<Values>();
        var attempt = CheckpointValues.object(CheckpointValues.get(target, "attempt"));
        badRows.add(with(target, "attempt", with(attempt, "ownerEpoch", 999).asMap()));
        badRows.add(with(target, "resolvedEpoch", 999));
        badRows.add(with(target, "permitted", false));
        var local = CheckpointValues.object(CheckpointValues.get(target, "local"));
        badRows.add(with(target, "local", with(local, "workers", -1).asMap()));
        var operation = CheckpointValues.object(CheckpointValues.list(local, "operations").get(0));
        badRows.add(
                with(
                        target,
                        "local",
                        with(
                                        local,
                                        "operations",
                                        List.of(with(operation, "pipelineIndex", 999).asMap()))
                                .asMap()));
        badRows.add(
                with(
                        target,
                        "local",
                        with(
                                        local,
                                        "operations",
                                        List.of(
                                                with(
                                                                operation,
                                                                "write",
                                                                !CheckpointValues.flag(
                                                                        operation, "write"))
                                                        .asMap()))
                                .asMap()));
        for (var bad : badRows)
            altered.add(
                    with(
                            effects,
                            "entries",
                            rows.stream()
                                    .map(
                                            row ->
                                                    CheckpointValues.object(row).equals(target)
                                                            ? bad.asMap()
                                                            : row)
                                    .toList()));
        var invalid = new ArrayList<Values>();
        for (var bad : altered) invalid.add(with(image, "effectHistory", bad.asMap()));
        invalid.add(with(image, "formatVersion", 3));
        var missing = new LinkedHashMap<>(image.asMap());
        missing.remove("effectHistory");
        invalid.add(Values.copyOf(missing));
        var before = runtime.resources.snapshot(0);
        for (var bad : invalid) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    bad,
                                    4,
                                    CONFIG,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sdkWithoutCurrentLeaseKeepsOriginalUnconfirmedEffectsAcrossTwoJdbcOwners(boolean write)
            throws Exception {
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var calls = new AtomicInteger();
        var queries = new AtomicInteger();
        var reference = new TaskReference("history.pending", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return (AsyncTask)
                                context -> {
                                    calls.incrementAndGet();
                                    control.set(context.control());
                                    return sdk;
                                };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {}

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        queries.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                StopRecoveryStatus.STOPPED_NO_EFFECT);
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory);
        var plannerRef = new TaskReference("history.pending.planner", "1");
        var plannerSdk = new CompletableFuture<TaskOutcome>();
        ResumableTaskFactory planner = ignored -> (AsyncTask) context -> plannerSdk;
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(15),
                        1,
                        0,
                        Duration.ofSeconds(25),
                        Set.of(RetryPolicy.FailureKind.TIMEOUT));
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "target",
                                        List.of(),
                                        new NodeExecutionPolicy(
                                                Duration.ofMillis(150), Duration.ZERO, retry, null),
                                        tasks.bind(reference, Values.empty()))
                                .evolvingNode("planner", List.of(), policy, plannerBinding)
                                .build());
        var job = MerakJob.of("history.pending", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        AttemptIdentity original;
        try (var runtime = new Runtime()) {
            var run = runtime.submit(job);
            eventually(
                    () ->
                            Optional.ofNullable(run.index().snapshots().get("target"))
                                            .map(node -> node.state() == NodeState.RETRY_WAIT)
                                            .orElse(false)
                                    && runtime.resources.snapshot(0).reservedNodeCells() == 1);
            original = control.get().attemptIdentity();
            var image = runtime.checkpoint(run);
            var effects =
                    AttemptEffectCheckpoint.decode(
                            CheckpointValues.object(CheckpointValues.get(image, "effectHistory")),
                            CONFIG.maxAttemptsPerRun());
            assertFalse(effects.entries().get(original).confirmed());
            assertFalse(effects.entries().get(original).writeObserved());
            stored = persisted(run, image);
            runtime.cancel(run);
            assertTrue(control.get().acknowledgeCancellation());
            sdk.complete(TaskOutcome.empty());
            runtime.released();
        }
        try {
            for (int turn = 0; turn < 2; turn++)
                try (var runtime = new Runtime()) {
                    var run =
                            runtime.restore(
                                    job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                    var image = runtime.checkpoint(run);
                    var effects =
                            AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(image, "effectHistory")),
                                    CONFIG.maxAttemptsPerRun());
                    var entry = effects.entries().get(original);
                    assertNotNull(entry);
                    assertFalse(entry.confirmed());
                    assertEquals(reference, entry.bindings().get(0).reference());
                    assertEquals(1, calls.get());
                    assertEquals(0, queries.get());
                    stored = persisted(run, image, Math.toIntExact(stored.ownerEpoch() + 1));
                    runtime.cancel(run);
                    runtime.released();
                }
        } finally {
            plannerSdk.complete(TaskOutcome.empty());
            sdk.complete(TaskOutcome.empty());
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "read_success",
                "write_success",
                "read_local",
                "read_local_blocked",
                "write_local",
                "read_capacity",
                "write_capacity",
                "read_full",
                "write_full",
                "read_legacy",
                "write_legacy",
                "read_pending",
                "write_pending",
                "read_unknown",
                "write_unknown",
                "read_effect",
                "write_effect",
                "read_cancel",
                "write_cancel",
                "read_expired",
                "write_expired",
                "read_budget",
                "write_budget"
            })
    void
            newStopRequestReconcilesHistoricalSdkAndKeepsOriginalIntentAcrossPendingAndConfirmedTakeover(
                    String scenario) throws Exception {
        boolean write = scenario.startsWith("write_"),
                legacy = scenario.endsWith("_legacy"),
                local = scenario.contains("_local"),
                capacity = scenario.endsWith("_capacity"),
                full = scenario.endsWith("_full");
        var outcome =
                legacy || local || capacity || full
                        ? "success"
                        : scenario.substring(scenario.indexOf('_') + 1);
        var configuration =
                capacity || full
                        ? CONFIG.toBuilder()
                                .maxAttemptsPerRun(2)
                                .maxRetainedAttemptRecords(full ? 2 : 8)
                                .build()
                        : CONFIG;
        var sdk = new CompletableFuture<TaskOutcome>();
        var control = new AtomicReference<AsyncTaskControl>();
        var calls = new AtomicInteger();
        var queries = new CopyOnWriteArrayList<CompletableFuture<StopRecoveryStatus>>();
        var originalIntent = new AtomicReference<String>();
        boolean blockedCleanup = scenario.endsWith("_blocked");
        var cleanupEntered = new CountDownLatch(1);
        var cleanupRelease = new CountDownLatch(1);
        var reference = new TaskReference("history.reconcile", "1");
        StopRecoveryTaskFactory factory =
                new StopRecoveryTaskFactory() {
                    @Override
                    public Task apply(Values configuration) {
                        return new AsyncTask() {
                            @Override
                            public CompletionStage<TaskOutcome> executeAsync(
                                    AsyncTaskContext context) {
                                calls.incrementAndGet();
                                control.set(context.control());
                                originalIntent.set(context.attemptIdentity().id().toString());
                                return context.state()
                                        .compareAndSet(
                                                "history.intent",
                                                0,
                                                Values.of("attempt", originalIntent.get()))
                                        .thenCompose(ignored -> sdk);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) throws Exception {
                                if (!blockedCleanup) return;
                                cleanupEntered.countDown();
                                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                                boolean interrupted = false;
                                try {
                                    while (cleanupRelease.getCount() != 0) {
                                        long remaining = until - System.nanoTime();
                                        assertTrue(
                                                remaining > 0, "Cleanup release deadline exceeded");
                                        try {
                                            assertTrue(
                                                    cleanupRelease.await(
                                                            remaining, TimeUnit.NANOSECONDS));
                                        } catch (InterruptedException cancellation) {
                                            interrupted = true;
                                        }
                                    }
                                } finally {
                                    if (interrupted) Thread.currentThread().interrupt();
                                }
                            }
                        };
                    }

                    @Override
                    public void validateStopRecovery(
                            Values configuration, StopRecoveryRequest request) {
                        assertEquals(
                                originalIntent.get(),
                                request.checkpoint()
                                        .taskStates()
                                        .get("history.intent")
                                        .data()
                                        .require("attempt", String.class));
                        assertEquals(request.attempt().id().toString(), originalIntent.get());
                    }

                    @Override
                    public CompletionStage<StopRecoveryStatus> recoverStop(
                            Values configuration, StopRecoveryContext context) {
                        validateStopRecovery(configuration, context.request());
                        context.onCancellation(context::acknowledgeCancellation);
                        var response = new CompletableFuture<StopRecoveryStatus>();
                        queries.add(response);
                        return response;
                    }
                };
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        write
                                                ? TaskDescriptor.Effect.WRITE
                                                : TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        write
                                                ? TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT
                                                : TaskDescriptor.StopContract.NONE),
                                factory);
        var plannerRef = new TaskReference("history.reconcile.planner", "1");
        var context = new AtomicReference<>(new CompletableFuture<AsyncTaskContext>());
        var plannerSdk = new CompletableFuture<TaskOutcome>();
        ResumableTaskFactory planner =
                ignored ->
                        (AsyncTask)
                                task -> {
                                    context.get().complete(task);
                                    return plannerSdk;
                                };
        var plannerBinding =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        plannerRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                planner)
                        .bind(plannerRef, Values.empty());
        var limits =
                outcome.equals("budget")
                        ? GraphEvolutionLimits.defaults().toBuilder()
                                .maxOperationsPerRun(1)
                                .maxValidationAttempts(2)
                                .build()
                        : GraphEvolutionLimits.defaults();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowStopping(true)
                        .limits(limits)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var retry =
                new RetryPolicy(
                        2,
                        Duration.ofSeconds(15),
                        Duration.ofSeconds(15),
                        1,
                        0,
                        Duration.ofSeconds(25),
                        Set.of(RetryPolicy.FailureKind.TIMEOUT));
        var graph =
                published(
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "target",
                                        List.of(),
                                        new NodeExecutionPolicy(
                                                Duration.ofMillis(200), Duration.ZERO, retry, null),
                                        tasks.bind(reference, Values.empty()))
                                .evolvingNode("planner", List.of(), policy, plannerBinding)
                                .build());
        var job = MerakJob.of("history.reconcile", graph).withTimeout(Duration.ofSeconds(25));
        StoredRun stored;
        try (var runtime = new Runtime(configuration)) {
            var run = runtime.submit(job);
            var originalPlanner = context.get().get(5, TimeUnit.SECONDS);
            eventually(
                    () ->
                            run.index().snapshots().get("target").state() == NodeState.RETRY_WAIT
                                    && runtime.resources.snapshot(0).reservedNodeCells() == 1);
            try {
                if (blockedCleanup) assertTrue(cleanupEntered.await(5, TimeUnit.SECONDS));
                if (local)
                    assertTrue(
                            originalPlanner
                                    .state()
                                    .compareAndSet(
                                            "history.intent",
                                            1,
                                            Values.of("attempt", "same.owner.metadata"))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS)
                                    .applied());
            } finally {
                cleanupRelease.countDown();
            }
            var image =
                    historicalRecoverySnapshot(runtime, run, UUID.fromString(originalIntent.get()));
            assertHistoricalViewsRejectCorruption(runtime, run, image);
            if (legacy) {
                var history = CheckpointValues.object(CheckpointValues.get(image, "effectHistory"));
                var rows =
                        CheckpointValues.list(history, "entries").stream()
                                .map(
                                        value -> {
                                            var row =
                                                    new LinkedHashMap<>(
                                                            CheckpointValues.object(value).asMap());
                                            row.remove("recoveryView");
                                            return row;
                                        })
                                .toList();
                image =
                        with(
                                image,
                                "effectHistory",
                                with(with(history, "formatVersion", 1), "entries", rows).asMap());
            }
            stored = persisted(run, image);
            runtime.cancel(run);
            assertTrue(control.get().acknowledgeCancellation());
            sdk.complete(TaskOutcome.empty());
            runtime.released();
        }
        try {
            if (legacy) {
                var previous = stored;
                try (var runtime = new Runtime(configuration)) {
                    var before = runtime.resources.snapshot(0);
                    assertThrows(
                            InvalidCheckpointException.class,
                            () ->
                                    RunController.restoreSubmission(
                                            runtime.fresh(previous.runId(), job),
                                            previous.checkpoint(),
                                            previous.ownerEpoch(),
                                            configuration,
                                            (restoredState, ignored) -> {}));
                    assertEquals(before, runtime.resources.snapshot(0));
                    assertEquals(1, calls.get());
                    assertTrue(queries.isEmpty());
                }
                return;
            }
            for (int turn = 0; turn < 3; turn++) {
                context.set(new CompletableFuture<>());
                try (var runtime = new Runtime(configuration)) {
                    var run =
                            runtime.restore(
                                    job, stored.runId(), stored.checkpoint(), stored.ownerEpoch());
                    if (full) {
                        var result = run.result().get(5, TimeUnit.SECONDS);
                        assertTrue(result.isFailed());
                        assertEquals(
                                GraphEvolutionException.Reason.LIMIT,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                        assertFalse(context.get().isDone());
                        assertEquals(1, calls.get());
                        assertEquals(0, queries.size());
                        runtime.released();
                        return;
                    }
                    var ready =
                            CompletableFuture.anyOf(context.get(), run.result())
                                    .get(5, TimeUnit.SECONDS);
                    var current =
                            assertInstanceOf(
                                    AsyncTaskContext.class,
                                    ready,
                                    () -> "Recovery failed: " + run.result().getNow(null));
                    if (capacity)
                        assertEquals(
                                turn + 3, runtime.resources.snapshot(0).retainedAttemptRecords());
                    if (turn == 0)
                        assertTrue(
                                current.state()
                                        .compareAndSet(
                                                "history.intent",
                                                local ? 2 : 1,
                                                Values.of("attempt", "new.owner.metadata"))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS)
                                        .applied());
                    var stopping =
                            current.evolution()
                                    .prepareEvolution(
                                            PrepareEvolutionRequest.stopping(
                                                    0,
                                                    Set.of("target"),
                                                    outcome.equals("expired")
                                                            ? Duration.ofMillis(600)
                                                            : Duration.ofSeconds(10)))
                                    .toCompletableFuture();
                    if (turn < 2) {
                        int expected = turn + 1;
                        eventually(() -> queries.size() == expected);
                        assertFalse(stopping.isDone());
                    }
                    if (turn == 0 && !outcome.equals("success")) {
                        if (outcome.equals("cancel")) runtime.cancel(run);
                        else if (!outcome.equals("expired"))
                            queries.get(0)
                                    .complete(
                                            outcome.equals("unknown")
                                                    ? StopRecoveryStatus.UNKNOWN
                                                    : outcome.equals("effect")
                                                            ? StopRecoveryStatus.EFFECT_OBSERVED
                                                            : StopRecoveryStatus.PENDING);
                        if (outcome.equals("pending")) {
                            eventually(() -> queries.size() == 2);
                            assertThrows(
                                    TimeoutException.class,
                                    () -> stopping.get(150, TimeUnit.MILLISECONDS));
                            queries.get(1).complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                            assertEquals(
                                    PreparedEvolution.StopPhase.CONFIRMED,
                                    stopping.get(5, TimeUnit.SECONDS).stopPhase());
                        } else {
                            var failure =
                                    assertThrows(
                                            ExecutionException.class,
                                            () -> stopping.get(5, TimeUnit.SECONDS));
                            if (outcome.equals("cancel"))
                                assertInstanceOf(CancellationException.class, failure.getCause());
                            else {
                                var reason =
                                        assertInstanceOf(
                                                        GraphEvolutionException.class,
                                                        failure.getCause())
                                                .reason();
                                assertEquals(
                                        switch (outcome) {
                                            case "unknown", "expired" ->
                                                    GraphEvolutionException.Reason
                                                            .STOP_NOT_CONFIRMED;
                                            case "effect" ->
                                                    GraphEvolutionException.Reason.STOP_UNSUPPORTED;
                                            default -> GraphEvolutionException.Reason.LIMIT;
                                        },
                                        reason);
                            }
                        }
                        assertEquals(1, calls.get());
                        assertEquals(0, run.index().topologySnapshots().get("/").revision());
                        runtime.cancel(run);
                        runtime.released();
                        return;
                    }
                    if (turn == 0) {
                        assertEquals(
                                PreparedEvolution.StopPhase.STOPPING,
                                run.index()
                                        .topologySnapshots()
                                        .get("/")
                                        .holds()
                                        .values()
                                        .iterator()
                                        .next()
                                        .stopPhase());
                        var checkpoint = runtime.checkpoint(run);
                        if (capacity) assertRecoveryResourceIntegrity(runtime, run, checkpoint);
                        stored = persisted(run, checkpoint, 3);
                        runtime.cancel(run);
                        assertThrows(
                                ExecutionException.class, () -> stopping.get(5, TimeUnit.SECONDS));
                    } else {
                        if (turn == 1) {
                            queries.get(0).complete(StopRecoveryStatus.EFFECT_OBSERVED);
                            assertFalse(stopping.isDone());
                            queries.get(1).complete(StopRecoveryStatus.STOPPED_NO_EFFECT);
                        }
                        assertEquals(
                                PreparedEvolution.StopPhase.CONFIRMED,
                                stopping.get(5, TimeUnit.SECONDS).stopPhase());
                        assertEquals(2, queries.size());
                        if (turn == 1) stored = persisted(run, runtime.checkpoint(run), 5);
                        runtime.cancel(run);
                    }
                    assertEquals(1, calls.get());
                    runtime.released();
                }
            }
        } finally {
            plannerSdk.complete(TaskOutcome.empty());
            sdk.complete(TaskOutcome.empty());
        }
    }

    private static void assertRecoveryResourceIntegrity(Runtime runtime, Run run, Values image) {
        var resources = CheckpointValues.object(CheckpointValues.get(image, "resources"));
        assertEquals(5, CheckpointValues.number(resources, "formatVersion"));
        assertEquals(2, CheckpointValues.number(resources, "attemptRecords"));
        assertEquals(1, CheckpointValues.number(resources, "recoveryRecords"));
        var before = runtime.resources.snapshot(0);
        var missing = new LinkedHashMap<>(resources.asMap());
        missing.remove("recoveryRecords");
        for (var invalid :
                List.of(
                        Values.copyOf(missing),
                        with(resources, "recoveryRecords", 0),
                        with(resources, "recoveryRecords", -1),
                        with(resources, "recoveryRecords", 2))) {
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            RunController.restoreSubmission(
                                    runtime.fresh(run.submission().id(), run.submission().job()),
                                    with(image, "resources", invalid.asMap()),
                                    4,
                                    runtime.configuration,
                                    (restoredState, ignored) -> {}));
            assertEquals(before, runtime.resources.snapshot(0));
        }
        var legacy = new LinkedHashMap<>(resources.asMap());
        legacy.remove("recoveryRecords");
        legacy.put("formatVersion", 2);
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                RunController.restoreSubmission(
                                        runtime.fresh(
                                                run.submission().id(), run.submission().job()),
                                        with(image, "resources", legacy),
                                        4,
                                        runtime.configuration,
                                        (restoredState, ignored) -> {}));
        assertEquals(InvalidCheckpointException.Reason.DATA, failure.reason());
        assertEquals(before, runtime.resources.snapshot(0));
        var restored =
                RunController.restoreSubmission(
                        runtime.fresh(run.submission().id(), run.submission().job()),
                        image,
                        4,
                        runtime.configuration,
                        (restoredState, ignored) -> {});
        try {
            assertEquals(1, restored.resources().recoveryRecords());
            assertEquals(
                    before.retainedAttemptRecords() + 3,
                    runtime.resources.snapshot(0).retainedAttemptRecords());
        } finally {
            restored.resources().close();
        }
        assertEquals(before.admittedNodes(), runtime.resources.snapshot(0).admittedNodes());
        assertEquals(
                before.retainedAttemptRecords(),
                runtime.resources.snapshot(0).retainedAttemptRecords());
    }

    private static Values nodeEpoch(Values node, long epoch) {
        var snapshot = CheckpointValues.object(CheckpointValues.get(node, "snapshot"));
        var latest = CheckpointValues.object(CheckpointValues.list(snapshot, "latest").get(0));
        return with(
                node,
                "snapshot",
                with(snapshot, "latest", List.of(with(latest, "ownerEpoch", epoch).asMap()))
                        .asMap());
    }

    private static Values with(Values data, String key, Object value) {
        var result = new LinkedHashMap<>(data.asMap());
        result.put(key, value);
        return Values.copyOf(result);
    }

    private static Values withNested(Values data, String container, String key, Object value) {
        return with(
                data,
                container,
                with(CheckpointValues.object(CheckpointValues.get(data, container)), key, value)
                        .asMap());
    }
}
