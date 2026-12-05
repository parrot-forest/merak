package merak.internal;

import akka.actor.typed.ActorSystem;
import com.typesafe.config.ConfigFactory;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.internal.ExecutionActors;

import java.util.Objects;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Embeddable ActorAgentGraph engine. Always close it to release actors and owned worker threads. */
public final class ActorRuntime implements AutoCloseable {
    private final Object lifecycle = new Object();
    private final merak.MerakConfigurator configuration;

    private record Pending(
            MerakJob job,
            MerakJob original,
            CompletableFuture<MerakJobResult> future,
            long started,
            java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot> identities,
            java.util.concurrent.atomic.AtomicReference<merak.api.RunSnapshot> snapshot,
            NodeSnapshotIndex nodes,
            RunResources resources,
            DurableRunSession durability) {}

    private static final class HandleControl {
        private final UUID id;
        private final CompletableFuture<MerakJobResult> future;
        private final java.util.concurrent.atomic.AtomicReference<ActorRuntime> runtime;
        private final java.util.function.Function<UUID, java.util.Optional<merak.api.WaitSnapshot>>
                waits;
        private final int maxEventBytes;

        HandleControl(
                ActorRuntime runtime,
                UUID id,
                CompletableFuture<MerakJobResult> future,
                java.util.function.Function<UUID, java.util.Optional<merak.api.WaitSnapshot>>
                        waits) {
            this.id = id;
            this.future = future;
            this.waits = waits;
            this.maxEventBytes = runtime.configuration.maxEventBytes();
            this.runtime = new java.util.concurrent.atomic.AtomicReference<>(runtime);
            future.whenComplete((value, failure) -> this.runtime.set(null));
        }

        boolean cancel() {
            var owner = runtime.get();
            return owner != null && owner.cancel(id, future);
        }

        java.util.concurrent.CompletionStage<merak.api.EventReceipt> signal(
                merak.api.WaitEvent event) {
            var wait = waits.apply(event.waitId()).orElse(null);
            var status = EventWaitValidation.identity(id, wait, event);
            if (status == null)
                try {
                    ExpansionValues.bytes(
                            event.payload().asMap(),
                            Math.min(maxEventBytes, wait.request().maxEventBytes()));
                    wait.request().eventSchema().validateAndFreeze(event.payload());
                } catch (RuntimeException invalid) {
                    status = merak.api.EventReceipt.Status.INVALID_PAYLOAD;
                }
            if (status != null)
                return CompletableFuture.completedStage(
                        new merak.api.EventReceipt(event.eventId(), status));
            var owner = runtime.get();
            return owner == null
                    ? CompletableFuture.completedStage(
                            new merak.api.EventReceipt(
                                    event.eventId(), merak.api.EventReceipt.Status.TERMINAL))
                    : owner.signal(id, future, event);
        }
    }

    private final ConcurrentHashMap<UUID, Pending> active = new ConcurrentHashMap<>();
    private final java.util.Map<
                    UUID, java.util.Map<CompletableFuture<merak.api.EventReceipt>, UUID>>
            eventReplies = new java.util.HashMap<>();
    private final ThreadPoolExecutor workers;
    private final ThreadPoolExecutor compilers;
    private final boolean ownsWorkers, ownsCompilers;
    private final WorkCounters workCounters = new WorkCounters(),
            compilationCounters = new WorkCounters();
    private final CancellationDispatcher cancellations;
    private final AsyncContinuations asynchronous;
    private final BoundedDispatcher callbacks, publications;
    private final EventHub observers;
    private final RuntimeResourceBudget resources;
    private final ActorSystem<ExecutionActors.Command> system;
    private final AtomicInteger nodeActors = new AtomicInteger();
    private volatile boolean closed;
    private final merak.metrics.Metrics metrics;
    private final StorageDispatcher storage;
    private final TerminalTaskStates terminalStates;
    private final java.util.Map<UUID, DurablePreparation> preparing = new java.util.HashMap<>();

    @FunctionalInterface
    interface SystemStarter {
        ActorSystem<ExecutionActors.Command> start(
                ThreadPoolExecutor workers,
                akka.actor.typed.Behavior<ExecutionActors.Command> guardian,
                String name,
                com.typesafe.config.Config config);
    }

    private ActorRuntime(merak.MerakConfigurator configuration) {
        this(configuration, merak.metrics.Metrics.create());
    }

    private ActorRuntime(merak.MerakConfigurator configuration, merak.metrics.Metrics metrics) {
        this(configuration, metrics, merak.ExtensionRegistry.compatibilitySnapshot());
    }

    private ActorRuntime(
            merak.MerakConfigurator configuration,
            merak.metrics.Metrics metrics,
            merak.ExtensionRegistry extensions) {
        this(
                configuration,
                (workers, guardian, name, config) -> ActorSystem.create(guardian, name, config),
                metrics,
                extensions);
    }

    ActorRuntime(merak.MerakConfigurator configuration, SystemStarter starter) {
        this(
                configuration,
                starter,
                merak.metrics.Metrics.create(),
                merak.ExtensionRegistry.compatibilitySnapshot());
    }

    private ActorRuntime(
            merak.MerakConfigurator configuration,
            SystemStarter starter,
            merak.metrics.Metrics metrics,
            merak.ExtensionRegistry extensions) {
        this(configuration, starter, metrics, extensions, null);
    }

    private ActorRuntime(
            merak.MerakConfigurator configuration,
            SystemStarter starter,
            merak.metrics.Metrics metrics,
            merak.ExtensionRegistry extensions,
            merak.store.DurabilityOptions durability) {
        extensions = Objects.requireNonNull(extensions, "extensions").snapshot();
        configuration = Objects.requireNonNull(configuration, "configuration").toBuilder().build();
        configuration.validate(extensions);
        this.configuration = configuration;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        String instance = UUID.randomUUID().toString();
        AtomicInteger threadNumber = new AtomicInteger();
        ownsWorkers = configuration.getWorkerExecutor() == null;
        ownsCompilers = configuration.getCompilerExecutor() == null;
        workers =
                ownsWorkers
                        ? new ThreadPoolExecutor(
                                configuration.workerThreads(),
                                configuration.workerThreads(),
                                0,
                                TimeUnit.MILLISECONDS,
                                new ArrayBlockingQueue<>(configuration.queueCapacity()),
                                runnable -> {
                                    Thread thread =
                                            new Thread(
                                                    runnable,
                                                    "merak-worker-"
                                                            + instance
                                                            + "-"
                                                            + threadNumber.incrementAndGet());
                                    thread.setDaemon(true);
                                    return thread;
                                },
                                new ThreadPoolExecutor.AbortPolicy())
                        : configuration.getWorkerExecutor();
        compilers =
                ownsCompilers
                        ? new ThreadPoolExecutor(
                                configuration.compilerThreads(),
                                configuration.compilerThreads(),
                                0,
                                TimeUnit.MILLISECONDS,
                                new ArrayBlockingQueue<>(configuration.compilerQueueCapacity()),
                                runnable -> {
                                    Thread thread =
                                            new Thread(
                                                    runnable,
                                                    "merak-compiler-"
                                                            + instance
                                                            + "-"
                                                            + threadNumber.incrementAndGet());
                                    thread.setDaemon(true);
                                    return thread;
                                },
                                new ThreadPoolExecutor.AbortPolicy())
                        : configuration.getCompilerExecutor();
        cancellations =
                new CancellationDispatcher(
                        configuration.cancellationThreads(),
                        configuration.cancellationQueueCapacity(),
                        "merak-cancel-" + instance);
        callbacks =
                new BoundedDispatcher(
                        configuration.callbackThreads(),
                        configuration.callbackQueueCapacity(),
                        "merak-callback-" + instance);
        publications =
                new BoundedDispatcher(
                        configuration.completionThreads(),
                        configuration.completionQueueCapacity(),
                        "merak-completion-" + instance);
        observers =
                new EventHub(
                        configuration.observerThreads(),
                        configuration.observerQueueCapacity(),
                        configuration.observerBufferCapacity(),
                        "merak-observer-" + instance,
                        metrics);
        resources = new RuntimeResourceBudget(configuration);
        asynchronous =
                new AsyncContinuations(
                        configuration.maxMaterializedNodes(), "merak-async-control-" + instance);
        storage =
                durability == null
                        ? null
                        : new StorageDispatcher(durability, "merak-storage-" + instance, metrics);
        terminalStates =
                storage == null
                        ? null
                        : new TerminalTaskStates(
                                storage,
                                configuration,
                                publications,
                                callbacks,
                                observers,
                                metrics);
        ActorSystem<ExecutionActors.Command> created = null;
        try {
            if (storage != null) {
                var initialized = new CompletableFuture<Void>();
                storage.execute(
                        new UUID(0, 0),
                        () -> {
                            durability.store().initialize();
                            return null;
                        },
                        (value, failure) -> {
                            if (failure == null) initialized.complete(null);
                            else
                                initialized.completeExceptionally(
                                        new merak.api.DurabilityException(
                                                new UUID(0, 0),
                                                merak.api.DurabilityException.Reason.PREFLIGHT));
                        });
                try {
                    initialized.get(durability.operationTimeout().toNanos(), TimeUnit.NANOSECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Durable startup interrupted");
                } catch (java.util.concurrent.ExecutionException
                        | java.util.concurrent.TimeoutException failed) {
                    throw new IllegalStateException("Durable storage initialization failed");
                }
            }
            created =
                    starter.start(
                            workers,
                            ExecutionActors.guardian(
                                    workers,
                                    compilers,
                                    this::complete,
                                    configuration,
                                    nodeActors,
                                    metrics,
                                    workCounters,
                                    compilationCounters,
                                    cancellations,
                                    resources,
                                    extensions,
                                    asynchronous),
                            "merak-" + instance,
                            ConfigFactory.parseString(
                                            """
                            akka.actor.default-dispatcher {
                              executor = "fork-join-executor"
                              fork-join-executor { parallelism-min = 2, parallelism-max = 4 }
                            }
                            akka.loglevel = "WARNING"
                            akka.jvm-exit-on-fatal-error = off
                            """)
                                    .withFallback(ConfigFactory.defaultReference()));
            system = Objects.requireNonNull(created, "Actor system starter returned null");
            system.getWhenTerminated()
                    .whenComplete(
                            (done, failure) -> {
                                synchronized (lifecycle) {
                                    closed = true;
                                    endPreparations();
                                    if (terminalStates != null) terminalStates.close();
                                    active.forEach(
                                            (id, pending) ->
                                                    complete(
                                                            id,
                                                            MerakJobResult.completed(
                                                                    id,
                                                                    pending.job().name(),
                                                                    MerakJobResult.Status.FAILED,
                                                                    java.util.Map.of(),
                                                                    Values.empty(),
                                                                    pending.durability() == null
                                                                            ? new IllegalStateException(
                                                                                    "Actor system terminated",
                                                                                    failure)
                                                                            : new merak.api
                                                                                    .DurabilityException(
                                                                                    id,
                                                                                    merak.api
                                                                                            .DurabilityException
                                                                                            .Reason
                                                                                            .UNAVAILABLE),
                                                                    merak.util.TimeUtil
                                                                            .elapsedSince(
                                                                                    pending
                                                                                            .started()),
                                                                    pending.job().timeout())));
                                    resources.systemTerminated();
                                }
                                shutdownOwned();
                            });
        } catch (RuntimeException | Error failure) {
            shutdownOwned();
            if (created != null) {
                try {
                    created.terminate();
                } catch (RuntimeException | Error cleanup) {
                    if (failure != cleanup) failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    public static ActorRuntime createAndStart(merak.MerakConfigurator configuration) {
        return new ActorRuntime(configuration);
    }

    public static ActorRuntime createAndStart(
            merak.MerakConfigurator configuration, merak.metrics.Metrics metrics) {
        return new ActorRuntime(configuration, metrics);
    }

    public static ActorRuntime createAndStart(
            merak.MerakConfigurator configuration,
            merak.metrics.Metrics metrics,
            merak.ExtensionRegistry extensions) {
        return new ActorRuntime(configuration, metrics, extensions);
    }

    public static ActorRuntime createAndStart(
            merak.MerakConfigurator configuration,
            merak.metrics.Metrics metrics,
            merak.ExtensionRegistry extensions,
            merak.store.DurabilityOptions durability) {
        return new ActorRuntime(
                configuration,
                (workers, guardian, name, config) -> ActorSystem.create(guardian, name, config),
                metrics,
                extensions,
                durability);
    }

    public JobHandle submit(MerakJob job) {
        return submit(job, null, null);
    }

    public JobHandle submit(
            MerakJob job,
            java.util.function.BiConsumer<MerakJobResult, Throwable> callback,
            java.util.function.Function<Throwable, MerakJobResult> failureHandler) {
        Objects.requireNonNull(job, "job");
        if (callback != null) Objects.requireNonNull(failureHandler, "failureHandler");
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            if ((long) active.size() + preparing.size() >= configuration.maxActiveJobs())
                throw new RejectedExecutionException("Active job limit reached");
            UUID id = UUID.randomUUID();
            CompletableFuture<MerakJobResult> future = new CompletableFuture<>();
            long started = System.nanoTime();
            RunResources runResources = resources.run(id);
            BoundedDispatcher.Reservation callbackSlot = null;
            try {
                runResources.admitNodes(TaskGraphCompiler.knownNodeCount(job));
                MerakJob submitted = job.snapshotForRun();
                if (submitted.graph() != null)
                    runResources.admitNodes(submitted.graph().nodes().size());
                submitted.timeout();
                callbackSlot = callback == null ? null : callbacks.reserve(id, "callback");
                CompletionViews<MerakJobResult> views =
                        new CompletionViews<>(future, id, publications, callbacks, metrics);
                var registeredCallback = callbackSlot;
                if (registeredCallback != null)
                    future.whenComplete(
                            (result, failure) ->
                                    registeredCallback.execute(
                                            () -> {
                                                try {
                                                    callback.accept(result, failure);
                                                } catch (Throwable error) {
                                                    metrics.onCallbackFailure();
                                                    try {
                                                        org.slf4j.LoggerFactory.getLogger(
                                                                        merak.MerakEngine.class)
                                                                .warn(
                                                                        "run={} callbackFailureType={}",
                                                                        id,
                                                                        error.getClass().getName());
                                                    } catch (RuntimeException
                                                            | Error loggingFailure) {
                                                        metrics.onDiagnosticDrop();
                                                    }
                                                    try {
                                                        failureHandler.apply(
                                                                error
                                                                                instanceof
                                                                                java.util.concurrent
                                                                                        .CompletionException
                                                                        ? error
                                                                        : new java.util.concurrent
                                                                                .CompletionException(
                                                                                error));
                                                    } catch (Throwable handlerError) {
                                                        metrics.onCallbackFailure();
                                                    }
                                                }
                                            }));
                var identities =
                        new java.util.concurrent.atomic.AtomicReference<>(
                                merak.api.RunIdentitySnapshot.empty(id));
                var snapshot =
                        new java.util.concurrent.atomic.AtomicReference<>(
                                merak.api.RunSnapshot.accepted(id));
                var graphReference = submitted.graphReference();
                var nodes =
                        new NodeSnapshotIndex(
                                new EventJournal(
                                        id,
                                        observers,
                                        configuration.eventHistoryCapacity(),
                                        graphReference),
                                identities,
                                configuration.eventHistoryCapacity());
                nodes.configureTaskStates(configuration, publications, callbacks, metrics);
                nodes.runState(snapshot.get());
                var control = new HandleControl(this, id, future, nodes::waitSnapshot);
                JobHandle handle =
                        new JobHandle(
                                id,
                                future,
                                control::cancel,
                                () -> java.util.Optional.of(identities.get()),
                                () -> java.util.Optional.of(snapshot.get()),
                                nodes::snapshots,
                                views,
                                nodes::events,
                                nodes::observe,
                                nodes::plan,
                                () ->
                                        graphReference.isPresent()
                                                ? graphReference
                                                : nodes.plan()
                                                        .flatMap(
                                                                merak.graph.GraphPlan
                                                                        ::graphReference),
                                nodes::cleanupDiagnostics,
                                nodes::fanOutSnapshots,
                                nodes::loopSnapshots,
                                nodes::waitSnapshots,
                                control::signal,
                                nodes::taskDiagnostics,
                                nodes::taskStateSnapshots,
                                nodes::topologySnapshots,
                                runResources.evolutionUsageView(),
                                nodes::graphEvolutions);
                active.put(
                        id,
                        new Pending(
                                submitted,
                                job,
                                future,
                                started,
                                identities,
                                snapshot,
                                nodes,
                                runResources,
                                null));
                system.tell(
                        new ExecutionActors.Submit(
                                id, submitted, started, identities, snapshot, nodes, runResources));
                return handle;
            } catch (RuntimeException | Error failure) {
                active.remove(id);
                runResources.close();
                if (callbackSlot != null) callbackSlot.dismiss();
                future.completeExceptionally(failure);
                throw failure;
            }
        }
    }

    public boolean cancel(UUID id) {
        return cancel(id, null);
    }

    private boolean cancel(UUID id, CompletableFuture<MerakJobResult> expected) {
        Objects.requireNonNull(id, "id");
        synchronized (lifecycle) {
            var pending = active.get(id);
            if (!closed && pending == null && expected == null) {
                var preparation = preparing.remove(id);
                if (preparation != null) {
                    preparation.abort();
                    return true;
                }
            }
            // runId跨恢复保持不变；句柄只能控制其接收时对应的运行实例。
            if (closed || pending == null || (expected != null && pending.future() != expected))
                return false;
            system.tell(new ExecutionActors.Cancel(id));
            return true;
        }
    }

    public java.util.concurrent.CompletionStage<JobHandle> submitDurable(MerakJob job) {
        Objects.requireNonNull(job, "job");
        requireStorage();
        UUID id = UUID.randomUUID();
        long started = System.nanoTime();
        var createdAt = java.time.Instant.now();
        MerakJob snapshot = job.snapshotForRun();
        return prepareDurable(
                id,
                job,
                preparation -> {
                    DurableGraphValidation.validate(id, snapshot, storage.options.graphs());
                    preparation.check();
                    return durableSubmission(
                            id,
                            snapshot,
                            started,
                            createdAt,
                            snapshot.timeout().isZero()
                                    ? java.util.Optional.empty()
                                    : java.util.Optional.of(createdAt.plus(snapshot.timeout())),
                            null,
                            null);
                });
    }

    public java.util.concurrent.CompletionStage<JobHandle> resume(UUID id) {
        Objects.requireNonNull(id);
        requireStorage();
        return prepareDurable(
                id,
                null,
                preparation -> {
                    var stored =
                            storage.options
                                    .store()
                                    .load(id)
                                    .orElseThrow(
                                            () ->
                                                    new merak.api.DurabilityException(
                                                            id,
                                                            merak.api.DurabilityException.Reason
                                                                    .MISSING_RUN));
                    preparation.check();
                    if (stored.state().terminal())
                        throw new merak.api.DurabilityException(
                                id, merak.api.DurabilityException.Reason.TERMINAL_RUN);
                    var owner = DurableRunSession.owner(id, stored);
                    MerakJob job;
                    merak.store.StoredRun expected;
                    // 这里仅解释已读到的数据及本地图定义；不把不兼容记录误报成存储故障。
                    try {
                        var graph = storage.options.graphs().resolve(stored.graph()).graph();
                        job =
                                new MerakJob(
                                        CheckpointValues.text(owner, "name"),
                                        graph,
                                        ExpansionValues.fromDocument(
                                                CheckpointValues.get(owner, "parameters")),
                                        Duration.ofNanos(
                                                CheckpointValues.number(owner, "timeoutNanos")));
                        DurableGraphValidation.restoreDefinition(id, job, storage.options.graphs());
                        expected =
                                new merak.store.StoredRun(
                                        id,
                                        Math.incrementExact(stored.revision()),
                                        Math.incrementExact(stored.ownerEpoch()),
                                        stored.graph(),
                                        stored.codec(),
                                        stored.createdAt(),
                                        stored.deadline(),
                                        stored.state(),
                                        stored.suspended(),
                                        stored.checkpoint());
                    } catch (RuntimeException invalid) {
                        throw new merak.api.DurabilityException(
                                id, merak.api.DurabilityException.Reason.INVALID_CHECKPOINT);
                    }
                    var prepared =
                            durableSubmission(
                                    id,
                                    job,
                                    System.nanoTime(),
                                    expected.createdAt(),
                                    expected.deadline(),
                                    expected,
                                    owner,
                                    preparation);
                    boolean claiming = false;
                    try {
                        preparation.beforeClaim();
                        claiming = true;
                        var claimed =
                                storage.options
                                        .store()
                                        .claim(id, stored.revision(), stored.ownerEpoch())
                                        .orElseThrow(
                                                () ->
                                                        new merak.api.DurabilityException(
                                                                id,
                                                                merak.api.DurabilityException.Reason
                                                                        .CONFLICT));
                        if (!claimed.equals(expected))
                            throw new merak.api.DurabilityException(
                                    id, merak.api.DurabilityException.Reason.INVALID_CHECKPOINT);
                        preparation.claimed();
                        claiming = false;
                        authorizeRecovery(
                                preparation,
                                preparation.recoveryChecks,
                                merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_APPLY);
                        return prepared;
                    } catch (RuntimeException | Error failure) {
                        prepared.resources().close();
                        if (claiming && !(failure instanceof merak.api.DurabilityException))
                            throw new merak.api.DurabilityException(
                                    id, merak.api.DurabilityException.Reason.UNKNOWN_COMMIT);
                        throw failure;
                    }
                });
    }

    private void requireStorage() {
        if (storage == null) throw new IllegalStateException("Durability is not configured");
    }

    public merak.api.TaskStateAccess terminalTaskState(UUID id, long ownerEpoch) {
        requireStorage();
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            return terminalStates.open(id, ownerEpoch);
        }
    }

    private static final class DurablePreparation {
        private final java.util.concurrent.atomic.AtomicInteger state =
                new java.util.concurrent.atomic.AtomicInteger();
        private final UUID id;
        private final CompletableFuture<JobHandle> result;
        private final CompletableFuture<Void> deadline;
        private final Runnable release;
        private final WorkScope authorizationWork;
        private final DeadlineBudget budget;
        private java.util.List<ExecutionActors.RecoveryAuthorization> recoveryChecks =
                java.util.List.of();

        DurablePreparation(
                UUID id,
                CompletableFuture<JobHandle> result,
                CompletableFuture<Void> deadline,
                Runnable release,
                WorkScope authorizationWork,
                Duration timeout) {
            this.id = id;
            this.result = result;
            this.deadline = deadline;
            this.release = release;
            this.authorizationWork = authorizationWork;
            budget = new DeadlineBudget(System.nanoTime(), timeout);
        }

        void check() {
            if (state.get() == 2 || budget.expired())
                throw new java.util.concurrent.CancellationException("Durable admission ended");
        }

        void beforeClaim() {
            check();
            if (!state.compareAndSet(0, 1))
                throw new java.util.concurrent.CancellationException("Durable admission ended");
        }

        void claimed() {
            if (!state.compareAndSet(1, 3))
                throw new java.util.concurrent.CancellationException("Durable admission ended");
        }

        boolean finish() {
            boolean writing = state.getAndSet(2) == 1;
            authorizationWork.close();
            return writing;
        }

        void abort() {
            boolean writing = finish();
            release.run();
            deadline.complete(null);
            result.completeExceptionally(
                    new merak.api.DurabilityException(
                            id,
                            writing
                                    ? merak.api.DurabilityException.Reason.UNKNOWN_COMMIT
                                    : merak.api.DurabilityException.Reason.UNAVAILABLE));
        }
    }

    private void endPreparations() {
        var pending = java.util.List.copyOf(preparing.values());
        preparing.clear();
        pending.forEach(DurablePreparation::abort);
    }

    private java.util.concurrent.CompletionStage<JobHandle> prepareDurable(
            UUID id,
            MerakJob original,
            java.util.function.Function<DurablePreparation, ExecutionActors.Submit> operation) {
        var result = new CompletableFuture<JobHandle>();
        final CompletionViews<JobHandle> views;
        var deadline = new CompletableFuture<Void>();
        result.whenComplete(
                (handle, failure) -> {
                    if (failure instanceof merak.api.DurabilityException known
                            && known.reason() == merak.api.DurabilityException.Reason.OVERLOADED)
                        metrics.onRejected();
                });
        var markerReleased = new java.util.concurrent.atomic.AtomicBoolean();
        Runnable releaseMarker =
                () -> {
                    if (original != null && markerReleased.compareAndSet(false, true))
                        original.releaseRunMarker();
                };
        var preparation =
                new DurablePreparation(
                        id,
                        result,
                        deadline,
                        releaseMarker,
                        new WorkScope(workers, workCounters, cancellations),
                        storage.options.operationTimeout());
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            if (active.containsKey(id) || preparing.containsKey(id))
                throw new IllegalStateException("Run is already active or preparing");
            if ((long) active.size() + preparing.size() >= configuration.maxActiveJobs())
                throw new RejectedExecutionException("Active job limit reached");
            views = new CompletionViews<>(result, id, publications, callbacks, metrics);
            preparing.put(id, preparation);
        }
        deadline.orTimeout(storage.options.operationTimeout().toNanos(), TimeUnit.NANOSECONDS)
                .whenComplete(
                        (done, failure) -> {
                            if (failure != null)
                                synchronized (lifecycle) {
                                    if (preparing.remove(id, preparation)) preparation.abort();
                                }
                        });
        try {
            storage.execute(
                    id,
                    () -> {
                        preparation.check();
                        return operation.apply(preparation);
                    },
                    (submission, failure) -> {
                        if (failure != null) {
                            synchronized (lifecycle) {
                                preparation.finish();
                                preparing.remove(id, preparation);
                                deadline.complete(null);
                            }
                            releaseMarker.run();
                            result.completeExceptionally(durableFailure(id, failure));
                            return;
                        }
                        Pending registered = null;
                        try {
                            synchronized (lifecycle) {
                                if (closed || result.isDone() || preparing.get(id) != preparation)
                                    throw new IllegalStateException("Durable admission ended");
                                var future = new CompletableFuture<MerakJobResult>();
                                var completion =
                                        new CompletionViews<>(
                                                future, id, publications, callbacks, metrics);
                                var session = submission.durability();
                                var view = session.view;
                                var control =
                                        new HandleControl(
                                                this,
                                                id,
                                                future,
                                                waitId ->
                                                        java.util.Optional.ofNullable(
                                                                view.get().waits().get(waitId)));
                                var reference = submission.job().graphReference();
                                var handle =
                                        new JobHandle(
                                                id,
                                                future,
                                                control::cancel,
                                                () -> java.util.Optional.of(view.get().identity()),
                                                () -> java.util.Optional.of(view.get().run()),
                                                () -> view.get().nodes(),
                                                completion,
                                                view.journal::snapshot,
                                                view.journal::observe,
                                                () -> view.get().plan(),
                                                () -> reference,
                                                () -> view.get().cleanup(),
                                                () -> view.get().fanOuts(),
                                                () -> view.get().loops(),
                                                () -> view.get().waits(),
                                                control::signal,
                                                submission.nodes()::taskDiagnostics,
                                                () -> view.get().taskStates(),
                                                () -> view.get().topologies(),
                                                () -> view.get().evolutionUsage(),
                                                query -> view.get().graphEvolutions(query));
                                var marker = original == null ? submission.job() : original;
                                registered =
                                        new Pending(
                                                submission.job(),
                                                marker,
                                                future,
                                                submission.started(),
                                                submission.identities(),
                                                submission.snapshot(),
                                                submission.nodes(),
                                                submission.resources(),
                                                session);
                                active.put(id, registered);
                                markerReleased.set(true);
                                preparation.finish();
                                preparing.remove(id, preparation);
                                deadline.complete(null);
                                session.ready.whenComplete(
                                        (done, error) -> {
                                            if (error == null) result.complete(handle);
                                            else result.completeExceptionally(error);
                                        });
                                system.tell(submission);
                            }
                        } catch (RuntimeException | Error error) {
                            synchronized (lifecycle) {
                                preparation.finish();
                                preparing.remove(id, preparation);
                                deadline.complete(null);
                                if (registered != null && active.remove(id, registered)) {
                                    registered.original().releaseRunMarker();
                                    registered
                                            .future()
                                            .completeExceptionally(durableFailure(id, error));
                                }
                            }
                            submission.resources().close();
                            releaseMarker.run();
                            result.completeExceptionally(durableFailure(id, error));
                        }
                    });
        } catch (RuntimeException | Error failure) {
            synchronized (lifecycle) {
                preparation.finish();
                preparing.remove(id, preparation);
                deadline.complete(null);
            }
            releaseMarker.run();
            result.completeExceptionally(durableFailure(id, failure));
        }
        return views.get();
    }

    private ExecutionActors.Submit durableSubmission(
            UUID id,
            MerakJob job,
            long started,
            java.time.Instant created,
            java.util.Optional<java.time.Instant> deadline,
            merak.store.StoredRun stored,
            Values checkpoint) {
        return durableSubmission(id, job, started, created, deadline, stored, checkpoint, null);
    }

    private ExecutionActors.Submit durableSubmission(
            UUID id,
            MerakJob job,
            long started,
            java.time.Instant created,
            java.util.Optional<java.time.Instant> deadline,
            merak.store.StoredRun stored,
            Values checkpoint,
            DurablePreparation preparation) {
        var identities =
                new java.util.concurrent.atomic.AtomicReference<>(
                        merak.api.RunIdentitySnapshot.empty(id));
        var snapshot =
                new java.util.concurrent.atomic.AtomicReference<>(
                        merak.api.RunSnapshot.accepted(id));
        var publication =
                new EventJournal(
                        id, observers, configuration.eventHistoryCapacity(), job.graphReference());
        var view = new CommittedRunView(id, publication);
        var journal =
                new EventJournal(
                        id,
                        observers,
                        configuration.eventHistoryCapacity(),
                        job.graphReference(),
                        publication,
                        storage.options.maxEventsPerCommit());
        var nodes =
                new NodeSnapshotIndex(journal, identities, configuration.eventHistoryCapacity());
        var run = resources.run(id);
        nodes.configureTaskStates(configuration, publications, callbacks, metrics);
        try {
            var submission =
                    new ExecutionActors.Submit(id, job, started, identities, snapshot, nodes, run);
            if (stored == null) {
                run.admitNodes(job.graph().nodes().size());
                nodes.runState(snapshot.get());
            } else {
                submission =
                        ExecutionActors.restoreSubmission(
                                submission,
                                checkpoint,
                                stored.ownerEpoch(),
                                configuration,
                                checks -> {
                                    if (preparation != null) {
                                        preparation.recoveryChecks = checks;
                                        authorizeRecovery(
                                                preparation,
                                                checks,
                                                merak.graph.GraphEvolutionAuthorization.Stage
                                                        .BEFORE_RECOVERY);
                                    }
                                });
                publication.restore(
                        CheckpointValues.object(CheckpointValues.get(checkpoint, "journal")));
            }
            var session = new DurableRunSession(storage, view, created, deadline, stored);
            return new ExecutionActors.Submit(
                    id,
                    job,
                    submission.started(),
                    identities,
                    snapshot,
                    nodes,
                    run,
                    submission.recovery(),
                    session);
        } catch (RuntimeException | Error failure) {
            run.close();
            throw failure;
        }
    }

    private void authorizeRecovery(
            DurablePreparation preparation,
            java.util.List<ExecutionActors.RecoveryAuthorization> checks,
            merak.graph.GraphEvolutionAuthorization.Stage stage) {
        for (var check : checks) {
            preparation.check();
            var reply = new CompletableFuture<Boolean>();
            var callBudget = new DeadlineBudget(System.nanoTime(), check.authorization().timeout());
            java.util.function.LongSupplier remaining =
                    () ->
                            Math.min(
                                    preparation.budget.remainingNanos(),
                                    Math.min(
                                            callBudget.remainingNanos(),
                                            check.remainingNanos().getAsLong()));
            if (remaining.getAsLong() == 0)
                throw new merak.api.DurabilityException(
                        preparation.id, merak.api.DurabilityException.Reason.PREFLIGHT);
            var task =
                    preparation.authorizationWork.submit(
                            () -> {
                                try (var diagnostic =
                                        DiagnosticScope.enter(
                                                preparation.id, "graph-recovery-authorization")) {
                                    preparation.check();
                                    if (remaining.getAsLong() == 0)
                                        throw new java.util.concurrent.TimeoutException();
                                    var saved = check.request();
                                    var request =
                                            new merak.graph.GraphEvolutionAuthorization.Request(
                                                    saved.attempt(),
                                                    saved.proposal(),
                                                    saved.policyHash(),
                                                    saved.topologyRevision(),
                                                    stage);
                                    reply.complete(
                                            check.authorization().authorizer().authorize(request));
                                } catch (Throwable failure) {
                                    reply.completeExceptionally(failure);
                                }
                            });
            try {
                var allowed =
                        CompletableFuture.anyOf(reply, preparation.deadline)
                                .get(remaining.getAsLong(), TimeUnit.NANOSECONDS);
                preparation.check();
                if (!Boolean.TRUE.equals(allowed) || remaining.getAsLong() == 0)
                    throw new merak.api.DurabilityException(
                            preparation.id, merak.api.DurabilityException.Reason.PREFLIGHT);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new merak.api.DurabilityException(
                        preparation.id, merak.api.DurabilityException.Reason.UNAVAILABLE);
            } catch (java.util.concurrent.ExecutionException
                    | java.util.concurrent.TimeoutException failure) {
                preparation.check();
                throw new merak.api.DurabilityException(
                        preparation.id, merak.api.DurabilityException.Reason.PREFLIGHT);
            } finally {
                task.cancel(true);
            }
        }
        preparation.check();
        if (checks.stream().anyMatch(check -> check.remainingNanos().getAsLong() == 0))
            throw new merak.api.DurabilityException(
                    preparation.id, merak.api.DurabilityException.Reason.PREFLIGHT);
    }

    private merak.api.DurabilityException durableFailure(UUID id, Throwable failure) {
        if (failure instanceof merak.api.DurabilityException known) return known;
        return new merak.api.DurabilityException(
                id,
                failure instanceof RejectedExecutionException
                        ? merak.api.DurabilityException.Reason.OVERLOADED
                        : failure instanceof merak.api.InvalidCheckpointException
                                ? merak.api.DurabilityException.Reason.INVALID_CHECKPOINT
                                : merak.api.DurabilityException.Reason.UNAVAILABLE);
    }

    public java.util.concurrent.CompletionStage<Void> suspend(UUID id) {
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            var pending = active.get(Objects.requireNonNull(id));
            if (pending == null || pending.durability() == null)
                throw new IllegalArgumentException("Run is not an active durable run");
            var view =
                    new CompletionViews<>(
                            pending.durability().suspended, id, publications, callbacks, metrics);
            system.tell(new ExecutionActors.Suspend(id));
            return view.get();
        }
    }

    private java.util.concurrent.CompletionStage<merak.api.EventReceipt> signal(
            UUID id, CompletableFuture<MerakJobResult> expected, merak.api.WaitEvent event) {
        synchronized (lifecycle) {
            var pending = active.get(id);
            if (closed || pending == null || pending.future() != expected)
                return CompletableFuture.completedStage(
                        new merak.api.EventReceipt(
                                event.eventId(), merak.api.EventReceipt.Status.TERMINAL));
            var reply = new CompletableFuture<merak.api.EventReceipt>();
            var views = new CompletionViews<>(reply, id, publications, callbacks, metrics);
            eventReplies
                    .computeIfAbsent(id, ignored -> new java.util.LinkedHashMap<>())
                    .put(reply, event.eventId());
            reply.whenComplete(
                    (value, failure) -> {
                        synchronized (lifecycle) {
                            var replies = eventReplies.get(id);
                            if (replies != null) replies.remove(reply);
                        }
                    });
            system.tell(new ExecutionActors.Signal(id, event, reply));
            return views.get();
        }
    }

    private void complete(UUID id, MerakJobResult result) {
        Pending pending;
        java.util.Map<CompletableFuture<merak.api.EventReceipt>, UUID> replies;
        synchronized (lifecycle) {
            pending = active.remove(id);
            replies = eventReplies.remove(id);
        }
        if (replies != null)
            replies.forEach(
                    (reply, eventId) ->
                            reply.complete(
                                    new merak.api.EventReceipt(
                                            eventId, merak.api.EventReceipt.Status.TERMINAL)));
        if (pending != null) {
            pending.nodes().closeTaskEvents();
            pending.resources().close();
            if (pending.durability() == null
                    && RunLifecycle.move(
                            pending.snapshot(),
                            merak.api.RunState.valueOf(result.status().name()))) {
                pending.nodes()
                        .publishTerminalDiagnostics(
                                merak.api.RunState.valueOf(result.status().name()),
                                pending.identities().get().revision());
                // 正常终态由owner提交；此处仅用于owner已不可用的异常清理。
                pending.nodes()
                        .terminate(
                                result.status() == MerakJobResult.Status.TIMED_OUT
                                        ? merak.api.NodeState.TIMED_OUT
                                        : merak.api.NodeState.CANCELLED,
                                pending.identities().get().revision());
                pending.nodes().runState(pending.snapshot().get());
            }
            if (pending.durability() == null
                    || pending.durability().view.get().run().state().terminal())
                metrics.onTerminal(result.status());
            else if (result.cause() instanceof merak.api.RunSuspendedException)
                metrics.onDurableSuspension();
            else metrics.onDurableOwnerFailure();
            pending.original().releaseRunMarker();
            var settlementFailure =
                    pending.durability() != null
                                    && (result.cause() instanceof merak.api.DurabilityException
                                            || result.cause()
                                                    instanceof merak.api.RunSuspendedException)
                            ? result.cause()
                            : null;
            pending.nodes()
                    .transferTaskSettlements(
                            id,
                            pending.durability() == null ? null : terminalStates,
                            settlementFailure);
            // 此Future只连接内部入队动作，不暴露给业务；公开视图在独立有界执行面发布。
            if (pending.durability() != null
                    && (result.cause() instanceof merak.api.DurabilityException
                            || result.cause() instanceof merak.api.RunSuspendedException)) {
                if (result.cause() instanceof merak.api.RunSuspendedException)
                    pending.durability().suspended.complete(null);
                else pending.durability().suspended.completeExceptionally(result.cause());
                pending.durability().ready.completeExceptionally(result.cause());
                pending.future().completeExceptionally(result.cause());
            } else {
                if (pending.durability() != null) {
                    if (!pending.durability().ready.isDone())
                        pending.durability()
                                .ready
                                .completeExceptionally(durableFailure(id, result.cause()));
                    pending.durability()
                            .suspended
                            .completeExceptionally(
                                    new IllegalStateException("Run reached a terminal state"));
                }
                pending.future().complete(result);
            }
        }
    }

    public int activeJobCount() {
        return active.size();
    }

    public int runningTaskCount() {
        return workCounters.running.get();
    }

    public int queuedTaskCount() {
        return workCounters.queued.get();
    }

    public int materializedNodeCount() {
        return nodeActors.get();
    }

    public int runningCompilationCount() {
        return compilationCounters.running.get();
    }

    public int queuedCompilationCount() {
        return compilationCounters.queued.get();
    }

    public merak.api.CancellationStatistics cancellationStatistics() {
        return cancellations.snapshot();
    }

    public merak.api.AsyncStatistics asyncStatistics() {
        return asynchronous.snapshot();
    }

    public merak.api.AsyncOperationStatistics asyncOperationStatistics() {
        return resources.operations().snapshot();
    }

    public merak.api.ObservationStatistics observationStatistics() {
        return new merak.api.ObservationStatistics(
                callbacks.snapshot(), publications.snapshot(), observers.snapshot());
    }

    public merak.api.ObservationStatistics.Dispatch storageStatistics() {
        return storage == null
                ? merak.api.ObservationStatistics.Dispatch.empty()
                : storage.snapshot();
    }

    public merak.api.ResourceStatistics resourceStatistics() {
        return resources.snapshot(nodeActors.get());
    }

    private void shutdownOwned() {
        if (terminalStates != null) terminalStates.close();
        if (storage != null) storage.close();
        asynchronous.forceClose();
        if (ownsWorkers) workers.shutdownNow();
        if (ownsCompilers) compilers.shutdownNow();
        cancellations.close();
        callbacks.close();
        publications.close();
        observers.close();
        resources.close();
    }

    /** Idempotently cancels pending jobs and shuts down owned resources. Interruption is best effort. */
    @Override
    public void close() {
        synchronized (lifecycle) {
            if (closed) return;
            closed = true;
            endPreparations();
            if (terminalStates != null) terminalStates.close();
        }
        CompletableFuture<Void> stopped = new CompletableFuture<>();
        var interrupted = new java.util.concurrent.atomic.AtomicBoolean(Thread.interrupted());
        var budget =
                new DeadlineBudget(
                        System.nanoTime(), Duration.ofMillis(configuration.closeTimeoutMillis()));
        Throwable failure = null;
        try {
            system.tell(new ExecutionActors.Shutdown(stopped));
            awaitShutdown(stopped, budget, interrupted);
            asynchronous.close();
            while (true) {
                try {
                    if (!asynchronous.awaitDrained(budget.remainingNanos()))
                        throw new java.util.concurrent.TimeoutException(
                                "Async cleanup exceeded the close budget");
                    break;
                } catch (InterruptedException ignored) {
                    interrupted.set(true);
                }
            }
        } catch (Exception cause) {
            failure = cause;
        } finally {
            try {
                shutdownOwned();
                system.terminate();
                awaitShutdown(
                        system.getWhenTerminated().toCompletableFuture(), budget, interrupted);
                if (ownsWorkers) awaitExecutor(workers, budget, interrupted);
                if (ownsCompilers) awaitExecutor(compilers, budget, interrupted);
                while (!budget.expired()) {
                    try {
                        asynchronous.awaitTermination(budget.remainingNanos());
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted.set(true);
                    }
                }
                while (!budget.expired()) {
                    try {
                        cancellations.awaitTermination(budget.remainingNanos());
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted.set(true);
                    }
                }
                for (var dispatcher : new BoundedDispatcher[] {callbacks, publications})
                    while (!budget.expired()) {
                        try {
                            dispatcher.awaitTermination(budget.remainingNanos());
                            break;
                        } catch (InterruptedException ignored) {
                            interrupted.set(true);
                        }
                    }
                while (!budget.expired()) {
                    try {
                        observers.awaitTermination(budget.remainingNanos());
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted.set(true);
                    }
                }
                if (storage != null && !storage.awaitTermination(budget.remainingNanos()))
                    throw new java.util.concurrent.TimeoutException(
                            "Storage cleanup exceeded the close budget");
            } catch (Exception cause) {
                if (failure == null) failure = cause;
                else if (failure != cause) failure.addSuppressed(cause);
            } finally {
                if (interrupted.get()) Thread.currentThread().interrupt();
            }
        }
        if (failure != null)
            throw new IllegalStateException("Could not stop engine within close budget", failure);
    }

    private static void awaitShutdown(
            CompletableFuture<?> future,
            DeadlineBudget budget,
            java.util.concurrent.atomic.AtomicBoolean interrupted)
            throws java.util.concurrent.ExecutionException, java.util.concurrent.TimeoutException {
        while (true) {
            try {
                future.get(budget.remainingNanos(), TimeUnit.NANOSECONDS);
                return;
            } catch (InterruptedException ignored) {
                interrupted.set(true);
            }
        }
    }

    private static void awaitExecutor(
            ThreadPoolExecutor executor,
            DeadlineBudget budget,
            java.util.concurrent.atomic.AtomicBoolean interrupted) {
        while (!budget.expired()) {
            try {
                executor.awaitTermination(budget.remainingNanos(), TimeUnit.NANOSECONDS);
                return;
            } catch (InterruptedException ignored) {
                interrupted.set(true);
            }
        }
    }
}
