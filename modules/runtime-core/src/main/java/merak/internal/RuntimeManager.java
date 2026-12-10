package merak.internal;

import merak.runtime.spi.CellSystem;
import merak.runtime.spi.CellFactory;
import merak.api.JobHandle;
import merak.api.RunOptions;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.internal.ExecutionProtocol;

import java.util.Objects;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** 共享准入、作业句柄、工作/存储服务及生命周期；协调后端通过Provider装配。 */
public final class RuntimeManager implements AutoCloseable {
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
            DurableRunSession durability,
            RunAdmission admission) {}

    private static final class HandleControl {
        private final UUID id;
        private final CompletableFuture<MerakJobResult> future;
        private final java.util.concurrent.atomic.AtomicReference<RuntimeManager> runtime;
        private final java.util.function.Function<UUID, java.util.Optional<merak.api.WaitSnapshot>>
                waits;
        private final int maxEventBytes;

        HandleControl(
                RuntimeManager runtime,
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
    private final RuntimeServices services;
    private final java.util.Map<merak.runtime.BackendId, BackendRuntime> backends =
            new java.util.EnumMap<>(merak.runtime.BackendId.class);
    private volatile boolean closed;
    private final java.util.Map<UUID, DurablePreparation> preparing = new java.util.HashMap<>();

    @FunctionalInterface
    interface SystemStarter {
        CellSystem<ExecutionProtocol.Command> start(
                merak.runtime.BackendId backend,
                ThreadPoolExecutor workers,
                CellFactory<ExecutionProtocol.Command> guardian,
                String name,
                merak.runtime.control.ControlCapacity controlCapacity);
    }

    RuntimeManager(merak.MerakConfigurator configuration, SystemStarter starter) {
        this(configuration, starter, merak.metrics.Metrics.create());
    }

    private RuntimeManager(
            merak.MerakConfigurator configuration,
            SystemStarter starter,
            merak.metrics.Metrics metrics) {
        configuration = Objects.requireNonNull(configuration, "configuration");
        configuration.validate();
        var extensions = configuration.extensions();
        var durability = configuration.durability().orElse(null);
        this.configuration = configuration;
        String instance = UUID.randomUUID().toString();
        services = new RuntimeServices(configuration, metrics, instance);
        CellSystem<ExecutionProtocol.Command> created = null;
        try {
            if (services.storage != null) {
                var initialized = new CompletableFuture<Void>();
                services.storage.execute(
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
            for (var backend :
                    configuration.runtime().allowedBackends().stream().sorted().toList()) {
                created =
                        starter.start(
                                backend,
                                services.workers,
                                GuardianController.factory(
                                        services.executionDispatchers,
                                        services.compilationDispatcher,
                                        this::complete,
                                        configuration,
                                        services.nodeCells,
                                        services.metrics,
                                        services.cancellations,
                                        services.resources,
                                        extensions,
                                        services.asynchronous),
                                "merak-"
                                        + instance
                                        + "-"
                                        + backend.name().toLowerCase(java.util.Locale.ROOT),
                                services.controlCapacity);
                var runtime = new BackendRuntime(backend, created);
                backends.put(backend, runtime);
                created = null;
            }
            for (var runtime : backends.values()) {
                runtime.termination.whenComplete(
                        (done, failure) -> backendTerminated(runtime, failure));
            }
        } catch (RuntimeException | Error failure) {
            services.close();
            for (var runtime : backends.values()) {
                try {
                    runtime.system.terminate();
                } catch (RuntimeException | Error cleanup) {
                    if (failure != cleanup) failure.addSuppressed(cleanup);
                }
            }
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

    private void backendTerminated(BackendRuntime backend, Throwable failure) {
        boolean allStopped;
        synchronized (lifecycle) {
            var preparations =
                    preparing.values().stream()
                            .filter(value -> value.admission.backend() == backend.id)
                            .toList();
            preparations.forEach(
                    value -> {
                        preparing.remove(value.id, value);
                        value.abort();
                    });
            var runs =
                    active.entrySet().stream()
                            .filter(entry -> entry.getValue().admission().backend() == backend.id)
                            .toList();
            for (var entry : runs) {
                var pending = entry.getValue();
                services.resources.stopRunCell(entry.getKey());
                complete(
                        entry.getKey(),
                        MerakJobResult.completed(
                                entry.getKey(),
                                pending.job().name(),
                                MerakJobResult.Status.FAILED,
                                java.util.Map.of(),
                                Values.empty(),
                                pending.durability() == null
                                        ? new IllegalStateException(
                                                "Runtime backend terminated: " + backend.id,
                                                failure)
                                        : new merak.api.DurabilityException(
                                                entry.getKey(),
                                                merak.api.DurabilityException.Reason.UNAVAILABLE),
                                merak.util.TimeUtil.elapsedSince(pending.started()),
                                pending.job().timeout()));
            }
            allStopped = backends.values().stream().allMatch(value -> value.termination.isDone());
            if (allStopped) {
                closed = true;
                endPreparations();
                services.resources.systemTerminated();
            }
        }
        if (allStopped) services.close();
    }

    private BackendRuntime backend(merak.runtime.BackendId id) {
        var selected = backends.get(id);
        if (selected == null || selected.termination.isDone()) {
            throw new IllegalStateException("Requested backend is not active: " + id);
        }
        return selected;
    }

    public static RuntimeManager createAndStart(
            merak.MerakConfigurator configuration, merak.metrics.Metrics metrics) {
        Objects.requireNonNull(configuration, "configuration").validate();
        Objects.requireNonNull(metrics, "metrics");
        var providers = RuntimeBackends.resolve(configuration.runtime());
        return new RuntimeManager(
                configuration,
                (backend, workers, guardian, name, controlCapacity) ->
                        providers
                                .get(backend)
                                .start(guardian, name, configuration.runtime(), controlCapacity),
                metrics);
    }

    public JobHandle submit(MerakJob job) {
        return submit(job, RunOptions.defaults());
    }

    private merak.runtime.BackendId selectedBackend(RunOptions options) {
        var selection = options.backend().orElse(null);
        if (selection instanceof merak.runtime.BackendSelection.Fixed fixed) return fixed.backend();
        // 当前没有通过同合同双批次推广的性能规则，自动请求固定使用引擎默认值。
        return configuration.runtime().defaultBackend();
    }

    public void validateOptions(RunOptions options) {
        Objects.requireNonNull(options, "options");
        var requested = selectedBackend(options);
        if (!configuration.runtime().allowedBackends().contains(requested)) {
            throw new IllegalArgumentException("Requested backend is not allowed: " + requested);
        }
        backend(requested);
        String profile = options.executionProfile().orElse(configuration.defaultExecutionProfile());
        if (!services.executionDispatchers.containsKey(profile)) {
            throw new IllegalArgumentException(
                    "Requested execution profile is not registered: " + profile);
        }
    }

    private void registerObserver(
            UUID id,
            CompletableFuture<MerakJobResult> future,
            merak.api.RunObserver observer,
            BoundedDispatcher.Reservation callbackSlot) {
        if (callbackSlot != null)
            future.whenComplete(
                    (result, failure) ->
                            callbackSlot.execute(
                                    () -> {
                                        try {
                                            observer.onCompletion(result, failure);
                                        } catch (Throwable error) {
                                            services.metrics.onCallbackFailure();
                                            try {
                                                org.slf4j.LoggerFactory.getLogger(
                                                                merak.MerakEngine.class)
                                                        .warn(
                                                                "run={} callbackFailureType={}",
                                                                id,
                                                                error.getClass().getName());
                                            } catch (RuntimeException | Error loggingFailure) {
                                                services.metrics.onDiagnosticDrop();
                                            }
                                            try {
                                                observer.onFailure(
                                                        error
                                                                        instanceof
                                                                        java.util.concurrent
                                                                                .CompletionException
                                                                ? error
                                                                : new java.util.concurrent
                                                                        .CompletionException(
                                                                        error));
                                            } catch (Throwable handlerError) {
                                                services.metrics.onCallbackFailure();
                                            }
                                        }
                                    }));
    }

    private merak.runtime.ExecutionDescriptor execution(RunOptions options, boolean recovery) {
        var reason =
                recovery
                        ? (options.backend().isPresent() || options.executionProfile().isPresent()
                                ? merak.runtime.ExecutionDescriptor.SelectionReason
                                        .RECOVERY_EXPLICIT
                                : merak.runtime.ExecutionDescriptor.SelectionReason
                                        .RECOVERY_DEFAULT)
                        : (options.backend().isPresent() || options.executionProfile().isPresent()
                                ? merak.runtime.ExecutionDescriptor.SelectionReason
                                        .EXPLICIT_SUBMISSION
                                : merak.runtime.ExecutionDescriptor.SelectionReason.ENGINE_DEFAULT);
        if (options.backend().orElse(null) instanceof merak.runtime.BackendSelection.Automatic) {
            reason =
                    recovery
                            ? merak.runtime.ExecutionDescriptor.SelectionReason
                                    .RECOVERY_AUTOMATIC_DEFAULT
                            : merak.runtime.ExecutionDescriptor.SelectionReason.AUTOMATIC_DEFAULT;
        }
        return merak.runtime.ExecutionDescriptor.selected(
                selectedBackend(options),
                options.executionProfile().orElse(configuration.defaultExecutionProfile()),
                configuration.executionProfileCatalog(),
                reason);
    }

    public JobHandle submit(MerakJob job, RunOptions options) {
        Objects.requireNonNull(job, "job");
        validateOptions(options);
        if (job.graph() != null) configuration.validateExecutionProfiles(job.graph());
        var execution = execution(options, false);
        var observer = options.observer().orElse(null);
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            if ((long) active.size() + preparing.size() >= configuration.maxActiveJobs())
                throw new RejectedExecutionException("Active job limit reached");
            UUID id = UUID.randomUUID();
            CompletableFuture<MerakJobResult> future = new CompletableFuture<>();
            long started = System.nanoTime();
            RunResources runResources = services.resources.run(id);
            BoundedDispatcher.Reservation callbackSlot = null;
            RunAdmission admission = null;
            try {
                var selected = backend(selectedBackend(options));
                admission = new RunAdmission(selected.id, selected.system, id);
                runResources.admitNodes(TaskGraphCompiler.knownNodeCount(job));
                MerakJob submitted = job.snapshotForRun();
                if (submitted.graph() != null)
                    runResources.admitNodes(submitted.graph().nodes().size());
                submitted.timeout();
                callbackSlot = observer == null ? null : services.callbacks.reserve(id, "callback");
                CompletionViews<MerakJobResult> views =
                        new CompletionViews<>(
                                future,
                                id,
                                services.publications,
                                services.callbacks,
                                services.metrics);
                registerObserver(id, future, observer, callbackSlot);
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
                                        services.observers,
                                        configuration.eventHistoryCapacity(),
                                        graphReference),
                                identities,
                                configuration.eventHistoryCapacity());
                nodes.configureTaskStates(
                        configuration, services.publications, services.callbacks, services.metrics);
                nodes.runState(snapshot.get());
                var control = new HandleControl(this, id, future, nodes::waitSnapshot);
                JobHandle handle =
                        DefaultJobHandle.builder()
                                .id(id)
                                .executionDescriptor(execution)
                                .future(future)
                                .cancel(control::cancel)
                                .identitySnapshot(() -> java.util.Optional.of(identities.get()))
                                .snapshot(() -> java.util.Optional.of(snapshot.get()))
                                .nodeSnapshots(nodes::snapshots)
                                .completionViews(views)
                                .events(nodes::events)
                                .observe(nodes::observe)
                                .plan(nodes::plan)
                                .graphReference(
                                        () ->
                                                graphReference.isPresent()
                                                        ? graphReference
                                                        : nodes.plan()
                                                                .flatMap(
                                                                        merak.graph.GraphPlan
                                                                                ::graphReference))
                                .cleanupDiagnostics(nodes::cleanupDiagnostics)
                                .fanOutSnapshots(nodes::fanOutSnapshots)
                                .loopSnapshots(nodes::loopSnapshots)
                                .waitSnapshots(nodes::waitSnapshots)
                                .signal(control::signal)
                                .taskDiagnostics(nodes::taskDiagnostics)
                                .taskStateSnapshots(nodes::taskStateSnapshots)
                                .topologySnapshots(nodes::topologySnapshots)
                                .graphEvolutionUsage(runResources.evolutionUsageView())
                                .graphEvolutions(nodes::graphEvolutions)
                                .build();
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
                                null,
                                admission));
                admission.submit(
                        new ExecutionProtocol.Submit(
                                id,
                                submitted,
                                started,
                                identities,
                                snapshot,
                                nodes,
                                runResources,
                                null,
                                null,
                                execution));
                return handle;
            } catch (RuntimeException | Error failure) {
                active.remove(id);
                if (admission != null) admission.close();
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
            return pending.admission().cancel();
        }
    }

    public java.util.concurrent.CompletionStage<JobHandle> submitDurable(
            MerakJob job, RunOptions options) {
        Objects.requireNonNull(job, "job");
        validateOptions(options);
        requireStorage();
        UUID id = UUID.randomUUID();
        long started = System.nanoTime();
        var createdAt = java.time.Instant.now();
        MerakJob snapshot = job.snapshotForRun();
        return prepareDurable(
                id,
                job,
                options,
                false,
                preparation -> {
                    DurableGraphValidation.validate(
                            id, snapshot, services.storage.options.graphs());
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
                            null,
                            preparation);
                });
    }

    public java.util.concurrent.CompletionStage<JobHandle> resume(UUID id, RunOptions options) {
        Objects.requireNonNull(id);
        validateOptions(options);
        requireStorage();
        return prepareDurable(
                id,
                null,
                options,
                true,
                preparation -> {
                    var stored =
                            services.storage
                                    .options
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
                    var sourceExecution = DurableRunSession.execution(id, stored);
                    try {
                        var targetExecution =
                                merak.runtime.ExecutionDescriptor.selected(
                                        preparation.execution.backend(),
                                        options.executionProfile()
                                                .orElse(sourceExecution.defaultExecutionProfile()),
                                        configuration.executionProfileCatalog(),
                                        preparation.execution.selectionReason());
                        sourceExecution.requireCompatibleResources(targetExecution);
                        preparation.execution = targetExecution;
                    } catch (RuntimeException incompatible) {
                        throw new merak.api.DurabilityException(
                                id, merak.api.DurabilityException.Reason.INVALID_CHECKPOINT);
                    }
                    MerakJob job;
                    merak.store.StoredRun expected;
                    // 这里仅解释已读到的数据及本地图定义；不把不兼容记录误报成存储故障。
                    try {
                        var graph =
                                services.storage.options.graphs().resolve(stored.graph()).graph();
                        job =
                                new MerakJob(
                                        CheckpointValues.text(owner, "name"),
                                        graph,
                                        ExpansionValues.fromDocument(
                                                CheckpointValues.get(owner, "parameters")),
                                        Duration.ofNanos(
                                                CheckpointValues.number(owner, "timeoutNanos")));
                        DurableGraphValidation.restoreDefinition(
                                id, job, services.storage.options.graphs());
                        configuration.validateExecutionProfiles(graph);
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
                                services.storage
                                        .options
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
        if (services.storage == null)
            throw new IllegalStateException("Durability is not configured");
    }

    public merak.api.TaskStateAccess terminalTaskState(UUID id, long ownerEpoch) {
        requireStorage();
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            return services.terminalStates.open(id, ownerEpoch);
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
        private final RunAdmission admission;
        private merak.runtime.ExecutionDescriptor execution;
        private final merak.api.RunObserver observer;
        private final java.util.concurrent.atomic.AtomicReference<BoundedDispatcher.Reservation>
                observerSlot;
        private java.util.List<ExecutionProtocol.RecoveryAuthorization> recoveryChecks =
                java.util.List.of();

        DurablePreparation(
                UUID id,
                CompletableFuture<JobHandle> result,
                CompletableFuture<Void> deadline,
                Runnable release,
                WorkScope authorizationWork,
                Duration timeout,
                RunAdmission admission,
                merak.runtime.ExecutionDescriptor execution,
                merak.api.RunObserver observer,
                BoundedDispatcher.Reservation observerSlot) {
            this.id = id;
            this.result = result;
            this.deadline = deadline;
            this.release = release;
            this.authorizationWork = authorizationWork;
            this.admission = admission;
            this.execution = execution;
            this.observer = observer;
            this.observerSlot = new java.util.concurrent.atomic.AtomicReference<>(observerSlot);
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
            var slot = observerSlot.getAndSet(null);
            if (slot != null) slot.dismiss();
            return writing;
        }

        void abort() {
            boolean writing = finish();
            admission.close();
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
            RunOptions options,
            boolean recovery,
            java.util.function.Function<DurablePreparation, ExecutionProtocol.Submit> operation) {
        var execution = execution(options, recovery);
        var result = new CompletableFuture<JobHandle>();
        final CompletionViews<JobHandle> views;
        var deadline = new CompletableFuture<Void>();
        result.whenComplete(
                (handle, failure) -> {
                    if (failure instanceof merak.api.DurabilityException known
                            && known.reason() == merak.api.DurabilityException.Reason.OVERLOADED)
                        services.metrics.onRejected();
                });
        var markerReleased = new java.util.concurrent.atomic.AtomicBoolean();
        Runnable releaseMarker =
                () -> {
                    if (original != null && markerReleased.compareAndSet(false, true))
                        original.releaseRunMarker();
                };
        final DurablePreparation preparation;
        try {
            synchronized (lifecycle) {
                if (closed) throw new IllegalStateException("Engine is closed");
                if (active.containsKey(id) || preparing.containsKey(id))
                    throw new IllegalStateException("Run is already active or preparing");
                if ((long) active.size() + preparing.size() >= configuration.maxActiveJobs())
                    throw new RejectedExecutionException("Active job limit reached");
                var selected = backend(execution.backend());
                var admission = new RunAdmission(selected.id, selected.system, id);
                BoundedDispatcher.Reservation observerSlot = null;
                try {
                    if (options.observer().isPresent()) {
                        observerSlot = services.callbacks.reserve(id, "callback");
                    }
                    views =
                            new CompletionViews<>(
                                    result,
                                    id,
                                    services.publications,
                                    services.callbacks,
                                    services.metrics);
                    preparation =
                            new DurablePreparation(
                                    id,
                                    result,
                                    deadline,
                                    releaseMarker,
                                    new WorkScope(
                                            services.taskDispatcher,
                                            java.util.Map.of(),
                                            services.cancellations,
                                            null,
                                            null),
                                    services.storage.options.operationTimeout(),
                                    admission,
                                    execution,
                                    options.observer().orElse(null),
                                    observerSlot);
                    preparing.put(id, preparation);
                } catch (RuntimeException | Error failure) {
                    if (observerSlot != null) observerSlot.dismiss();
                    admission.close();
                    throw failure;
                }
            }
        } catch (RuntimeException | Error failure) {
            releaseMarker.run();
            throw failure;
        }
        deadline.orTimeout(
                        services.storage.options.operationTimeout().toNanos(), TimeUnit.NANOSECONDS)
                .whenComplete(
                        (done, failure) -> {
                            if (failure != null)
                                synchronized (lifecycle) {
                                    if (preparing.remove(id, preparation)) preparation.abort();
                                }
                        });
        try {
            services.storage.execute(
                    id,
                    () -> {
                        preparation.check();
                        return operation.apply(preparation);
                    },
                    (submission, failure) -> {
                        if (failure != null) {
                            synchronized (lifecycle) {
                                preparation.finish();
                                preparation.admission.close();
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
                                                future,
                                                id,
                                                services.publications,
                                                services.callbacks,
                                                services.metrics);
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
                                        DefaultJobHandle.builder()
                                                .id(id)
                                                .executionDescriptor(submission.execution())
                                                .future(future)
                                                .cancel(control::cancel)
                                                .identitySnapshot(
                                                        () ->
                                                                java.util.Optional.of(
                                                                        view.get().identity()))
                                                .snapshot(
                                                        () ->
                                                                java.util.Optional.of(
                                                                        view.get().run()))
                                                .nodeSnapshots(() -> view.get().nodes())
                                                .completionViews(completion)
                                                .events(view.journal::snapshot)
                                                .observe(view.journal::observe)
                                                .plan(() -> view.get().plan())
                                                .graphReference(() -> reference)
                                                .cleanupDiagnostics(() -> view.get().cleanup())
                                                .fanOutSnapshots(() -> view.get().fanOuts())
                                                .loopSnapshots(() -> view.get().loops())
                                                .waitSnapshots(() -> view.get().waits())
                                                .signal(control::signal)
                                                .taskDiagnostics(
                                                        submission.nodes()::taskDiagnostics)
                                                .taskStateSnapshots(() -> view.get().taskStates())
                                                .topologySnapshots(() -> view.get().topologies())
                                                .graphEvolutionUsage(
                                                        () -> view.get().evolutionUsage())
                                                .graphEvolutions(
                                                        query -> view.get().graphEvolutions(query))
                                                .build();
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
                                                session,
                                                preparation.admission);
                                active.put(id, registered);
                                registerObserver(
                                        id,
                                        future,
                                        preparation.observer,
                                        preparation.observerSlot.getAndSet(null));
                                markerReleased.set(true);
                                preparation.finish();
                                preparing.remove(id, preparation);
                                deadline.complete(null);
                                session.ready.whenComplete(
                                        (done, error) -> {
                                            if (error == null) result.complete(handle);
                                            else result.completeExceptionally(error);
                                        });
                                preparation.admission.submit(submission);
                            }
                        } catch (RuntimeException | Error error) {
                            synchronized (lifecycle) {
                                preparation.finish();
                                preparation.admission.close();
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
                preparation.admission.close();
                preparing.remove(id, preparation);
                deadline.complete(null);
            }
            releaseMarker.run();
            result.completeExceptionally(durableFailure(id, failure));
        }
        return views.get();
    }

    private ExecutionProtocol.Submit durableSubmission(
            UUID id,
            MerakJob job,
            long started,
            java.time.Instant created,
            java.util.Optional<java.time.Instant> deadline,
            merak.store.StoredRun stored,
            Values checkpoint,
            DurablePreparation preparation) {
        var execution = preparation.execution;
        configuration.validateExecutionProfiles(job.graph());
        var identities =
                new java.util.concurrent.atomic.AtomicReference<>(
                        merak.api.RunIdentitySnapshot.empty(id));
        var snapshot =
                new java.util.concurrent.atomic.AtomicReference<>(
                        merak.api.RunSnapshot.accepted(id));
        var publication =
                new EventJournal(
                        id,
                        services.observers,
                        configuration.eventHistoryCapacity(),
                        job.graphReference());
        var view = new CommittedRunView(id, publication);
        var journal =
                new EventJournal(
                        id,
                        services.observers,
                        configuration.eventHistoryCapacity(),
                        job.graphReference(),
                        publication,
                        services.storage.options.maxEventsPerCommit());
        var nodes =
                new NodeSnapshotIndex(journal, identities, configuration.eventHistoryCapacity());
        var run = services.resources.run(id);
        nodes.configureTaskStates(
                configuration, services.publications, services.callbacks, services.metrics);
        try {
            var submission =
                    new ExecutionProtocol.Submit(
                            id,
                            job,
                            started,
                            identities,
                            snapshot,
                            nodes,
                            run,
                            null,
                            null,
                            execution);
            if (stored == null) {
                run.admitNodes(job.graph().nodes().size());
                nodes.runState(snapshot.get());
            } else {
                submission =
                        RunController.restoreSubmission(
                                submission,
                                checkpoint,
                                stored.ownerEpoch(),
                                configuration,
                                (recovered, checks) -> {
                                    if (preparation != null) {
                                        preparation
                                                .admission
                                                .notifications()
                                                .prepareRecovery(
                                                        recovered,
                                                        true,
                                                        Math.addExact(
                                                                Math.multiplyExact(
                                                                        configuration
                                                                                .workerThreads(),
                                                                        2),
                                                                1));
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
            var session =
                    new DurableRunSession(
                            services.storage, view, created, deadline, stored, execution);
            return new ExecutionProtocol.Submit(
                    id,
                    job,
                    submission.started(),
                    identities,
                    snapshot,
                    nodes,
                    run,
                    submission.recovery(),
                    session,
                    execution);
        } catch (RuntimeException | Error failure) {
            run.close();
            throw failure;
        }
    }

    private void authorizeRecovery(
            DurablePreparation preparation,
            java.util.List<ExecutionProtocol.RecoveryAuthorization> checks,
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
                            pending.durability().suspended,
                            id,
                            services.publications,
                            services.callbacks,
                            services.metrics);
            pending.admission().suspend();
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
            try (var notification = pending.admission().reference().reserve()) {
                var reply = new CompletableFuture<merak.api.EventReceipt>();
                var views =
                        new CompletionViews<>(
                                reply,
                                id,
                                services.publications,
                                services.callbacks,
                                services.metrics);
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
                if (!notification.publish(new ExecutionProtocol.ReceiveEvent(event, reply))) {
                    reply.complete(
                            new merak.api.EventReceipt(
                                    event.eventId(), merak.api.EventReceipt.Status.TERMINAL));
                }
                return views.get();
            } catch (java.util.concurrent.RejectedExecutionException full) {
                if (pending.snapshot().get().state().terminal() || pending.future().isDone())
                    return CompletableFuture.completedStage(
                            new merak.api.EventReceipt(
                                    event.eventId(), merak.api.EventReceipt.Status.TERMINAL));
                throw full;
            }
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
            pending.admission().close();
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
                services.metrics.onTerminal(result.status());
            else if (result.cause() instanceof merak.api.RunSuspendedException)
                services.metrics.onDurableSuspension();
            else services.metrics.onDurableOwnerFailure();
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
                            pending.durability() == null ? null : services.terminalStates,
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
        return services.executionDispatchers.values().stream()
                .mapToInt(dispatcher -> dispatcher.statistics().running())
                .sum();
    }

    public int queuedTaskCount() {
        return services.executionDispatchers.values().stream()
                .mapToInt(dispatcher -> dispatcher.statistics().queued())
                .sum();
    }

    public int materializedNodeCount() {
        return services.nodeCells.get();
    }

    public int runningCompilationCount() {
        return services.compilationDispatcher.statistics().running();
    }

    public int queuedCompilationCount() {
        return services.compilationDispatcher.statistics().queued();
    }

    public merak.api.CancellationStatistics cancellationStatistics() {
        return services.cancellations.snapshot();
    }

    public merak.api.AsyncStatistics asyncStatistics() {
        return services.asynchronous.snapshot();
    }

    public merak.api.AsyncOperationStatistics asyncOperationStatistics() {
        return services.resources.operations().snapshot();
    }

    public merak.api.ObservationStatistics observationStatistics() {
        return new merak.api.ObservationStatistics(
                services.callbacks.snapshot(),
                services.publications.snapshot(),
                services.observers.snapshot());
    }

    public merak.api.ObservationStatistics.Dispatch storageStatistics() {
        return services.storage == null
                ? merak.api.ObservationStatistics.Dispatch.empty()
                : services.storage.snapshot();
    }

    public merak.api.RuntimeStatistics runtimeStatistics() {
        var capacity = services.controlCapacity.snapshot();
        var observed =
                new java.util.EnumMap<merak.runtime.BackendId, merak.api.BackendStatistics>(
                        merak.runtime.BackendId.class);
        backends.forEach((id, backend) -> observed.put(id, backend.system.statistics()));
        var executions = new java.util.TreeMap<String, merak.api.ExecutionStatistics>();
        var catalog = configuration.executionProfileCatalog();
        services.executionDispatchers.forEach(
                (id, dispatcher) -> {
                    var counts = dispatcher.statistics();
                    executions.put(
                            id,
                            new merak.api.ExecutionStatistics(
                                    catalog.get(id),
                                    counts.queued(),
                                    counts.running(),
                                    counts.retainedSlots(),
                                    dispatcher.isShutdown()));
                });
        return new merak.api.RuntimeStatistics(
                capacity.capacity(), capacity.occupied(), capacity.sealed(), observed, executions);
    }

    public merak.api.ResourceStatistics resourceStatistics() {
        return services.resources.snapshot(services.nodeCells.get());
    }

    /** Idempotently cancels pending jobs and shuts down owned resources. Interruption is best effort. */
    @Override
    public void close() {
        synchronized (lifecycle) {
            if (closed) return;
            closed = true;
            endPreparations();
            if (services.terminalStates != null) services.terminalStates.close();
        }
        var acknowledgements = new java.util.ArrayList<CompletableFuture<Void>>();
        var interrupted = new java.util.concurrent.atomic.AtomicBoolean(Thread.interrupted());
        var budget =
                new DeadlineBudget(
                        System.nanoTime(), Duration.ofMillis(configuration.closeTimeoutMillis()));
        Throwable failure = null;
        try {
            for (var runtime : backends.values()) {
                if (runtime.termination.isDone()) continue;
                var stopped = new CompletableFuture<Void>();
                acknowledgements.add(stopped);
                if (!runtime.shutdown.publish(new ExecutionProtocol.Shutdown(stopped))) {
                    stopped.completeExceptionally(
                            new IllegalStateException(
                                    "Runtime stopped before shutdown acknowledgement: "
                                            + runtime.id));
                }
            }
            awaitShutdown(
                    CompletableFuture.allOf(acknowledgements.toArray(CompletableFuture[]::new)),
                    budget,
                    interrupted);
            services.asynchronous.close();
            while (true) {
                try {
                    if (!services.asynchronous.awaitDrained(budget.remainingNanos()))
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
                services.close();
                Throwable terminationFailure = null;
                for (var runtime : backends.values()) {
                    try {
                        runtime.system.terminate();
                    } catch (RuntimeException | Error cleanup) {
                        if (terminationFailure == null) terminationFailure = cleanup;
                        else if (terminationFailure != cleanup)
                            terminationFailure.addSuppressed(cleanup);
                    }
                }
                try {
                    awaitShutdown(
                            CompletableFuture.allOf(
                                    backends.values().stream()
                                            .map(value -> value.termination)
                                            .toArray(CompletableFuture[]::new)),
                            budget,
                            interrupted);
                } catch (Exception cleanup) {
                    if (terminationFailure == null) terminationFailure = cleanup;
                    else if (terminationFailure != cleanup)
                        terminationFailure.addSuppressed(cleanup);
                }
                if (terminationFailure != null) {
                    if (failure == null) failure = terminationFailure;
                    else if (failure != terminationFailure)
                        failure.addSuppressed(terminationFailure);
                }
                services.awaitTermination(budget, interrupted);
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
}
