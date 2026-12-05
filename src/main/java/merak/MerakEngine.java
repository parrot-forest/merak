package merak;

import merak.api.*;
import merak.core.dag.DAGScheduler;
import merak.core.dag.DAGSchedulerCreate;
import merak.core.dsl.DSLParser;
import merak.core.dsl.DSLParserCreate;
import merak.core.task.TaskFactory;
import merak.internal.ActorRuntime;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;

/** 唯一执行入口：策略节点、代码构图和 JSON 构图均编译到同一运行时。 */
public final class MerakEngine implements AutoCloseable {
    private ActorRuntime runtime;
    private MerakConfigurator configuration;
    private boolean closed;
    private ExtensionRegistry extensionSource;
    private ExtensionRegistry extensions;
    private merak.store.DurabilityOptions durabilitySource;
    private final merak.metrics.Metrics metrics = merak.metrics.Metrics.create();

    public MerakEngine() {
        extensionSource = null;
    }

    public MerakEngine(ExtensionRegistry extensions) {
        extensionSource = Objects.requireNonNull(extensions, "extensions");
    }

    public MerakEngine(ExtensionRegistry extensions, merak.store.DurabilityOptions durability) {
        this(extensions);
        durabilitySource = Objects.requireNonNull(durability, "durability");
    }

    public static MerakEngine createAndStart() {
        return createAndStart(MerakConfigurator.defaultConf());
    }

    public static MerakEngine createAndStart(MerakConfigurator configuration) {
        MerakEngine engine = new MerakEngine();
        engine.startMerakEngine(configuration);
        return engine;
    }

    public static MerakEngine createAndStart(
            MerakConfigurator configuration, ExtensionRegistry extensions) {
        MerakEngine engine = new MerakEngine(extensions);
        engine.startMerakEngine(configuration);
        return engine;
    }

    public static MerakEngine createAndStart(
            MerakConfigurator configuration,
            ExtensionRegistry extensions,
            merak.store.DurabilityOptions durability) {
        MerakEngine engine = new MerakEngine(extensions, durability);
        engine.startMerakEngine(configuration);
        return engine;
    }

    public synchronized void startMerakEngine(MerakConfigurator config) {
        if (closed || runtime != null)
            throw new IllegalStateException("Engine already started or closed");
        MerakConfigurator snapshot =
                Objects.requireNonNull(config, "configuration").toBuilder().build();
        ExtensionRegistry registry =
                extensionSource == null
                        ? ExtensionRegistry.compatibilitySnapshot()
                        : extensionSource.snapshot();
        snapshot.validate(registry);
        if (extensionSource == null) registry = registry.withDiscoveredTasks();
        runtime =
                durabilitySource == null
                        ? ActorRuntime.createAndStart(snapshot, metrics, registry)
                        : ActorRuntime.createAndStart(
                                snapshot, metrics, registry, durabilitySource);
        configuration = snapshot;
        extensions = registry;
        extensionSource = null;
        durabilitySource = null;
    }

    public synchronized ExtensionRegistry extensions() {
        if (extensions == null) throw new IllegalStateException("Engine has not been started");
        return extensions;
    }

    public synchronized MerakConfigurator configuration() {
        if (configuration == null) throw new IllegalStateException("Engine has not been started");
        return configuration.toBuilder().build();
    }

    public MerakJob newJob() {
        running();
        MerakJob job = new MerakJob();
        job.setExecutorType(configuration.getDefaultExecutorType());
        job.setDslParserType(configuration.getDefaultDslParserType());
        job.setDagSchedulerType(configuration.getDefaultDagSchedulerType());
        job.setTimeout(configuration.getDefaultTaskTimeout());
        job.setTimeoutUnit(configuration.getDefaultTaskTimeoutUnit());
        job.setJobResourceType(MerakJobResourceType.FIXED);
        return job;
    }

    public JobHandle submit(MerakJob job) {
        return submit(job, null, null);
    }

    public java.util.concurrent.CompletionStage<JobHandle> submitDurable(MerakJob job) {
        var active = running();
        Objects.requireNonNull(job, "job");
        if (!job.tryBeginRun()) throw new IllegalStateException("Job is already running");
        metrics.onSubmission();
        try {
            return active.submitDurable(job);
        } catch (RuntimeException | Error failure) {
            if (failure instanceof java.util.concurrent.RejectedExecutionException)
                metrics.onRejected();
            job.endRun();
            throw failure;
        }
    }

    public java.util.concurrent.CompletionStage<JobHandle> resume(UUID runId) {
        var active = running();
        metrics.onSubmission();
        try {
            return active.resume(Objects.requireNonNull(runId));
        } catch (java.util.concurrent.RejectedExecutionException full) {
            metrics.onRejected();
            throw full;
        }
    }

    public java.util.concurrent.CompletionStage<Void> suspend(UUID runId) {
        return running().suspend(Objects.requireNonNull(runId));
    }

    /** 显式终态业务状态对账；既有JobHandle是终态时的确认帧，最新对账数据从此通道读取。 */
    public TaskStateAccess terminalTaskState(UUID runId, long ownerEpoch) {
        return running().terminalTaskState(Objects.requireNonNull(runId), ownerEpoch);
    }

    private JobHandle submit(
            MerakJob job,
            BiConsumer<MerakJobResult, Throwable> callback,
            Function<Throwable, MerakJobResult> failureHandler) {
        ActorRuntime selected = running();
        Objects.requireNonNull(job, "job");
        if (!job.tryBeginRun()) throw new IllegalStateException("Job is already running");
        metrics.onSubmission();
        try {
            JobHandle handle;
            synchronized (this) {
                if (closed || runtime != selected)
                    throw new IllegalStateException("Engine is not running");
                handle = selected.submit(job, callback, failureHandler);
            }
            return handle;
        } catch (RuntimeException | Error failure) {
            if (failure instanceof java.util.concurrent.RejectedExecutionException)
                metrics.onRejected();
            job.endRun();
            throw failure;
        }
    }

    public CompletableFuture<MerakJobResult> runJobAsync(MerakJob job) {
        return submit(job).completion().toCompletableFuture();
    }

    public MerakJobResult runJob(MerakJob job) throws InterruptedException {
        JobHandle handle = submit(job);
        try {
            return handle.await();
        } catch (InterruptedException interrupted) {
            handle.cancel();
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    public MerakJobResult runJob(MerakJob job, long timeout, TimeUnit unit)
            throws InterruptedException {
        return runJob(
                job.withTimeout(
                        java.time.Duration.ofNanos(
                                merak.internal.Durations.checkedNanos(timeout, unit))));
    }

    public void runJobWithCallBack(MerakJob job, BiConsumer<MerakJobResult, Throwable> callback) {
        runJobWithCallBack(job, callback, failure -> null);
    }

    public void runJobWithCallBack(
            MerakJob job,
            BiConsumer<MerakJobResult, Throwable> callback,
            Function<Throwable, MerakJobResult> onCallbackFailure) {
        Objects.requireNonNull(callback, "callback");
        Objects.requireNonNull(onCallbackFailure, "onCallbackFailure");
        submit(job, callback, onCallbackFailure);
    }

    public boolean cancel(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        synchronized (this) {
            return !closed && running().cancel(jobId);
        }
    }

    public int activeJobCount() {
        return runtime == null ? 0 : runtime.activeJobCount();
    }

    public int runningTaskCount() {
        return runtime == null ? 0 : runtime.runningTaskCount();
    }

    public int queuedTaskCount() {
        return runtime == null ? 0 : runtime.queuedTaskCount();
    }

    public int materializedNodeCount() {
        return runtime == null ? 0 : runtime.materializedNodeCount();
    }

    public int runningCompilationCount() {
        return runtime == null ? 0 : runtime.runningCompilationCount();
    }

    public int queuedCompilationCount() {
        return runtime == null ? 0 : runtime.queuedCompilationCount();
    }

    public CancellationStatistics cancellationStatistics() {
        return runtime == null ? CancellationStatistics.empty() : runtime.cancellationStatistics();
    }

    public merak.api.AsyncStatistics asyncStatistics() {
        return runtime == null ? merak.api.AsyncStatistics.empty() : runtime.asyncStatistics();
    }

    public merak.api.AsyncOperationStatistics asyncOperationStatistics() {
        return runtime == null
                ? merak.api.AsyncOperationStatistics.empty()
                : runtime.asyncOperationStatistics();
    }

    public ObservationStatistics observationStatistics() {
        return runtime == null ? ObservationStatistics.empty() : runtime.observationStatistics();
    }

    public ObservationStatistics.Dispatch storageStatistics() {
        return runtime == null
                ? ObservationStatistics.Dispatch.empty()
                : runtime.storageStatistics();
    }

    public ResourceStatistics resourceStatistics() {
        return runtime == null ? ResourceStatistics.empty() : runtime.resourceStatistics();
    }

    public merak.metrics.Metrics.Snapshot metrics() {
        return metrics.snapshot();
    }

    public merak.metrics.Metrics.GraphEvolutionMetrics graphEvolutionMetrics() {
        return metrics.graphEvolutionSnapshot();
    }

    public synchronized boolean isClosed() {
        return closed;
    }

    public MerakStatusInfo getStatusInfo() {
        MerakStatusInfo status = new MerakStatusInfo();
        status.setRunJobNumber(activeJobCount());
        return status;
    }

    public static void registerMerakTask(
            Class<? extends merak.core.task.Task> type, boolean checkAlready) {
        TaskFactory.registerTask(type, checkAlready);
    }

    public static void registerDslParser(String name, DSLParser parser) {
        DSLParserCreate.registerDSLParser(name, parser);
    }

    public static void registerDagScheduler(String name, DAGScheduler scheduler) {
        DAGSchedulerCreate.registerDAGScheduler(name, scheduler);
    }

    public static void registerDslParserFactory(
            String name, java.util.function.Supplier<? extends DSLParser> factory) {
        DSLParserCreate.registerFactory(name, factory);
    }

    public static void registerDagSchedulerFactory(
            String name, java.util.function.Supplier<? extends DAGScheduler> factory) {
        DAGSchedulerCreate.registerFactory(name, factory);
    }

    private synchronized ActorRuntime running() {
        if (closed || runtime == null) throw new IllegalStateException("Engine is not running");
        return runtime;
    }

    @Override
    public void close() {
        ActorRuntime active;
        synchronized (this) {
            if (closed) return;
            closed = true;
            active = runtime;
            extensionSource = null;
            durabilitySource = null;
        }
        if (active != null) active.close();
    }
}
