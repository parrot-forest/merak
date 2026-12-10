package merak;

import merak.api.*;
import merak.internal.RuntimeManager;

import java.util.Objects;
import java.util.UUID;

/** 唯一执行入口：策略节点、代码构图和 JSON 构图均编译到同一运行时。 */
public final class MerakEngine implements AutoCloseable {
    private final RuntimeManager runtime;
    private final MerakConfigurator configuration;
    private final ExtensionRegistry extensions;
    private final merak.metrics.Metrics metrics;
    private boolean closed;

    private MerakEngine(MerakConfigurator configuration) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.extensions = configuration.extensions();
        this.metrics = merak.metrics.Metrics.create();
        this.runtime = RuntimeManager.createAndStart(configuration, metrics);
    }

    public static MerakEngine createAndStart() {
        return createAndStart(MerakConfigurator.defaultConf());
    }

    public static MerakEngine createAndStart(MerakConfigurator configuration) {
        return new MerakEngine(configuration);
    }

    public ExtensionRegistry extensions() {
        return extensions;
    }

    public MerakConfigurator configuration() {
        return configuration;
    }

    public MerakJob newJob() {
        running();
        MerakJob job = new MerakJob();
        job.setDslParserType(configuration.defaultDslParserType());
        job.setDagSchedulerType(configuration.defaultDagSchedulerType());
        job.setTimeout(configuration.defaultTaskTimeout());
        job.setTimeoutUnit(configuration.defaultTaskTimeoutUnit());
        return job;
    }

    public JobHandle submit(MerakJob job) {
        return submit(job, RunOptions.defaults());
    }

    public java.util.concurrent.CompletionStage<JobHandle> submitDurable(MerakJob job) {
        return submitDurable(job, RunOptions.defaults());
    }

    public java.util.concurrent.CompletionStage<JobHandle> submitDurable(
            MerakJob job, RunOptions options) {
        var active = running();
        active.validateOptions(Objects.requireNonNull(options, "options"));
        Objects.requireNonNull(job, "job");
        if (!job.tryBeginRun()) throw new IllegalStateException("Job is already running");
        metrics.onSubmission();
        try {
            return active.submitDurable(job, options);
        } catch (RuntimeException | Error failure) {
            if (failure instanceof java.util.concurrent.RejectedExecutionException)
                metrics.onRejected();
            job.endRun();
            throw failure;
        }
    }

    public java.util.concurrent.CompletionStage<JobHandle> resume(UUID runId) {
        return resume(runId, RunOptions.defaults());
    }

    public java.util.concurrent.CompletionStage<JobHandle> resume(UUID runId, RunOptions options) {
        var active = running();
        active.validateOptions(Objects.requireNonNull(options, "options"));
        metrics.onSubmission();
        try {
            return active.resume(Objects.requireNonNull(runId), options);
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

    public JobHandle submit(MerakJob job, RunOptions options) {
        RuntimeManager selected = running();
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(options, "options");
        selected.validateOptions(options);
        if (!job.tryBeginRun()) throw new IllegalStateException("Job is already running");
        metrics.onSubmission();
        try {
            JobHandle handle;
            synchronized (this) {
                if (closed) throw new IllegalStateException("Engine is not running");
                handle = selected.submit(job, options);
            }
            return handle;
        } catch (RuntimeException | Error failure) {
            if (failure instanceof java.util.concurrent.RejectedExecutionException)
                metrics.onRejected();
            job.endRun();
            throw failure;
        }
    }

    public boolean cancel(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        synchronized (this) {
            return !closed && running().cancel(jobId);
        }
    }

    public int activeJobCount() {
        return runtime.activeJobCount();
    }

    public int runningTaskCount() {
        return runtime.runningTaskCount();
    }

    public int queuedTaskCount() {
        return runtime.queuedTaskCount();
    }

    public int materializedNodeCount() {
        return runtime.materializedNodeCount();
    }

    public int runningCompilationCount() {
        return runtime.runningCompilationCount();
    }

    public int queuedCompilationCount() {
        return runtime.queuedCompilationCount();
    }

    public CancellationStatistics cancellationStatistics() {
        return runtime.cancellationStatistics();
    }

    public merak.api.AsyncStatistics asyncStatistics() {
        return runtime.asyncStatistics();
    }

    public merak.api.AsyncOperationStatistics asyncOperationStatistics() {
        return runtime.asyncOperationStatistics();
    }

    public ObservationStatistics observationStatistics() {
        return runtime.observationStatistics();
    }

    public ObservationStatistics.Dispatch storageStatistics() {
        return runtime.storageStatistics();
    }

    public RuntimeStatistics runtimeStatistics() {
        return runtime.runtimeStatistics();
    }

    public ResourceStatistics resourceStatistics() {
        return runtime.resourceStatistics();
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

    private synchronized RuntimeManager running() {
        if (closed) throw new IllegalStateException("Engine is not running");
        return runtime;
    }

    @Override
    public void close() {
        RuntimeManager active;
        synchronized (this) {
            if (closed) return;
            closed = true;
            active = runtime;
        }
        active.close();
    }
}
