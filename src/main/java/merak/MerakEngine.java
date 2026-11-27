package merak;

import merak.annotation.AnnotationProcesser;
import merak.api.*;
import merak.core.dag.DAGScheduler;
import merak.core.dag.DAGSchedulerCreate;
import merak.core.dsl.DSLParser;
import merak.core.dsl.DSLParserCreate;
import merak.core.task.TaskFactory;
import merak.internal.ActorRuntime;
import merak.internal.TaskGraphCompiler;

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

    public MerakEngine() { }
    public static MerakEngine createAndStart() { return createAndStart(MerakConfigurator.defaultConf()); }
    public static MerakEngine createAndStart(MerakConfigurator configuration) {
        MerakEngine engine = new MerakEngine();
        engine.startMerakEngine(configuration);
        return engine;
    }

    public synchronized void startMerakEngine(MerakConfigurator config) {
        if (closed || runtime != null) throw new IllegalStateException("Engine already started or closed");
        MerakConfigurator snapshot = Objects.requireNonNull(config, "configuration").toBuilder().build();
        snapshot.validate();
        AnnotationProcesser.process(false);
        runtime = ActorRuntime.createAndStart(snapshot);
        configuration = snapshot;
    }

    public MerakConfigurator configuration() { return configuration.toBuilder().build(); }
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
        running();
        Objects.requireNonNull(job, "job");
        if (!job.tryBeginRun()) throw new IllegalStateException("Job is already running");
        try {
            MerakJob compiled = TaskGraphCompiler.compile(job, configuration);
            JobHandle handle = runtime.submit(compiled);
            CompletableFuture<MerakJobResult> completion = handle.completion()
                    .whenComplete((result, failure) -> job.endRun()).toCompletableFuture();
            return new JobHandle(handle.id(), completion, handle::cancel);
        } catch (Throwable failure) {
            job.endRun();
            if (failure instanceof java.util.concurrent.RejectedExecutionException rejected) throw rejected;
            if (failure instanceof Error error) throw error;
            // 构图错误也通过同一种终态结果返回，避免同步和异步的错误契约不同。
            UUID id = UUID.randomUUID();
            MerakJobResult result = MerakJobResult.completed(id, job.getJobName() == null ? "unnamed" : job.getJobName(),
                    MerakJobResult.Status.FAILED, java.util.Map.of(), Values.empty(), failure, java.time.Duration.ZERO);
            return new JobHandle(id, CompletableFuture.completedFuture(result), () -> false);
        }
    }

    public CompletableFuture<MerakJobResult> runJobAsync(MerakJob job) { return submit(job).completion().toCompletableFuture(); }
    public MerakJobResult runJob(MerakJob job) throws InterruptedException {
        JobHandle handle = submit(job);
        try { return handle.await(); }
        catch (InterruptedException interrupted) {
            handle.cancel();
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }
    public MerakJobResult runJob(MerakJob job, long timeout, TimeUnit unit) throws InterruptedException {
        return runJob(job.withTimeout(java.time.Duration.ofNanos(unit.toNanos(timeout))));
    }
    public void runJobWithCallBack(MerakJob job, BiConsumer<MerakJobResult, Throwable> callback) {
        runJobWithCallBack(job, callback, failure -> { org.slf4j.LoggerFactory.getLogger(MerakEngine.class)
                .error("Job callback failed", failure); return null; });
    }
    public void runJobWithCallBack(MerakJob job, BiConsumer<MerakJobResult, Throwable> callback,
                                   Function<Throwable, MerakJobResult> onCallbackFailure) {
        runJobAsync(job).whenComplete(callback).exceptionally(onCallbackFailure);
    }
    public boolean cancel(UUID jobId) {
        Objects.requireNonNull(jobId, "jobId");
        synchronized (this) { return !closed && running().cancel(jobId); }
    }
    public int activeJobCount() { return runtime == null ? 0 : runtime.activeJobCount(); }
    public int runningTaskCount() { return runtime == null ? 0 : runtime.runningTaskCount(); }
    public int queuedTaskCount() { return runtime == null ? 0 : runtime.queuedTaskCount(); }
    public synchronized boolean isClosed() { return closed; }
    public MerakStatusInfo getStatusInfo() {
        MerakStatusInfo status = new MerakStatusInfo(); status.setRunJobNumber(activeJobCount()); return status;
    }
    public static void registerMerakTask(Class<? extends merak.core.task.Task> type, boolean checkAlready) {
        TaskFactory.registerTask(type, checkAlready);
    }
    public static void registerDslParser(String name, DSLParser parser) { DSLParserCreate.registerDSLParser(name, parser); }
    public static void registerDagScheduler(String name, DAGScheduler scheduler) { DAGSchedulerCreate.registerDAGScheduler(name, scheduler); }

    private synchronized ActorRuntime running() {
        if (closed || runtime == null) throw new IllegalStateException("Engine is not running");
        return runtime;
    }
    @Override public void close() {
        ActorRuntime active;
        synchronized (this) { if (closed) return; closed = true; active = runtime; }
        if (active != null) active.close();
    }
}
