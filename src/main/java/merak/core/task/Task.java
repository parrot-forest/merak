package merak.core.task;

import merak.api.MerakJob;
import io.vavr.control.Try;

public abstract class Task implements merak.api.Task {
    /** 策略子类可直接作为统一图的 Task 使用。 */
    @Override
    public final void execute(merak.api.MerakTaskContext context) {
        merak.internal.TaskGraphCompiler.executeStrategy(this, context);
    }

    /** 所有策略构图方式共用相同的验证与收尾契约。 */
    public final void executeWithLifecycle(TaskContext context) {
        if (this instanceof merak.api.AsyncTask)
            throw new UnsupportedOperationException(
                    "Async strategy tasks require the unified asynchronous pipeline");
        try (var execution = beginRuntimeExecution()) {
            executeLifecycle(context);
        }
    }

    /** 运行时适配器跨异步等待持有同一实例占用；失败或post结束后必须释放。 */
    public final RuntimeExecution beginRuntimeExecution() {
        if (!executing.compareAndSet(false, true))
            throw new IllegalStateException(
                    "A mutable strategy Task is already executing; provide a per-run factory");
        return new RuntimeExecution(executing);
    }

    public static final class RuntimeExecution implements AutoCloseable {
        private final java.util.concurrent.atomic.AtomicReference<
                        java.util.concurrent.atomic.AtomicBoolean>
                gate;

        private RuntimeExecution(java.util.concurrent.atomic.AtomicBoolean gate) {
            this.gate = new java.util.concurrent.atomic.AtomicReference<>(gate);
        }

        @Override
        public void close() {
            var held = gate.getAndSet(null);
            if (held != null) held.set(false);
        }
    }

    private final java.util.concurrent.atomic.AtomicBoolean executing =
            new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean factoryClaimed =
            new java.util.concurrent.atomic.AtomicBoolean();

    /** 声明式节点工厂专用：每次运行必须提供新的Task实例。 */
    public final void claimFactoryInstance() {
        if (!factoryClaimed.compareAndSet(false, true))
            throw new IllegalArgumentException("Declared node factory reused a Task instance");
    }

    private void executeLifecycle(TaskContext context) {
        if (Thread.currentThread().isInterrupted())
            throw new java.util.concurrent.CancellationException("Task cancelled");
        verifyBeforeExecute().get();
        onReceiveTaskInputs(context, context.snapshotInputs());
        boolean execute = preExecute(context);
        Throwable failure = null;
        try {
            if (execute) execute(context);
        } catch (RuntimeException | Error exception) {
            failure = exception;
            throw exception;
        } finally {
            try {
                postExecute(context);
            } catch (RuntimeException | Error exception) {
                if (failure == null) throw exception;
                if (failure != exception) failure.addSuppressed(exception);
            }
        }
        onSendExecuteTaskOutput(context, new TaskOutput<>(context.snapshotOutput()));
    }

    private TaskId taskId = null;
    private MerakJob job = null;
    private String jobName = "";

    public static String taskType(Class<? extends Task> taskClass) {
        return merak.internal.TaskMetadata.type(taskClass);
    }

    public Task() {}

    public Task(MerakJob job) {
        setJob(job);
    }

    public Task setJob(MerakJob job) {
        this.job = job;
        return this;
    }

    public MerakJob getJob() {
        return this.job;
    }

    public Task setJobName(String jobName) {
        this.jobName = jobName;
        return this;
    }

    public String getJobName() {
        return jobName;
    }

    public Task initBaseTask() {
        taskId = new TaskId(jobName, taskType());
        taskId.createTaskId();
        initTask();
        return this;
    }

    public TaskId getTaskId() {
        return this.taskId;
    }

    public <T extends Task> T cast() {
        return (T) this;
    }

    public String taskType() {
        return merak.internal.TaskMetadata.instanceType(this);
    }

    public abstract String taskId();

    // called after newTask
    public abstract Task initTask();

    //
    public abstract <T> void onSendExecuteTaskOutput(TaskContext ctx, TaskOutput<T> output);

    public abstract <T> void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs);

    public abstract boolean preExecute(TaskContext ctx);

    public abstract void postExecute(TaskContext ctx);

    public abstract void execute(TaskContext ctx);

    public abstract Try<Void> verifyBeforeAddPipeline();

    public abstract Try<Void> verifyBeforeAddJobInfo();

    public abstract Try<Void> verifyBeforeExecute();
}
