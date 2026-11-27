package merak.core.task;

import merak.api.MerakJob;
import io.vavr.control.Try;

import java.lang.reflect.Field;

public abstract class Task implements merak.api.Task {
    /** 策略子类可直接作为统一图的 Task 使用。 */
    @Override public final void execute(merak.api.MerakTaskContext context) {
        merak.internal.TaskGraphCompiler.executeStrategy(this, context);
    }
    /** 所有策略构图方式共用相同的验证与收尾契约。 */
    public final void executeWithLifecycle(TaskContext context) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException("Task cancelled");
        verifyBeforeExecute().get();
        boolean execute = preExecute(context);
        Throwable failure = null;
        try { if (execute) execute(context); }
        catch (RuntimeException | Error exception) { failure = exception; throw exception; }
        finally {
            try { postExecute(context); }
            catch (RuntimeException | Error exception) {
                if (failure == null) throw exception;
                if (failure != exception) failure.addSuppressed(exception);
            }
        }
    }
    private TaskId taskId = null;
    private MerakJob job = null;
    private String jobName = "";

    public static String taskType(Class<? extends Task> taskClass) {
        try {
            Field field = taskClass.getField("TASK_TYPE");
            field.setAccessible(true);
            return (String)field.get(null);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public Task() {
    }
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
        return (T)this;
    }

    public String taskType() {
        try {
            Field field = this.getClass().getField("TASK_TYPE");
            field.setAccessible(true);
            return (String)field.get(this);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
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
