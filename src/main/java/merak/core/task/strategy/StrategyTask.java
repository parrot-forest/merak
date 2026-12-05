package merak.core.task.strategy;

import merak.core.task.TaskInputs;
import merak.core.task.TaskOutput;
import merak.exception.CheckException;
import merak.api.MerakJob;
import merak.annotation.RegisterTask;
import merak.core.task.Task;
import merak.core.task.TaskContext;
import merak.util.CheckUtil;
import io.vavr.control.Try;

@RegisterTask
public class StrategyTask extends Task {
    public static final String TASK_TYPE = "strategy_task";
    private String strategyName;
    private String taskId = null;

    public StrategyTask() {
        super();
    }

    public StrategyTask(MerakJob job) {
        super(job);
    }

    public StrategyTask setStrategyName(String strategyName) {
        CheckUtil.checkName(strategyName)
                .orElseRun(
                        e -> {
                            throw (RuntimeException) e;
                        });
        this.strategyName = strategyName;
        this.taskId = strategyName + "_" + getTaskId().toString();
        return this;
    }

    public String getStrategyName() {
        return this.strategyName;
    }

    @Override
    public Task initTask() {
        return this;
    }

    @Override
    public <T> void onSendExecuteTaskOutput(TaskContext ctx, TaskOutput<T> output) {}

    @Override
    public <T> void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs) {}

    @Override
    public Try<Void> verifyBeforeAddPipeline() {
        if (getJobName() == null || getJobName().isBlank()) {
            return Try.failure(new CheckException("JobName not name"));
        }
        if (getStrategyName() == null || getStrategyName().isBlank()) {
            return Try.failure(
                    new CheckException(
                            String.format(
                                    "StrategyTask(%s) not name", getClass().getSimpleName())));
        }
        if (taskId() == null || taskId().isBlank()) {
            return Try.failure(new CheckException("StrategyTask not taskid"));
        }
        return Try.success(null);
    }

    @Override
    public Try<Void> verifyBeforeAddJobInfo() {
        if (getJobName() == null || getJobName().isBlank()) {
            return Try.failure(new CheckException("JobName not name"));
        }
        return Try.success(null);
    }

    @Override
    public Try<Void> verifyBeforeExecute() {
        return Try.success(null);
    }

    @Override
    public String taskType() {
        return super.taskType();
    }

    @Override
    public String taskId() {
        if (taskId == null)
            throw new IllegalStateException("Strategy name has not been initialized");
        return taskId;
    }

    @Override
    public boolean preExecute(TaskContext ctx) {
        return preStrategyExecute(ctx);
    }

    @Override
    public void postExecute(TaskContext ctx) {
        postStrategyExecute(ctx);
    }

    @Override
    public void execute(TaskContext ctx) {
        strategyExecute(ctx);
    }

    public boolean preStrategyExecute(TaskContext ctx) {
        return true;
    }

    public void postStrategyExecute(TaskContext ctx) {}

    public void strategyExecute(TaskContext ctx) {
        throw new UnsupportedOperationException(
                "Override strategyExecute(TaskContext) or implement MerakStrategyTask.merakStrategyExecute");
    }
}
