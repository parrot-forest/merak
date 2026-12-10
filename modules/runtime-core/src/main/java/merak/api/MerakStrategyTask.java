package merak.api;

import merak.core.task.TaskInputs;
import merak.core.task.TaskOutput;
import merak.exception.CheckException;
import merak.api.MerakJob;
import merak.annotation.RegisterTask;
import merak.core.task.Task;
import merak.api.MerakTaskContext;
import merak.util.CheckUtil;
import io.vavr.control.Try;

@RegisterTask
public class MerakStrategyTask extends Task {
    public static final String TASK_TYPE = "strategy_task";
    private String strategyName;
    private String taskId = null;

    public MerakStrategyTask() {
        super();
    }

    public MerakStrategyTask(MerakJob job) {
        super(job);
    }

    public MerakStrategyTask setStrategyName(String strategyName) {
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
    public <T> void onSendExecuteTaskOutput(MerakTaskContext ctx, TaskOutput<T> output) {}

    @Override
    public <T> void onReceiveTaskInputs(MerakTaskContext ctx, TaskInputs<T> inputs) {}

    @Override
    public Try<Void> verifyBeforeAddPipeline() {
        if (getJobName() == null || getJobName().isBlank()) {
            return Try.failure(new CheckException("JobName not name"));
        }
        if (getStrategyName() == null || getStrategyName().isBlank()) {
            return Try.failure(
                    new CheckException(
                            String.format(
                                    "MerakStrategyTask(%s) not name", getClass().getSimpleName())));
        }
        if (taskId() == null || taskId().isBlank()) {
            return Try.failure(new CheckException("MerakStrategyTask not taskid"));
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
    public String taskId() {
        if (taskId == null)
            throw new IllegalStateException("Strategy name has not been initialized");
        return taskId;
    }

    @Override
    public boolean preExecute(MerakTaskContext context) {
        return true;
    }

    @Override
    public void postExecute(MerakTaskContext context) {}

    @Override
    public void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException("Override execute(MerakTaskContext)");
    }
}
