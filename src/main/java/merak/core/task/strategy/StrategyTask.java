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
import org.apache.commons.lang3.StringUtils;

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
        CheckUtil.checkName(strategyName).orElseRun(e -> {throw (RuntimeException)e;});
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
    public <T> void onSendExecuteTaskOutput(TaskContext ctx, TaskOutput<T> output) {
    }

    @Override
    public <T> void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs) {
    }

    @Override
    public Try<Void> verifyBeforeAddPipeline() {
        if (getJobName() == null || StringUtils.isBlank(getJobName())) {
            return Try.failure(new CheckException("JobName not name"));
        }
        if (getStrategyName() == null || StringUtils.isBlank(getStrategyName())) {
            return Try.failure(new CheckException(String.format("StrategyTask(%s) not name", getClass().getSimpleName())));
        }
        if (taskId() == null || StringUtils.isBlank(taskId())) {
            return Try.failure(new CheckException("StrategyTask not taskid"));
        }
        return Try.success(null);
    }

    @Override
    public Try<Void> verifyBeforeAddJobInfo() {
        if (getJobName() == null || StringUtils.isBlank(getJobName())) {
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
        return TASK_TYPE;
    }

    @Override
    public String taskId() {
        assert taskId != null;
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

    public void postStrategyExecute(TaskContext ctx) {
    }

    public void strategyExecute(TaskContext ctx) {
        throw new UnsupportedOperationException("strategyExecute not implemented yet.");
    }
}
