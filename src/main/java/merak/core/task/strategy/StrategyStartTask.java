package merak.core.task.strategy;

import merak.annotation.RegisterTask;
import merak.core.task.TaskContext;
import merak.core.task.systemtask.StartTask;

@RegisterTask
public class StrategyStartTask extends StartTask {
    public static final String TASK_TYPE = "strategy_start_task";

    @Override
    public void execute(TaskContext ctx) {
        strategyStartExecute(ctx);
    }

    public void strategyStartExecute(TaskContext ctx) {
        throw new UnsupportedOperationException(
                "Override strategyStartExecute(TaskContext) or implement MerakStrategyStartTask.merakStrategyStartExecute");
    }
}
