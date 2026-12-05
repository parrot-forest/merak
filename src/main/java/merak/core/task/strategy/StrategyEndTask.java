package merak.core.task.strategy;

import merak.annotation.RegisterTask;
import merak.core.task.TaskContext;
import merak.core.task.systemtask.EndTask;

@RegisterTask
public class StrategyEndTask extends EndTask {
    public static final String TASK_TYPE = "strategy_end_task";

    @Override
    public void execute(TaskContext ctx) {
        strategyEndExecute(ctx);
    }

    public void strategyEndExecute(TaskContext ctx) {
        throw new UnsupportedOperationException(
                "Override strategyEndExecute(TaskContext) or implement MerakStrategyEndTask.merakStrategyEndExecute");
    }
}
