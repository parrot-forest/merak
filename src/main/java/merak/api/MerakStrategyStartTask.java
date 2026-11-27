package merak.api;

import merak.core.task.TaskContext;
import merak.core.task.strategy.StrategyStartTask;

public abstract class MerakStrategyStartTask extends StrategyStartTask {
    public void strategyStartExecute(TaskContext ctx) {
        merakStrategyStartExecute(new MerakTaskContext(ctx));
    }
    public abstract void merakStrategyStartExecute(MerakTaskContext ctx);
}
