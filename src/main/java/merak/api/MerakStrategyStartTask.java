package merak.api;

import merak.core.task.TaskContext;
import merak.core.task.strategy.StrategyStartTask;

public abstract class MerakStrategyStartTask extends StrategyStartTask {
    public void strategyStartExecute(TaskContext ctx) {
        merakStrategyStartExecute(ctx.asMerakContext());
    }

    public abstract void merakStrategyStartExecute(MerakTaskContext ctx);
}
