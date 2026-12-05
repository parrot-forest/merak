package merak.api;

import merak.core.task.TaskContext;
import merak.core.task.strategy.StrategyEndTask;

public abstract class MerakStrategyEndTask extends StrategyEndTask {
    public void strategyEndExecute(TaskContext ctx) {
        merakStrategyEndExecute(ctx.asMerakContext());
    }

    public abstract void merakStrategyEndExecute(MerakTaskContext ctx);
}
