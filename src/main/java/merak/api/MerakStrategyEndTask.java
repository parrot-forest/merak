package merak.api;

import merak.core.task.TaskContext;
import merak.core.task.strategy.StrategyEndTask;

public abstract class MerakStrategyEndTask extends StrategyEndTask {
    public void strategyEndExecute(TaskContext ctx) {
        merakStrategyEndExecute(new MerakTaskContext(ctx));
    }
    public abstract void merakStrategyEndExecute(MerakTaskContext ctx);
}
