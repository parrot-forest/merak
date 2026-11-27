package merak.api;

import merak.core.task.TaskContext;
import merak.core.task.strategy.StrategyTask;

public abstract class MerakStrategyTask extends StrategyTask {
    public boolean preStrategyExecute(TaskContext ctx) {
        return preMerakStrategyExecute(new MerakTaskContext(ctx));
    }

    public void postStrategyExecute(TaskContext ctx) {
        postMerakStrategyExecute(new MerakTaskContext(ctx));
    }

    public void strategyExecute(TaskContext ctx) {
        merakStrategyExecute(new MerakTaskContext(ctx));
    }

    public abstract boolean preMerakStrategyExecute(MerakTaskContext ctx);

    public abstract void postMerakStrategyExecute(MerakTaskContext ctx);

    public abstract void merakStrategyExecute(MerakTaskContext ctx);
}
