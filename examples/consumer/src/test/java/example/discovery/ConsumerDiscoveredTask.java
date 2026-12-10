package example.discovery;

import merak.api.MerakStrategyTask;
import merak.annotation.RegisterTask;
import merak.api.MerakTaskContext;

/** 宿主自己的任务包；发现过程不能要求任务位于框架包名下。 */
@RegisterTask
public final class ConsumerDiscoveredTask extends MerakStrategyTask {
    public static final String TASK_TYPE = "consumer_discovered_task";

    @Override
    public boolean preExecute(MerakTaskContext context) {
        return true;
    }

    @Override
    public void postExecute(MerakTaskContext context) {}

    @Override
    public void execute(MerakTaskContext context) {
        context.setResult("answer", 42);
    }
}
