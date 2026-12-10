package merak.api;

import merak.annotation.RegisterTask;
import merak.core.task.systemtask.EndTask;

/** 策略出口任务；业务使用唯一的execute签名。 */
@RegisterTask
public class MerakStrategyEndTask extends EndTask {
    public static final String TASK_TYPE = "strategy_end_task";

    @Override
    public void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException("Override execute(MerakTaskContext)");
    }
}
