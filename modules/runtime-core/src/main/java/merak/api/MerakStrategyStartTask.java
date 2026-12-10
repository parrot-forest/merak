package merak.api;

import merak.annotation.RegisterTask;
import merak.core.task.systemtask.StartTask;

/** 策略入口任务；业务使用唯一的execute签名。 */
@RegisterTask
public class MerakStrategyStartTask extends StartTask {
    public static final String TASK_TYPE = "strategy_start_task";

    @Override
    public void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException("Override execute(MerakTaskContext)");
    }
}
