package merak.graph;

import merak.api.*;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * 确切任务版本的停止恢复合同。仅查询、对账或取消原SDK调用，禁止新发原业务效果。
 * 原任务必须在SDK启动前提交足够的TaskState意图；校验阶段必须验证定位和版本。
 * STOPPED_NO_EFFECT保证原调用已停止、无写效果，并已围栏原owner的迟到调用。
 */
public interface StopRecoveryTaskFactory extends Function<Values, Task> {
    /** 纯校验，不创建Task、不访问SDK；运行在原恢复预检执行面。 */
    void validateStopRecovery(Values configuration, StopRecoveryRequest request);

    CompletionStage<StopRecoveryStatus> recoverStop(
            Values configuration, StopRecoveryContext context) throws Exception;

    default String stopRecoveryCategory() {
        return "stopRecovery";
    }
}
