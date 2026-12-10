package merak.agent;

import merak.api.Values;
import java.util.concurrent.CompletionStage;

/** 宿主实现工具与凭证供应；取消确认不等于业务效果回滚。 */
@FunctionalInterface
public interface ToolClient {
    CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) throws Exception;
}
