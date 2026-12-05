package merak.agent;

import merak.api.Values;
import merak.graph.TaskReference;
import java.util.concurrent.CompletionStage;

/** 工具按键查询/围栏合同；须与ToolDescriptor的RECONCILE声明对应，不由声明本身保证效果。 */
public interface ReconcilingToolClient extends ToolClient {
    TaskReference recoveryReference();

    CompletionStage<AgentOperationResolution<Values>> reconcile(
            ToolCall call, AgentCallContext context) throws Exception;
}
