package merak.agent;

import merak.graph.TaskReference;
import java.util.concurrent.CompletionStage;

/** 可恢复供应商合同；query不得重新执行模型。NOT_STARTED须原子拒绝旧epoch的迟到发起。 */
public interface ReconcilingModelClient extends ModelClient {
    TaskReference recoveryReference();

    CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
            ModelRequest request, AgentCallContext context) throws Exception;
}
