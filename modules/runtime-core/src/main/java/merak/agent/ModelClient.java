package merak.agent;

import java.util.concurrent.CompletionStage;

/** 发起在原worker，SDK取消及凭证均由宿主适配；不要求私有模型SDK。 */
@FunctionalInterface
public interface ModelClient {
    /** 通用客户端只接收合作取消请求；只有能够提供真实停止证明的宿主才覆盖为CONFIRMABLE。 */
    default CancellationCapability cancellationCapability() {
        return CancellationCapability.REQUEST_ONLY;
    }

    CompletionStage<ModelResponse> complete(ModelRequest request, AgentCallContext context)
            throws Exception;
}
