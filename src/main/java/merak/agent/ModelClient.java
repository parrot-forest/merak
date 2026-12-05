package merak.agent;

import java.util.concurrent.CompletionStage;

/** 发起在原worker，SDK取消及凭证均由宿主适配；不要求私有模型SDK。 */
@FunctionalInterface
public interface ModelClient {
    CompletionStage<ModelResponse> complete(ModelRequest request, AgentCallContext context)
            throws Exception;
}
