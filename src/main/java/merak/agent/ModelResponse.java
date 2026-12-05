package merak.agent;

import java.util.Objects;

/** 只保留结构化动作及公开计量，不接收模型隐藏推理。 */
public record ModelResponse(AgentAction action, Usage usage) {
    public record Usage(long inputTokens, long outputTokens, long estimatedCostMicros) {
        public Usage {
            if (inputTokens < 0 || outputTokens < 0 || estimatedCostMicros < 0)
                throw new IllegalArgumentException("Negative model usage");
        }
    }

    public ModelResponse {
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(usage, "usage");
    }
}
