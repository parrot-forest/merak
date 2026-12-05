package merak.agent;

import java.math.BigInteger;
import java.util.Objects;

/** 预留包括尚未确定的已发起请求；取消确认只释放并发，不凭空退还未知用量。 */
public record AgentUsage(
        int modelCalls,
        int toolCalls,
        int inFlightRequests,
        int uncertainRequests,
        BigInteger spentTokens,
        BigInteger spentEstimatedCostMicros,
        BigInteger reservedTokens,
        BigInteger reservedEstimatedCostMicros,
        boolean sealed) {
    public AgentUsage {
        if (modelCalls < 0 || toolCalls < 0 || inFlightRequests < 0 || uncertainRequests < 0)
            throw new IllegalArgumentException("Invalid usage counters");
        for (var value :
                java.util.List.of(
                        Objects.requireNonNull(spentTokens),
                        Objects.requireNonNull(spentEstimatedCostMicros),
                        Objects.requireNonNull(reservedTokens),
                        Objects.requireNonNull(reservedEstimatedCostMicros)))
            if (value.signum() < 0) throw new IllegalArgumentException("Negative usage");
    }
}
