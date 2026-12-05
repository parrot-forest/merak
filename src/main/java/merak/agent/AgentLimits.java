package merak.agent;

import java.time.Duration;

/** 费用为供应商估计额度；真实超报仍记账并失败，不承诺事前严格限价。 */
@lombok.Builder(toBuilder = true)
public record AgentLimits(
        int maxTurns,
        int maxToolCalls,
        int maxCallsPerTurn,
        int maxParallelTools,
        int maxInFlightRequests,
        long maxTokens,
        long maxEstimatedCostMicros,
        long modelTokenReservation,
        long modelCostReservationMicros,
        int maxContextMessages,
        int maxContextBytes,
        int maxToolOutputBytes,
        Duration deadline,
        Duration modelTimeout,
        Duration maxApprovalWait,
        int maxEventBytes) {
    public AgentLimits(
            int maxTurns,
            int maxToolCalls,
            int maxCallsPerTurn,
            int maxParallelTools,
            int maxInFlightRequests,
            long maxTokens,
            long maxEstimatedCostMicros,
            long modelTokenReservation,
            long modelCostReservationMicros,
            int maxContextMessages,
            int maxContextBytes,
            int maxToolOutputBytes,
            Duration deadline,
            Duration modelTimeout,
            Duration maxApprovalWait) {
        this(
                maxTurns,
                maxToolCalls,
                maxCallsPerTurn,
                maxParallelTools,
                maxInFlightRequests,
                maxTokens,
                maxEstimatedCostMicros,
                modelTokenReservation,
                modelCostReservationMicros,
                maxContextMessages,
                maxContextBytes,
                maxToolOutputBytes,
                deadline,
                modelTimeout,
                maxApprovalWait,
                65536);
    }

    public AgentLimits {
        if (maxTurns < 1
                || maxToolCalls < 0
                || maxCallsPerTurn < 1
                || maxParallelTools < 1
                || maxInFlightRequests < 1
                || maxTokens < 1
                || maxEstimatedCostMicros < 0
                || modelTokenReservation < 1
                || modelTokenReservation > maxTokens
                || modelCostReservationMicros < 0
                || modelCostReservationMicros > maxEstimatedCostMicros
                || maxContextMessages < 1
                || maxContextBytes < 2
                || maxToolOutputBytes < 2
                || maxEventBytes < 2
                || maxEventBytes > 1_048_576)
            throw new IllegalArgumentException("Invalid Agent limits");
        if (merak.internal.Durations.checkedNanos(deadline) == 0
                || merak.internal.Durations.checkedNanos(modelTimeout) == 0
                || merak.internal.Durations.checkedNanos(maxApprovalWait) == 0)
            throw new IllegalArgumentException("Agent deadlines must be finite");
    }

    public static AgentLimits defaults() {
        return new AgentLimits(
                32,
                128,
                32,
                8,
                16,
                1048576,
                10000000,
                8192,
                10000,
                64,
                1048576,
                1048576,
                Duration.ofMinutes(2),
                Duration.ofSeconds(30),
                Duration.ofMinutes(5));
    }
}
