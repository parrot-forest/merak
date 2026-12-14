package merak.agent.team;

import java.util.Objects;
import merak.agent.AgentLimits;

/**
 * Immutable budget slice atomically carved out of a parent Agent's remaining budget for a spawned
 * sub-agent. Guarantees total team spending can never exceed the parent host ceiling.
 */
public record BudgetSlice(
        String sliceId,
        String parentSession,
        String childSession,
        long allocatedTokens,
        long allocatedCostMicros,
        int allocatedToolCalls,
        int allocatedTurns) {

    public BudgetSlice {
        if (sliceId == null || sliceId.isBlank()) {
            throw new IllegalArgumentException("sliceId required");
        }
        Objects.requireNonNull(parentSession, "parentSession");
        Objects.requireNonNull(childSession, "childSession");
        if (allocatedTokens < 1
                || allocatedCostMicros < 0
                || allocatedToolCalls < 0
                || allocatedTurns < 1) {
            throw new IllegalArgumentException("Invalid BudgetSlice allocations");
        }
    }

    /** Clamps a sub-agent's {@link AgentLimits} so it cannot exceed this slice in any dimension. */
    public AgentLimits clamp(AgentLimits base) {
        Objects.requireNonNull(base, "base");
        long maxTok = Math.min(base.maxTokens(), allocatedTokens);
        long tokRes = Math.min(base.modelTokenReservation(), maxTok);
        long maxCost = Math.min(base.maxEstimatedCostMicros(), allocatedCostMicros);
        long costRes = Math.min(base.modelCostReservationMicros(), maxCost);
        int maxTools = Math.min(base.maxToolCalls(), allocatedToolCalls);
        int maxTurns = Math.min(base.maxTurns(), allocatedTurns);
        return base.toBuilder()
                .maxTokens(maxTok)
                .modelTokenReservation(Math.max(1L, tokRes))
                .maxEstimatedCostMicros(maxCost)
                .modelCostReservationMicros(costRes)
                .maxToolCalls(maxTools)
                .maxTurns(maxTurns)
                .build();
    }
}
