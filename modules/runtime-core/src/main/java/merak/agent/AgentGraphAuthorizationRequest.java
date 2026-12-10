package merak.agent;

import merak.api.*;
import java.util.*;

/** 宿主在工作面核对当前计划；模型不能自报attempt、权限或授权阶段。 */
public record AgentGraphAuthorizationRequest(
        AttemptIdentity attempt,
        GraphEvolutionRequest plan,
        String capabilityPolicyHash,
        Set<String> grantedScopes,
        Stage stage) {
    public enum Stage {
        DECISION,
        BEFORE_WAIT,
        AFTER_APPROVAL,
        BEFORE_EXECUTION,
        BEFORE_RECOVERY
    }

    public AgentGraphAuthorizationRequest {
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(stage, "stage");
        if (capabilityPolicyHash == null || !capabilityPolicyHash.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("Invalid graph capability policy identity");
        grantedScopes = Collections.unmodifiableSet(new TreeSet<>(grantedScopes));
    }

    @Override
    public String toString() {
        return "AgentGraphAuthorizationRequest{stage="
                + stage
                + ", proposalHash="
                + plan.proposalHash()
                + '}';
    }
}
