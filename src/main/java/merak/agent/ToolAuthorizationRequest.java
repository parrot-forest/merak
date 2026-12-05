package merak.agent;

import merak.api.AttemptIdentity;
import java.util.*;

/** 不携带凭证；宿主可按当前attempt与冻结动作检查实时撤销和外部策略。 */
public record ToolAuthorizationRequest(
        AttemptIdentity attempt,
        ToolCall call,
        ToolDescriptor descriptor,
        Set<String> grantedScopes,
        Stage stage) {
    public enum Stage {
        DECISION,
        BEFORE_WAIT,
        AFTER_APPROVAL,
        BEFORE_BATCH,
        BEFORE_INVOKE
    }

    public ToolAuthorizationRequest {
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(call, "call");
        Objects.requireNonNull(descriptor, "descriptor");
        Objects.requireNonNull(stage, "stage");
        grantedScopes = Collections.unmodifiableSet(new TreeSet<>(grantedScopes));
        if (!call.tool().equals(descriptor.reference()))
            throw new IllegalArgumentException("Authorization tool reference mismatch");
    }

    @Override
    public String toString() {
        return "ToolAuthorizationRequest{stage=" + stage + ", tool=" + call.tool() + "}";
    }
}
