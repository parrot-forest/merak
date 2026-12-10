package merak.agent;

import merak.graph.TaskReference;
import java.util.Objects;

/** 策略实现留在宿主，确切版本进入图身份；实时授权状态不写入图配置。 */
public record ToolAuthorizationPolicy(TaskReference reference, ToolAuthorizer authorizer) {
    private static final ToolAuthorizationPolicy DECLARED =
            new ToolAuthorizationPolicy(
                    new TaskReference("merak.authorization.declared-scopes", "1"), request -> true);

    public ToolAuthorizationPolicy {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(authorizer, "authorizer");
    }

    public static ToolAuthorizationPolicy declaredScopes() {
        return DECLARED;
    }

    @Override
    public String toString() {
        return "ToolAuthorizationPolicy{reference=" + reference + "}";
    }
}
