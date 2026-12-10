package merak.agent;

import merak.api.Values;
import merak.graph.TaskReference;
import java.util.*;

/** 授权器留在宿主；其确切版本、权限及审批要求进入计划身份。 */
public record AgentGraphAuthorizationPolicy(
        TaskReference reference,
        Set<String> requiredScopes,
        boolean requiresApproval,
        Authorizer authorizer) {
    @FunctionalInterface
    public interface Authorizer {
        boolean authorize(AgentGraphAuthorizationRequest request) throws Exception;
    }

    public AgentGraphAuthorizationPolicy {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(authorizer, "authorizer");
        var scopes = new TreeSet<String>();
        requiredScopes.forEach(
                scope -> {
                    AgentData.identifier(scope, "graph permission scope");
                    scopes.add(scope);
                });
        requiredScopes = Collections.unmodifiableSet(scopes);
    }

    Values contract() {
        return Values.copyOf(
                Map.of(
                        "type",
                        reference.type(),
                        "version",
                        reference.version(),
                        "requiredScopes",
                        List.copyOf(requiredScopes),
                        "requiresApproval",
                        requiresApproval));
    }

    @Override
    public String toString() {
        return "AgentGraphAuthorizationPolicy{reference="
                + reference
                + ", requiresApproval="
                + requiresApproval
                + '}';
    }
}
