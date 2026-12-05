package merak.agent;

import merak.api.Values;
import java.time.Instant;
import java.util.*;

/** 待确认动作绑定确切工具/参数、权限和有效期，批准不授予新的宿主权限。 */
public record AgentApproval(
        String id, List<ToolCall> calls, Set<String> requiredScopes, Instant expiresAt) {
    public AgentApproval {
        AgentData.identifier(id, "approval id");
        calls = List.copyOf(calls);
        if (calls.isEmpty()) throw new IllegalArgumentException("Empty approval");
        var ids = new HashSet<String>();
        for (var call : calls)
            if (!ids.add(call.id()))
                throw new IllegalArgumentException("Duplicate approval call id");
        var scopes = new TreeSet<String>();
        requiredScopes.forEach(
                scope -> {
                    AgentData.identifier(scope, "permission scope");
                    scopes.add(scope);
                });
        requiredScopes = Collections.unmodifiableSet(scopes);
        Objects.requireNonNull(expiresAt, "expiresAt");
    }

    public String contentHash() {
        return AgentData.hash(
                Values.copyOf(
                        Map.of(
                                "id",
                                id,
                                "calls",
                                calls.stream()
                                        .map(
                                                call ->
                                                        Map.of(
                                                                "id",
                                                                call.id(),
                                                                "type",
                                                                call.tool().type(),
                                                                "version",
                                                                call.tool().version(),
                                                                "arguments",
                                                                call.arguments().asMap()))
                                        .toList(),
                                "scopes",
                                List.copyOf(requiredScopes),
                                "expiresAt",
                                expiresAt.toString())));
    }

    public boolean accepts(String expectedHash, Instant now) {
        return expiresAt.isAfter(Objects.requireNonNull(now, "now"))
                && contentHash().equals(expectedHash);
    }

    @Override
    public String toString() {
        return "AgentApproval{id="
                + id
                + ", calls="
                + calls.size()
                + ", expiresAt="
                + expiresAt
                + "}";
    }
}
