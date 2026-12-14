package merak.agent.team;

import java.util.*;
import merak.graph.TaskReference;

/**
 * Immutable host constitution governing dynamic multi-agent team expansion, delegation depth,
 * scope/tool anti-escalation ceilings, and peer communication ACLs.
 */
public record AgentTeamPolicy(
        Map<String, AgentRoleTemplate> roles,
        int maxTotalSubAgents,
        int maxConcurrentSubAgents,
        int maxDelegationDepth,
        boolean requireApprovalOnSpawn,
        int maxPeerMessages,
        int maxPeerMessageBytes,
        Map<String, Set<String>> peerRoutes,
        Optional<Set<String>> maxAllowedScopes,
        Optional<Set<TaskReference>> maxAllowedTools) {

    public AgentTeamPolicy {
        Objects.requireNonNull(roles, "roles");
        if (roles.isEmpty()) {
            throw new IllegalArgumentException("AgentTeamPolicy requires at least one role template");
        }
        var copyRoles = new LinkedHashMap<String, AgentRoleTemplate>();
        for (var entry : roles.entrySet()) {
            Objects.requireNonNull(entry.getKey(), "role key");
            Objects.requireNonNull(entry.getValue(), "role template");
            if (!entry.getKey().equals(entry.getValue().roleId())) {
                throw new IllegalArgumentException(
                        "Role map key must match template roleId: " + entry.getKey());
            }
            copyRoles.put(entry.getKey(), entry.getValue());
        }
        roles = Collections.unmodifiableMap(copyRoles);
        if (maxTotalSubAgents < 1 || maxTotalSubAgents > 1024) {
            throw new IllegalArgumentException("Invalid maxTotalSubAgents: " + maxTotalSubAgents);
        }
        if (maxConcurrentSubAgents < 1 || maxConcurrentSubAgents > maxTotalSubAgents) {
            throw new IllegalArgumentException(
                    "Invalid maxConcurrentSubAgents: " + maxConcurrentSubAgents);
        }
        if (maxDelegationDepth < 1 || maxDelegationDepth > 16) {
            throw new IllegalArgumentException("Invalid maxDelegationDepth: " + maxDelegationDepth);
        }
        if (maxPeerMessages < 1 || maxPeerMessages > 100_000) {
            throw new IllegalArgumentException("Invalid maxPeerMessages: " + maxPeerMessages);
        }
        if (maxPeerMessageBytes < 64 || maxPeerMessageBytes > 1_048_576) {
            throw new IllegalArgumentException(
                    "Invalid maxPeerMessageBytes: " + maxPeerMessageBytes);
        }
        Objects.requireNonNull(peerRoutes, "peerRoutes");
        var routesCopy = new LinkedHashMap<String, Set<String>>();
        peerRoutes.forEach((k, v) -> routesCopy.put(Objects.requireNonNull(k), Set.copyOf(v)));
        peerRoutes = Collections.unmodifiableMap(routesCopy);
        maxAllowedScopes = Objects.requireNonNull(maxAllowedScopes, "maxAllowedScopes")
                .map(Set::copyOf);
        maxAllowedTools = Objects.requireNonNull(maxAllowedTools, "maxAllowedTools")
                .map(Set::copyOf);

        // Enforce anti-escalation ceiling at policy construction time
        for (var role : roles.values()) {
            if (maxAllowedScopes.isPresent()
                    && !maxAllowedScopes.get().containsAll(role.definition().grantedScopes())) {
                throw new SecurityException(
                        "Role '"
                                + role.roleId()
                                + "' escalates grantedScopes beyond team policy ceiling");
            }
            if (maxAllowedTools.isPresent()
                    && !maxAllowedTools.get().containsAll(role.definition().allowedTools())) {
                throw new SecurityException(
                        "Role '"
                                + role.roleId()
                                + "' escalates allowedTools beyond team policy ceiling");
            }
        }
    }

    public AgentRoleTemplate requireRole(String roleId) {
        AgentRoleTemplate role = roles.get(roleId);
        if (role == null) {
            throw new SecurityException("Role not permitted by AgentTeamPolicy: " + roleId);
        }
        return role;
    }

    public boolean isPeerRouteAllowed(String fromRole, String toRole) {
        if (peerRoutes.isEmpty()) return true;
        Set<String> allowed = peerRoutes.get(fromRole);
        return allowed != null && (allowed.contains("*") || allowed.contains(toRole));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private final Map<String, AgentRoleTemplate> roles = new LinkedHashMap<>();
        private int maxTotalSubAgents = 16;
        private int maxConcurrentSubAgents = 4;
        private int maxDelegationDepth = 2;
        private boolean requireApprovalOnSpawn = false;
        private int maxPeerMessages = 256;
        private int maxPeerMessageBytes = 65_536;
        private final Map<String, Set<String>> peerRoutes = new LinkedHashMap<>();
        private Set<String> maxAllowedScopes;
        private Set<TaskReference> maxAllowedTools;

        public Builder addRole(AgentRoleTemplate role) {
            roles.put(role.roleId(), role);
            return this;
        }

        public Builder maxTotalSubAgents(int max) {
            this.maxTotalSubAgents = max;
            return this;
        }

        public Builder maxConcurrentSubAgents(int max) {
            this.maxConcurrentSubAgents = max;
            return this;
        }

        public Builder maxDelegationDepth(int depth) {
            this.maxDelegationDepth = depth;
            return this;
        }

        public Builder requireApprovalOnSpawn(boolean require) {
            this.requireApprovalOnSpawn = require;
            return this;
        }

        public Builder maxPeerMessages(int max) {
            this.maxPeerMessages = max;
            return this;
        }

        public Builder maxPeerMessageBytes(int maxBytes) {
            this.maxPeerMessageBytes = maxBytes;
            return this;
        }

        public Builder allowPeerRoute(String fromRole, String... toRoles) {
            peerRoutes
                    .computeIfAbsent(fromRole, k -> new LinkedHashSet<>())
                    .addAll(Arrays.asList(toRoles));
            return this;
        }

        public Builder maxAllowedScopes(Set<String> scopes) {
            this.maxAllowedScopes = scopes;
            return this;
        }

        public Builder maxAllowedTools(Set<TaskReference> tools) {
            this.maxAllowedTools = tools;
            return this;
        }

        public AgentTeamPolicy build() {
            return new AgentTeamPolicy(
                    roles,
                    maxTotalSubAgents,
                    maxConcurrentSubAgents,
                    maxDelegationDepth,
                    requireApprovalOnSpawn,
                    maxPeerMessages,
                    maxPeerMessageBytes,
                    peerRoutes,
                    Optional.ofNullable(maxAllowedScopes),
                    Optional.ofNullable(maxAllowedTools));
        }
    }
}
