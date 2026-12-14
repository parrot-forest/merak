package merak.agent.team;

import java.util.*;
import merak.api.Values;

/**
 * Declarative dynamic multi-agent topology specification submitted by a coordinator Agent or host.
 * Validates DAG acyclicity, unique aliases, valid dependency references, and role existence.
 */
public record TeamTopologySpec(String topologyId, Pattern pattern, List<MemberNode> members) {

    public enum Pattern {
        PARALLEL_FANOUT_JOIN,
        SEQUENTIAL_HANDOFF,
        ITERATIVE_REVIEW_LOOP,
        CUSTOM_DAG
    }

    public record MemberNode(
            String alias,
            String roleId,
            String goal,
            List<String> dependsOn,
            boolean resumeExisting,
            String explicitSessionName,
            long budgetTokens,
            long budgetCostMicros,
            int budgetToolCalls,
            int budgetTurns) {
        public MemberNode {
            if (alias == null || !alias.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,47}")) {
                throw new IllegalArgumentException("Invalid member alias: " + alias);
            }
            if (roleId == null || roleId.isBlank()) {
                throw new IllegalArgumentException("roleId required for member: " + alias);
            }
            if (goal == null || goal.isBlank()) {
                throw new IllegalArgumentException("goal required for member: " + alias);
            }
            dependsOn = List.copyOf(Objects.requireNonNull(dependsOn, "dependsOn"));
            if (budgetTokens < 1 || budgetCostMicros < 0 || budgetToolCalls < 0 || budgetTurns < 1) {
                throw new IllegalArgumentException("Invalid budget slice for member: " + alias);
            }
        }

        public static MemberNode of(
                String alias,
                String roleId,
                String goal,
                List<String> dependsOn,
                long budgetTokens) {
            return new MemberNode(
                    alias, roleId, goal, dependsOn, false, null, budgetTokens, 100_000L, 16, 8);
        }
    }

    public TeamTopologySpec {
        if (topologyId == null || !topologyId.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")) {
            throw new IllegalArgumentException("Invalid topologyId: " + topologyId);
        }
        Objects.requireNonNull(pattern, "pattern");
        Objects.requireNonNull(members, "members");
        if (members.isEmpty()) {
            throw new IllegalArgumentException("TeamTopologySpec requires at least one member");
        }
        members = List.copyOf(members);
        validateDag(members);
    }

    private static void validateDag(List<MemberNode> members) {
        Map<String, MemberNode> byAlias = new LinkedHashMap<>();
        for (MemberNode m : members) {
            if (byAlias.put(m.alias(), m) != null) {
                throw new IllegalArgumentException("Duplicate team member alias: " + m.alias());
            }
        }
        // Kahn's topological sort to verify all dependencies exist and graph is acyclic
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        Map<String, List<String>> adj = new LinkedHashMap<>();
        for (MemberNode m : members) {
            inDegree.put(m.alias(), 0);
            adj.put(m.alias(), new ArrayList<>());
        }
        for (MemberNode m : members) {
            for (String dep : m.dependsOn()) {
                if (!byAlias.containsKey(dep)) {
                    throw new IllegalArgumentException(
                            "Member '" + m.alias() + "' depends on unknown member '" + dep + "'");
                }
                adj.get(dep).add(m.alias());
                inDegree.merge(m.alias(), 1, Integer::sum);
            }
        }
        Deque<String> q = new ArrayDeque<>();
        inDegree.forEach((k, deg) -> {
            if (deg == 0) q.add(k);
        });
        int visited = 0;
        while (!q.isEmpty()) {
            String cur = q.poll();
            visited++;
            for (String next : adj.get(cur)) {
                int nd = inDegree.merge(next, -1, Integer::sum);
                if (nd == 0) q.add(next);
            }
        }
        if (visited != members.size()) {
            throw new IllegalArgumentException("TeamTopologySpec contains a dependency cycle");
        }
    }

    @SuppressWarnings("unchecked")
    public static TeamTopologySpec fromValues(Values raw) {
        String id = raw.require("topologyId", String.class);
        Pattern pat =
                raw.get("pattern")
                        .map(v -> Pattern.valueOf(String.valueOf(v)))
                        .orElse(Pattern.CUSTOM_DAG);
        List<Map<String, Object>> rawMembers = (List<Map<String, Object>>) raw.require("members", List.class);
        List<MemberNode> nodes = new ArrayList<>(rawMembers.size());
        for (Map<String, Object> rm : rawMembers) {
            String alias = String.valueOf(rm.get("alias"));
            String roleId = String.valueOf(rm.get("roleId"));
            String goal = String.valueOf(rm.get("goal"));
            List<String> deps =
                    rm.get("dependsOn") instanceof List<?> l
                            ? l.stream().map(String::valueOf).toList()
                            : List.of();
            boolean resume = Boolean.TRUE.equals(rm.get("resumeExisting"));
            String session = rm.get("sessionName") == null ? null : String.valueOf(rm.get("sessionName"));
            long tokens = rm.get("budgetTokens") instanceof Number n ? n.longValue() : 4096L;
            long cost = rm.get("budgetCostMicros") instanceof Number n ? n.longValue() : 100_000L;
            int toolCalls = rm.get("budgetToolCalls") instanceof Number n ? n.intValue() : 16;
            int turns = rm.get("budgetTurns") instanceof Number n ? n.intValue() : 8;
            nodes.add(
                    new MemberNode(
                            alias, roleId, goal, deps, resume, session, tokens, cost, toolCalls, turns));
        }
        return new TeamTopologySpec(id, pat, nodes);
    }
}
