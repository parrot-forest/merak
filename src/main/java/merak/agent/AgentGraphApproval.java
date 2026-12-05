package merak.agent;

import merak.api.*;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.time.Instant;
import java.util.*;

/** 审批只绑定冻结提案及其宿主授权，不保存图正文、参数或凭证。 */
public record AgentGraphApproval(
        String id,
        NodeIdentity target,
        String proposalHash,
        String capabilityPolicyHash,
        TaskReference authorizationPolicy,
        Set<String> requiredScopes,
        Instant expiresAt) {
    public AgentGraphApproval {
        AgentData.identifier(id, "graph approval id");
        Objects.requireNonNull(target);
        Objects.requireNonNull(authorizationPolicy);
        Objects.requireNonNull(expiresAt);
        if (!target.nodeId().equals("plan")
                || target.path().length() > 65536
                || proposalHash == null
                || !proposalHash.matches("[a-f0-9]{64}")
                || capabilityPolicyHash == null
                || !capabilityPolicyHash.matches("[a-f0-9]{64}")) throw invalid();
        var scopes = new TreeSet<String>();
        requiredScopes.forEach(
                scope -> {
                    AgentData.identifier(scope, "graph permission scope");
                    scopes.add(scope);
                });
        requiredScopes = Collections.unmodifiableSet(scopes);
    }

    public String contentHash() {
        return AgentData.hash(toValues());
    }

    public boolean accepts(String expectedHash, Instant now) {
        return expiresAt.isAfter(Objects.requireNonNull(now)) && contentHash().equals(expectedHash);
    }

    public Values toValues() {
        return JsonConfiguration.freeze(
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                1,
                                "id",
                                id,
                                "target",
                                Map.of(
                                        "run",
                                        target.runId().toString(),
                                        "path",
                                        target.path(),
                                        "node",
                                        target.nodeId(),
                                        "iteration",
                                        target.iteration(),
                                        "generation",
                                        target.generation()),
                                "proposalHash",
                                proposalHash,
                                "capabilityPolicyHash",
                                capabilityPolicyHash,
                                "authorizationPolicy",
                                Map.of(
                                        "type",
                                        authorizationPolicy.type(),
                                        "version",
                                        authorizationPolicy.version()),
                                "requiredScopes",
                                List.copyOf(requiredScopes),
                                "expiresAt",
                                expiresAt.toString())));
    }

    public static AgentGraphApproval fromValues(Values data) {
        try {
            AgentDocuments.fields(
                    data,
                    "formatVersion",
                    "id",
                    "target",
                    "proposalHash",
                    "capabilityPolicyHash",
                    "authorizationPolicy",
                    "requiredScopes",
                    "expiresAt");
            if (AgentDocuments.integer(data.get("formatVersion").orElseThrow()).intValueExact()
                    != 1) throw invalid();
            var target = AgentDocuments.object(data.get("target").orElseThrow());
            AgentDocuments.fields(target, "run", "path", "node", "iteration", "generation");
            var policy = AgentDocuments.object(data.get("authorizationPolicy").orElseThrow());
            AgentDocuments.fields(policy, "type", "version");
            var scopes = new TreeSet<String>();
            for (var raw : data.require("requiredScopes", List.class))
                if (!(raw instanceof String scope) || !scopes.add(scope)) throw invalid();
            return new AgentGraphApproval(
                    data.require("id", String.class),
                    new NodeIdentity(
                            UUID.fromString(target.require("run", String.class)),
                            target.require("path", String.class),
                            target.require("node", String.class),
                            AgentDocuments.integer(target.get("iteration").orElseThrow())
                                    .longValueExact(),
                            AgentDocuments.integer(target.get("generation").orElseThrow())
                                    .longValueExact()),
                    data.require("proposalHash", String.class),
                    data.require("capabilityPolicyHash", String.class),
                    new TaskReference(
                            policy.require("type", String.class),
                            policy.require("version", String.class)),
                    scopes,
                    Instant.parse(data.require("expiresAt", String.class)));
        } catch (RuntimeException invalid) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid graph approval contract");
    }

    @Override
    public String toString() {
        return "AgentGraphApproval{id="
                + id
                + ", proposalHash="
                + proposalHash
                + ", expiresAt="
                + expiresAt
                + '}';
    }
}
