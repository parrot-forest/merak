package merak.agent;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentGraphApprovalContractTest {
    @Test
    void approvalBindsModeRevisionTypedParametersTargetPolicyAndExpiry() {
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "n",
                                "tasks",
                                List.of(Map.of("type", "unit", "version", "1"))));
        var document =
                GraphDocument.of(
                        Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(node.asMap()))));
        var request = GraphEvolutionRequest.subgraph("one", document, Values.of("value", 1));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentAction.EvolveGraph(
                                request.withAdmissionDeadline(Instant.now().plusSeconds(30))));
        var target = NodeIdentity.root(UUID.randomUUID(), "plan");
        var policy = new TaskReference("authorize", "1");
        var expiry = Instant.now().plusSeconds(30);
        var approval =
                new AgentGraphApproval(
                        "approval",
                        target,
                        request.proposalHash(),
                        "a".repeat(64),
                        policy,
                        Set.of("execute"),
                        expiry);
        assertEquals(approval, AgentGraphApproval.fromValues(approval.toValues()));
        assertTrue(approval.accepts(approval.contentHash(), Instant.now()));
        assertFalse(approval.accepts(approval.contentHash(), expiry));
        var changes =
                List.of(
                        new AgentGraphApproval(
                                "other",
                                target,
                                request.proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                GraphEvolutionRequest.subgraph(
                                                "one", document, Values.of("value", 1L))
                                        .proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                GraphEvolutionRequest.rewriteSelf(
                                                "one", document, Values.of("value", 1))
                                        .proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                new GraphEvolutionRequest(
                                                "one",
                                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                1,
                                                document,
                                                Values.of("value", 1),
                                                null,
                                                null,
                                                merak.api.GraphEvolutionRequest.FailurePolicy
                                                        .FAIL_NODE,
                                                null)
                                        .proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                request.proposalHash(),
                                "b".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                request.proposalHash(),
                                "a".repeat(64),
                                new TaskReference("authorize", "2"),
                                Set.of("execute"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                request.proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("other"),
                                expiry),
                        new AgentGraphApproval(
                                "approval",
                                target,
                                request.proposalHash(),
                                "a".repeat(64),
                                policy,
                                Set.of("execute"),
                                expiry.plusSeconds(1)));
        for (var changed : changes) {
            assertNotEquals(approval.contentHash(), changed.contentHash());
            assertFalse(changed.accepts(approval.contentHash(), Instant.now()));
        }
        for (var changed :
                List.of(
                        new NodeIdentity(UUID.randomUUID(), "/", "plan", 0, 0),
                        new NodeIdentity(target.runId(), "/other/", "plan", 0, 0),
                        new NodeIdentity(target.runId(), "/", "plan", 1, 0),
                        new NodeIdentity(target.runId(), "/", "plan", 0, 1)))
            assertNotEquals(
                    approval.contentHash(),
                    new AgentGraphApproval(
                                    "approval",
                                    changed,
                                    request.proposalHash(),
                                    "a".repeat(64),
                                    policy,
                                    Set.of("execute"),
                                    expiry)
                            .contentHash());
        assertFalse(approval.toValues().toString().contains("value"));
    }

    @Test
    void malformedEnvelopesAreRejectedWithoutEchoingTheirContents() {
        var approval =
                new AgentGraphApproval(
                        "approval",
                        NodeIdentity.root(UUID.randomUUID(), "plan"),
                        "a".repeat(64),
                        "b".repeat(64),
                        new TaskReference("auth", "1"),
                        Set.of(),
                        Instant.now().plusSeconds(30));
        for (var field :
                List.of(
                        "formatVersion",
                        "id",
                        "target",
                        "proposalHash",
                        "capabilityPolicyHash",
                        "authorizationPolicy",
                        "requiredScopes",
                        "expiresAt",
                        "unknown")) {
            var data = new LinkedHashMap<>(approval.toValues().asMap());
            data.put(field, "private_payload/secret");
            var failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> AgentGraphApproval.fromValues(Values.copyOf(data)));
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private_payload"));
        }
    }
}
