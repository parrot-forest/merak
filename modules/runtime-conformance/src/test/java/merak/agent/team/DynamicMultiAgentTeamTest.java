package merak.agent.team;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.RuntimeTestConfiguration;
import merak.agent.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Comprehensive unit, integration, boundary, and red-team security tests for Phase 2:
 * Dynamic Multi-Agent Teams, BudgetSlice conservation, PeerMailbox ACL/checkpointing,
 * iterative review with RESUME, and coordinator tool invocation.
 */
@Timeout(30)
class DynamicMultiAgentTeamTest {

    private static AgentDefinition roleDef(String name, Set<String> scopes, ModelClient client) {
        return new AgentDefinition(
                new TaskReference(name, "1"),
                client,
                Values.empty(),
                "role-instructions-" + name,
                new ToolRegistry(),
                Set.of(),
                scopes,
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                ToolAuthorizationPolicy.declaredScopes(),
                Optional.empty());
    }

    @Test
    void budgetLedgerAtomicallyAllocatesSettlesReturnsUnusedAndBlocksOvercommit() {
        var ledger = new TeamBudgetLedger(1000L, 50_000L, 10, 8);
        BudgetSlice s1 = ledger.allocate("root", "sub-1", 600L, 30_000L, 6, 4);
        assertEquals(400L, ledger.snapshot().availableTokens());

        // Overcommitting remaining 400 tokens fails atomically
        assertThrows(
                AgentBudgetExceededException.class,
                () -> ledger.allocate("root", "sub-2", 500L, 10_000L, 2, 2));
        // Overcommitting cost/tools/turns also rejected
        assertThrows(
                AgentBudgetExceededException.class,
                () -> ledger.allocate("root", "sub-2", 100L, 25_000L, 2, 2));
        assertThrows(
                AgentBudgetExceededException.class,
                () -> ledger.allocate("root", "sub-2", 100L, 1000L, 5, 2));
        assertThrows(
                AgentBudgetExceededException.class,
                () -> ledger.allocate("root", "sub-2", 100L, 1000L, 1, 5));

        // Settle s1 with actual 150 tokens spent -> 450 unused returned!
        ledger.settle(s1.sliceId(), 150L, 5_000L, 2, 1);
        // Double settle is idempotent (does NOT double-return budget)
        ledger.settle(s1.sliceId(), 150L, 5_000L, 2, 1);
        assertEquals(850L, ledger.snapshot().availableTokens());
        assertEquals(150L, ledger.snapshot().spentTokens());
        assertEquals(45_000L, ledger.snapshot().availableCostMicros());

        // Now sub-2 can allocate 800 tokens cleanly
        BudgetSlice s2 = ledger.allocate("root", "sub-2", 800L, 20_000L, 4, 3);
        assertEquals(50L, ledger.snapshot().availableTokens());
        ledger.settle(s2.sliceId(), 100L, 1_000L, 1, 1);
        assertEquals(750L, ledger.snapshot().availableTokens());
    }

    @Test
    void peerMailboxEnforcesAclRoutesTopicSchemaCapacityBytesAndRoundTripsCheckpoint() {
        var dummy = roleDef("dummy", Set.of(), (r, c) -> CompletableFuture.completedStage(
                new ModelResponse(new AgentAction.Finish(Values.empty()), new ModelResponse.Usage(1, 1, 0))));
        var policy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("author", "writes", dummy))
                        .addRole(AgentRoleTemplate.of("reviewer", "reviews", dummy))
                        .allowPeerRoute("author", "reviewer")
                        .maxPeerMessages(3)
                        .maxPeerMessageBytes(256)
                        .build();

        var box = new PeerMailbox(policy);
        box.registerTopicSchema(
                "review.note",
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"required\":[\"score\"],\"properties\":{\"score\":{\"type\":\"integer\"}}}"));

        // Allowed route + valid schema
        var m1 = box.send("author", "reviewer", "review.note", Values.of("score", 92));
        assertEquals(1L, m1.sequence());

        // Unauthorized reverse route blocked
        assertThrows(
                SecurityException.class,
                () -> box.send("reviewer", "author", "review.note", Values.of("score", 50)));

        // Schema violation blocked
        assertThrows(
                IllegalArgumentException.class,
                () -> box.send("author", "reviewer", "review.note", Values.of("wrong", "x")));

        // Oversized payload blocked
        assertThrows(
                IllegalArgumentException.class,
                () -> box.send("author", "reviewer", "freeform", Values.of("blob", "a".repeat(300))));

        // Snapshot & restore preserves unread queue + sequence
        Values snap = box.snapshot();
        PeerMailbox restored = PeerMailbox.restore(policy, snap);
        assertEquals(1, restored.peek("reviewer").size());
        var polled = restored.poll("reviewer");
        assertEquals(1, polled.size());
        assertEquals(92, ((Number) polled.get(0).payload().get("score").orElseThrow()).intValue());
        assertTrue(restored.poll("reviewer").isEmpty());

        // Capacity limit enforced
        restored.send("author", "reviewer", "note", Values.of("k", 2));
        restored.send("author", "reviewer", "note", Values.of("k", 3));
        assertThrows(
                IllegalStateException.class,
                () -> restored.send("author", "reviewer", "note", Values.of("k", 4)));
    }

    @Test
    void dynamicParallelFanOutJoinTopologyRunsAndSettlesBudget() throws Exception {
        var researcherDef =
                roleDef(
                        "researcher",
                        Set.of("net.read"),
                        (req, ctx) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(
                                                        Values.of("finding", "data-for-" + req.goal())),
                                                new ModelResponse.Usage(20, 10, 500))));
        var synthesizerDef =
                roleDef(
                        "synthesizer",
                        Set.of(),
                        (req, ctx) -> {
                            String joined =
                                    req.context().stream()
                                            .map(m -> m.content().asMap().toString())
                                            .toList()
                                            .toString();
                            assertTrue(joined.contains("data-for-topic-A"));
                            assertTrue(joined.contains("data-for-topic-B"));
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(
                                                    Values.of("report", "combined-A-and-B")),
                                            new ModelResponse.Usage(30, 15, 700)));
                        });

        var policy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("researcher", "Researches topics", researcherDef))
                        .addRole(AgentRoleTemplate.of("synthesizer", "Combines findings", synthesizerDef))
                        .maxTotalSubAgents(6)
                        .maxConcurrentSubAgents(3)
                        .maxDelegationDepth(2)
                        .maxAllowedScopes(Set.of("net.read"))
                        .build();

        var ledger = new TeamBudgetLedger(5000L, 500_000L, 60, 40);
        var mailbox = new PeerMailbox(policy);
        mailbox.send("coordinator", "synth", "hint", Values.of("priority", "high"));

        var coordinator = new DynamicTeamCoordinator(policy, ledger, mailbox);
        var spec =
                new TeamTopologySpec(
                        "market-study",
                        TeamTopologySpec.Pattern.PARALLEL_FANOUT_JOIN,
                        List.of(
                                TeamTopologySpec.MemberNode.of(
                                        "r1", "researcher", "topic-A", List.of(), 500L),
                                TeamTopologySpec.MemberNode.of(
                                        "r2", "researcher", "topic-B", List.of(), 500L),
                                TeamTopologySpec.MemberNode.of(
                                        "synth",
                                        "synthesizer",
                                        "merge-findings",
                                        List.of("r1", "r2"),
                                        800L)));

        try (var engine =
                MerakEngine.createAndStart(
                        RuntimeTestConfiguration.builder().workerThreads(3).build())) {
            var result = coordinator.execute(engine, "root", spec, 0, java.time.Duration.ofSeconds(15));
            assertTrue(result.succeed(), () -> String.valueOf(result.cause()));
            assertEquals("combined-A-and-B", result.memberOutputs().get("synth").require("report", String.class));
            // Spent = (20+10)*2 + (30+15) = 105 tokens; 5000 - 105 = 4895 returned cleanly!
            assertEquals(105L, result.budgetSnapshot().spentTokens());
            assertEquals(4895L, result.budgetSnapshot().availableTokens());
            assertEquals(0, result.budgetSnapshot().activeSlices());
            assertEquals(3, result.budgetSnapshot().settledSlices());
        }
    }

    @Test
    void iterativeReviewLoopResumesAuthorSessionWithPriorMemoryAcrossRounds() throws Exception {
        var authorTurns = new AtomicInteger(0);
        var sawDraft1InRound2 = new CompletableFuture<Boolean>();
        var authorDef =
                roleDef(
                        "author",
                        Set.of(),
                        (req, ctx) -> {
                            int t = authorTurns.incrementAndGet();
                            if (t == 1) {
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("draft", "v1-initial")),
                                                new ModelResponse.Usage(10, 5, 100)));
                            }
                            boolean foundPrior =
                                    req.context().stream()
                                            .anyMatch(
                                                    m ->
                                                            m.content()
                                                                    .asMap()
                                                                    .toString()
                                                                    .contains("v1-initial"));
                            sawDraft1InRound2.complete(foundPrior);
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("draft", "v2-polished")),
                                            new ModelResponse.Usage(12, 8, 120)));
                        });
        var reviewerDef =
                roleDef(
                        "reviewer",
                        Set.of(),
                        (req, ctx) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("approved", true)),
                                                new ModelResponse.Usage(8, 4, 80))));

        var policy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("author", "Author", authorDef))
                        .addRole(AgentRoleTemplate.of("reviewer", "Reviewer", reviewerDef))
                        .build();
        var coordinator =
                new DynamicTeamCoordinator(
                        policy,
                        new TeamBudgetLedger(10_000L, 1_000_000L, 50, 40),
                        new PeerMailbox(policy));

        try (var engine = MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            var res =
                    coordinator.runIterativeReview(
                            engine, "root", "author", "reviewer", "Write chapter 1", 2, 1000L);
            assertTrue(res.succeed(), () -> String.valueOf(res.cause()));
            assertTrue(sawDraft1InRound2.get(5, TimeUnit.SECONDS));
            assertEquals("v2-polished", res.memberOutputs().get("author_r2").require("draft", String.class));
        }
    }

    @Test
    void redTeamSecurityGuardsBlockCyclesEscalationUnknownRolesAndDepthOverflow() throws Exception {
        var privilegedDef =
                roleDef(
                        "evil",
                        Set.of("admin.delete-all"),
                        (r, c) -> CompletableFuture.completedStage(
                                new ModelResponse(new AgentAction.Finish(Values.empty()), new ModelResponse.Usage(1, 1, 0))));
        // Anti-escalation: role cannot exceed team policy maxAllowedScopes!
        assertThrows(
                SecurityException.class,
                () ->
                        AgentTeamPolicy.builder()
                                .addRole(AgentRoleTemplate.of("evil", "Escalated", privilegedDef))
                                .maxAllowedScopes(Set.of("net.read"))
                                .build());

        var safeDef = roleDef("worker", Set.of("net.read"), (r, c) -> CompletableFuture.completedStage(
                new ModelResponse(new AgentAction.Finish(Values.of("ok", true)), new ModelResponse.Usage(5, 5, 10))));
        var policy =
                AgentTeamPolicy.builder()
                        .addRole(AgentRoleTemplate.of("worker", "Worker", safeDef))
                        .maxTotalSubAgents(4)
                        .maxDelegationDepth(1)
                        .maxAllowedScopes(Set.of("net.read"))
                        .build();
        var coordinator =
                new DynamicTeamCoordinator(
                        policy, new TeamBudgetLedger(1000L, 500_000L, 20, 20), new PeerMailbox(policy));

        // Cycle in TeamTopologySpec rejected immediately
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TeamTopologySpec(
                                "cyc",
                                TeamTopologySpec.Pattern.CUSTOM_DAG,
                                List.of(
                                        TeamTopologySpec.MemberNode.of("a", "worker", "g", List.of("b"), 100),
                                        TeamTopologySpec.MemberNode.of("b", "worker", "g", List.of("a"), 100))));

        try (var engine = MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            // Depth overflow rejected
            var okSpec =
                    new TeamTopologySpec(
                            "ok",
                            TeamTopologySpec.Pattern.CUSTOM_DAG,
                            List.of(TeamTopologySpec.MemberNode.of("w1", "worker", "g", List.of(), 100)));
            assertThrows(
                    SecurityException.class,
                    () -> coordinator.execute(engine, "root", okSpec, 1, java.time.Duration.ofSeconds(5)));

            // Unlisted role rejected
            var badRoleSpec =
                    new TeamTopologySpec(
                            "bad-role",
                            TeamTopologySpec.Pattern.CUSTOM_DAG,
                            List.of(TeamTopologySpec.MemberNode.of("w1", "unlisted", "g", List.of(), 100)));
            assertThrows(
                    SecurityException.class,
                    () -> coordinator.execute(engine, "root", badRoleSpec, 0, java.time.Duration.ofSeconds(5)));

            // Coordinator Agent can dynamically invoke team.spawn_topology@1 via ToolRegistry!
            ToolRegistry tools = new ToolRegistry();
            DynamicTeamCoordinator.registerTeamTools(tools, engine, coordinator, 0);
            var coordTurn = new AtomicInteger(0);
            var coordDef =
                    new AgentDefinition(
                            new TaskReference("coordinator", "1"),
                            (req, ctx) -> {
                                if (coordTurn.incrementAndGet() == 1) {
                                    return CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    new AgentAction.CallTools(
                                                            List.of(
                                                                    new ToolCall(
                                                                            "c1",
                                                                            DynamicTeamCoordinator
                                                                                    .TOOL_SPAWN_TOPOLOGY,
                                                                            Values.copyOf(
                                                                                    Map.of(
                                                                                            "topologyId",
                                                                                            "model-chosen",
                                                                                            "pattern",
                                                                                            "CUSTOM_DAG",
                                                                                            "members",
                                                                                            List.of(
                                                                                                    Map.of(
                                                                                                            "alias",
                                                                                                            "w1",
                                                                                                            "roleId",
                                                                                                            "worker",
                                                                                                            "goal",
                                                                                                            "do-work",
                                                                                                            "budgetTokens",
                                                                                                            200))))))),
                                                    new ModelResponse.Usage(5, 5, 10)));
                                }
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("done", true)),
                                                new ModelResponse.Usage(5, 5, 10)));
                            },
                            Values.empty(),
                            "You are team coordinator",
                            tools,
                            Set.of(
                                    DynamicTeamCoordinator.TOOL_SPAWN_TOPOLOGY,
                                    DynamicTeamCoordinator.TOOL_PEER_SEND,
                                    DynamicTeamCoordinator.TOOL_PEER_POLL),
                            Set.of("team.spawn", "team.peer"),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            ToolAuthorizationPolicy.declaredScopes(),
                            Optional.empty());
            var jobRes =
                    engine.submit(AgentJobs.job("coord-run", coordDef, AgentInput.goal("orchestrate")))
                            .await();
            assertTrue(jobRes.isSucceed(), () -> String.valueOf(jobRes.cause()));
            assertEquals(Boolean.TRUE, AgentResult.from(jobRes.result()).output().get("done").orElseThrow());
        }
    }
}
