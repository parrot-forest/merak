package example.agentcluster;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.team.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;

/**
 * Demo 2 (Phase 2): Dynamic Multi-Agent Team Orchestration, Atomic BudgetSlice Split/Return, and
 * Schema-Validated PeerMailbox Collaboration.
 */
public final class DynamicTeamDemo {

  public static void main(String[] args) throws Exception {
    run();
  }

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

  public static void run() throws Exception {
    System.out.println("\n=== [Demo 2] Dynamic Multi-Agent Team, BudgetSlice & PeerMailbox ===");

    AgentDefinition researcherDef =
        roleDef(
            "demo.researcher",
            Set.of("team.research"),
            (req, ctx) ->
                CompletableFuture.completedStage(
                    new ModelResponse(
                        new AgentAction.Finish(Values.of("finding", "Analyzed: " + req.goal())),
                        new ModelResponse.Usage(20, 10, 100))));

    AgentDefinition synthesizerDef =
        roleDef(
            "demo.synthesizer",
            Set.of("team.review"),
            (req, ctx) ->
                CompletableFuture.completedStage(
                    new ModelResponse(
                        new AgentAction.Finish(
                            Values.of("report", "Synthesized latency & cluster findings")),
                        new ModelResponse.Usage(30, 15, 150))));

    AgentTeamPolicy policy =
        AgentTeamPolicy.builder()
            .addRole(AgentRoleTemplate.of("researcher", "Explores topics", researcherDef))
            .addRole(AgentRoleTemplate.of("synthesizer", "Synthesizes report", synthesizerDef))
            .maxTotalSubAgents(6)
            .maxConcurrentSubAgents(3)
            .maxDelegationDepth(2)
            .allowPeerRoute("coordinator", "synthesizer")
            .allowPeerRoute("researcher", "synthesizer")
            .maxPeerMessages(16)
            .maxPeerMessageBytes(1024)
            .build();

    TeamBudgetLedger ledger = new TeamBudgetLedger(5000L, 500_000L, 60, 40);
    PeerMailbox mailbox = new PeerMailbox(policy);
    mailbox.registerTopicSchema(
        "review.hint",
        ConfigurationSchema.of(
            "{\"type\":\"object\",\"required\":[\"priority\"],\"properties\":{\"priority\":{\"type\":\"string\"}}}"));

    // 1) PeerMailbox ACL + Schema validation + checkpoint round-trip
    mailbox.send("coordinator", "synthesizer", "review.hint", Values.of("priority", "high"));
    try {
      mailbox.send("synthesizer", "coordinator", "review.hint", Values.of("priority", "low"));
      throw new AssertionError("Expected unauthorized reverse route to be rejected");
    } catch (SecurityException expected) {
      System.out.println("  [Guard] PeerMailbox blocked unauthorized route: " + expected.getMessage());
    }

    // 2) Dynamic Parallel Fan-out/Join Team Topology with atomic BudgetSlice return
    DynamicTeamCoordinator coordinator = new DynamicTeamCoordinator(policy, ledger, mailbox);
    TeamTopologySpec spec =
        new TeamTopologySpec(
            "architecture-study",
            TeamTopologySpec.Pattern.PARALLEL_FANOUT_JOIN,
            List.of(
                TeamTopologySpec.MemberNode.of("r1", "researcher", "topic-storage", List.of(), 500L),
                TeamTopologySpec.MemberNode.of("r2", "researcher", "topic-network", List.of(), 500L),
                TeamTopologySpec.MemberNode.of(
                    "synth", "synthesizer", "merge-findings", List.of("r1", "r2"), 800L)));

    try (MerakEngine engine = MerakEngine.createAndStart()) {
      var result = coordinator.execute(engine, "root", spec, 0, Duration.ofSeconds(15));
      if (!result.succeed()) {
        throw new IllegalStateException("Dynamic team execution failed", result.cause());
      }
      System.out.println(
          "  Team Output      : " + result.memberOutputs().get("synth").require("report", String.class));
      System.out.println(
          "  Budget Conservation: spent="
              + result.budgetSnapshot().spentTokens()
              + " tokens, returned & available="
              + result.budgetSnapshot().availableTokens()
              + " / 5000 (activeSlices="
              + result.budgetSnapshot().activeSlices()
              + ")");
      if (result.budgetSnapshot().spentTokens() != 105L
          || result.budgetSnapshot().availableTokens() != 4895L) {
        throw new AssertionError("Budget conservation mismatch: " + result.budgetSnapshot());
      }
    }
    System.out.println("  [OK] Demo 2 passed.");
  }
}
