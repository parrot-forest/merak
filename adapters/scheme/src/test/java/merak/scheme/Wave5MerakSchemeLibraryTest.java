package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.team.*;
import merak.api.Values;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import parrot.lang.scheme.*;

/**
 * Wave 5 verification for full {@code (merak)} Scheme host library (Gap #2) and {@link SchemeTask}
 * structured control directives ({@code __result__}, {@code __branches__}).
 */
@Timeout(30)
class Wave5MerakSchemeLibraryTest {

  @Test
  void pureSchemeDrivesFullGraphParsePatchTeamSubmitCancelAndBranchingControls() throws Exception {
    try (MerakEngine engine = MerakEngine.createAndStart();
        SchemeExecutionPool pool = new SchemeExecutionPool();
        MerakRuntimeHolder holder = new MerakRuntimeHolder(engine, pool)) {

      // 1. Register versioned TaskRegistry task so (merak-graph-parse ...) compiles full GraphDocument!
      TaskRegistry taskRegistry = new TaskRegistry();
      taskRegistry.registerVersion(
          new TaskDescriptor(
              new TaskReference("math.scale", "1"),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.PURE,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              TaskDescriptor.StopContract.NONE),
          cfg ->
              ctx -> {
                int factor = ((Number) cfg.get("factor").orElse(2)).intValue();
                int x = ((Number) ctx.parameters().get("x").orElse(1)).intValue();
                ctx.setOutput("scaled", x * factor);
                ctx.setResult("answer", x * factor);
              });
      holder.setTaskRegistry(taskRegistry);

      // 2. Register a DynamicTeamCoordinator so pure Scheme can drive multi-agent teams!
      AgentDefinition workerDef =
          new AgentDefinition(
              new TaskReference("scheme-team-worker", "1"),
              (req, ctx) ->
                  CompletableFuture.completedStage(
                      new ModelResponse(
                          new AgentAction.Finish(Values.of("summary", "done:" + req.goal())),
                          new ModelResponse.Usage(2, 2, 4))),
              Values.empty(),
              "Worker",
              new ToolRegistry(),
              Set.of(),
              Set.of(),
              ConfigurationSchema.anyObject(),
              AgentLimits.defaults(),
              ToolAuthorizationPolicy.declaredScopes(),
              Optional.empty());
      AgentTeamPolicy teamPolicy =
          AgentTeamPolicy.builder()
              .addRole(AgentRoleTemplate.of("worker", "Worker", workerDef))
              .build();
      DynamicTeamCoordinator team =
          new DynamicTeamCoordinator(
              teamPolicy, new TeamBudgetLedger(1000, 500_000, 20, 10), new PeerMailbox(teamPolicy));
      holder.registerTeam("alpha-team", team);

      // 3. Test SchemeTask __result__ + __branches__ control directives on a branching graph!
      ActorAgentGraph branchGraph =
          ActorAgentGraph.builder()
              .controlledNode(
                  "route",
                  List.of(),
                  NodeControls.branch(Map.of("high", "hi", "low", "lo")),
                  () ->
                      new SchemeTask(
                          "route.ss",
                          """
                          (define (execute-node ctx inputs)
                            (let ((n (cdr (assoc 'n inputs))))
                              `((routed . #t)
                                (__branches__ . ,(if (> n 10) '("high") '("low"))))))
                          """,
                          pool))
              .node(
                  "hi",
                  List.of("route"),
                  () ->
                      new SchemeTask(
                          "hi.ss",
                          """
                          (define (execute-node ctx inputs)
                            '((branch . "HIGH")
                              (__result__ . ((chosen . "HIGH")))))
                          """,
                          pool))
              .node(
                  "lo",
                  List.of("route"),
                  () ->
                      new SchemeTask(
                          "lo.ss",
                          """
                          (define (execute-node ctx inputs)
                            '((branch . "LOW")
                              (__result__ . ((chosen . "LOW")))))
                          """,
                          pool))
              .build();
      holder.registerGraph("branch-demo", branchGraph);

      NativeLibrary merakLib = MerakSchemeLibrary.create(holder);
      String hostScript =
          """
          (import (rnrs) (merak))
          (let* (;; Full GraphDocument compilation via SchemeGraphParser!
                 (g (merak-graph-parse "scaled-dag"
                      '((schemaVersion . 1)
                        (nodes . (((id . "calc")
                                   (tasks . (((type . "math.scale")
                                              (version . "1")
                                              (config . ((factor . 7)))))))))
                        (outputMapping . ((final . ((from . "output") (node . "calc") (key . "scaled"))))))))
                 (r1 (merak-graph-run g '((x . 6))))
                 ;; GraphPatch parsing via SchemeGraphParser!
                 (patch-info (merak-graph-patch
                      '((patchVersion . 1)
                        (operations . (((op . "removeEdge") (source . "a") (target . "b")))))))
                 ;; Branching SchemeTask (__branches__ + __result__)
                 (bg (merak-graph-lookup "branch-demo"))
                 (r2 (merak-graph-run bg '((n . 42))))
                 ;; DynamicTeamCoordinator driven directly from pure Scheme!
                 (tr (merak-team-run "alpha-team"
                      '((topologyId . "scm-topo-1")
                        (pattern . "SEQUENTIAL_HANDOFF")
                        (members . (((alias . "w1")
                                     (roleId . "worker")
                                     (goal . "ship-wave5")
                                     (dependsOn . ())
                                     (budgetTokens . 200))))))))
            (list (cdr (assoc 'final (cdr (assoc 'result r1))))
                  (= (cdr (assoc 'operationCount patch-info)) 1)
                  (cdr (assoc 'chosen (cdr (assoc 'result r2))))
                  (cdr (assoc 'succeed tr))))
          """;

      try (Engine schemeEngine =
          new Engine(System.out::print, Map.of(), List.of(merakLib), ResourceLimits.DEFAULT)) {
        Engine.Result evalRes = schemeEngine.evaluate("wave5-host.ss", hostScript);
        @SuppressWarnings("unchecked")
        List<Object> vals = (List<Object>) SchemeValueCodec.toJava(evalRes.value);
        assertEquals(List.of(42L, true, "HIGH", true), vals);
      }
    }
  }
}
