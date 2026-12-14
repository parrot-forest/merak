package example.agentcluster;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.MerakJob;
import merak.api.Values;
import merak.cluster.api.*;
import merak.cluster.parrot.ParrotRemoteWorkerPool;
import merak.fsm.action.ActionResult;
import merak.fsm.core.StateMachineBuilder;
import merak.fsm.core.StateMachineEngine;
import merak.fsm.definition.ActionDefinition;
import merak.fsm.definition.ConditionDefinition;
import merak.fsm.scheme.*;
import merak.fsm.spi.ActionHandler;
import merak.fsm.spi.ActionType;
import merak.fsm.spi.ConditionType;
import merak.graph.ActorAgentGraph;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.scheme.*;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.actor.launcher.SchemeActorLauncher;
import parrot.lang.scheme.akka.ActorHandle;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.runtime.AkkaInbound;
import parrot.lang.scheme.akka.runtime.AkkaSchemeActorSystem;

/**
 * Demo 6 (Java-as-Host Full Cross-Matrix Interop):
 *
 * <ol>
 *   <li><b>J1 — Java Host -&gt; Merak DAG (Java Node + Scheme Node) &amp; L1 Scheme DSL Config</b>:
 *       Pure Java builds a mixed Java+Scheme DAG, AND loads a computable L1 {@code .ss} DSL via
 *       {@link SchemeGraphConfigLoader#evalConfig} with deterministic SHA-256 snapshot.
 *   <li><b>J2 — Java Host -&gt; Merak Agent mixing 3 Heterogeneous Tools</b>: One Java-hosted Agent
 *       calls a native Java Tool, a Scheme Tool ({@link SchemeToolClient}), and a Merak-FSM Tool
 *       (whose Guard &amp; Action run in Scheme) inside a single controlled Merak run.
 *   <li><b>J3 — Java Host -&gt; Typed Java Enum Merak-FSM mixing Java &amp; Scheme Guard/Action +
 *       Reverse Callback to Merak DAG</b>: Java {@link StateMachineBuilder} combines a Scheme Guard
 *       + Scheme Action on {@code APPROVE} and a Java Action on {@code EXECUTE} that triggers a
 *       Merak DAG containing a Scheme node!
 *   <li><b>J4 — Java Host -&gt; Java Actor &lt;-&gt; Scheme Actor &lt;-&gt; Java Fulfillment Actor
 *       -&gt; Merak DAG + Merak-FSM</b>: Pure Java coordinates a 3-hop Actor ring crossing Java and
 *       Scheme Actor boundaries and closing back into Merak &amp; Merak-FSM.
 *   <li><b>J5 — Java Host -&gt; Hybrid Polyglot Execution Plane</b>: Java dispatches {@code jvm.*},
 *       {@code scheme.*}, {@code python.*}, and {@code erlang.*} pools through {@link
 *       RemoteTaskTransport.Composite} &amp; {@link RemoteTaskClient} ({@code READ_ONLY} retry vs
 *       {@code WRITE} reconcile) plus L1-PURE remote Scheme evaluation.
 * </ol>
 */
public final class JavaHostEcosystemInteropDemo {

  public enum ApprovalState {
    DRAFT,
    APPROVED,
    EXECUTED
  }

  public static void main(String[] args) throws Exception {
    run();
  }

  private static SchemeMessage text(String s) {
    return new SchemeMessage("bin:parrot.text#v1", s.getBytes(StandardCharsets.UTF_8));
  }

  private static String utf8(SchemeMessage m) {
    return new String(m.payload(), StandardCharsets.UTF_8);
  }

  public static void run() throws Exception {
    System.out.println("\n=== [Demo 6] Java-as-Host Full Cross-Component Ecosystem Interop ===");

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime();
        MerakEngine engine = MerakEngine.createAndStart()) {

      // =====================================================================
      // J1: Java Host builds Mixed Java+Scheme DAG & loads L1 Scheme Config DSL
      // =====================================================================
      String schemeDiscountNode =
          """
          (import (rnrs base) (rnrs lists))
          (define (execute-node ctx inputs)
            (let ((raw (cdr (assq 'rawAmount inputs))))
              (list (cons 'discounted (- raw 30))
                    (cons 'engine "scheme-node"))))
          """;

      ActorAgentGraph mixedDag =
          ActorAgentGraph.builder()
              .node(
                  "java_load",
                  List.of(),
                  () ->
                      ctx -> {
                        long raw = ctx.parameters().require("amount", Long.class);
                        ctx.setOutput("rawAmount", raw);
                      })
              .node(
                  "scheme_discount",
                  List.of("java_load"),
                  () -> new SchemeTask("discount.ss", schemeDiscountNode, holder.schemePool()))
              .node(
                  "java_finalize",
                  List.of("scheme_discount"),
                  () ->
                      ctx -> {
                        long discounted =
                            ((Number) ctx.input("scheme_discount").get("discounted").orElseThrow())
                                .longValue();
                        ctx.setResult("finalAmount", discounted);
                        ctx.setResult(
                            "computedBy",
                            ctx.input("scheme_discount").require("engine", String.class));
                      })
              .build();

      var j1Run =
          engine
              .submit(MerakJob.of("java-host-mixed-dag", mixedDag).withParameters(Values.of("amount", 500L)))
              .await();
      if (!j1Run.isSucceed()) {
        throw new IllegalStateException("J1 mixed DAG failed", j1Run.cause());
      }
      long j1Amount = j1Run.result().require("finalAmount", Long.class);

      // Java Host loads L1 RESTRICTED_PURE Scheme DSL + SHA-256 deterministic snapshot
      String l1MultiRegionDsl =
          """
          (import (rnrs base) (rnrs lists))
          (define regions '("us" "eu"))
          (define (mk r)
            `((id . ,(string-append "calc-" r))
              (type . "scheme-ast")
              (ast . ((import (rnrs base) (rnrs lists))
                      (define (execute-node ctx inputs)
                        (let ((base (cdr (assq 'base inputs))))
                          (list (cons (string->symbol ,(string-append "v-" r)) (+ base 5)))))))))
          (define merge
            '((id . "sum")
              (type . "scheme-ast")
              (ast . ((import (rnrs base) (rnrs lists))
                      (define (execute-node ctx inputs)
                        (list (cons 'total (+ (cdr (assq 'v-us inputs))
                                              (cdr (assq 'v-eu inputs))))))))))
          `((name . "java-loaded-l1-dag")
            (nodes . ,(append (map mk regions) (list merge)))
            (edges . ,(map (lambda (r) `((from . ,(string-append "calc-" r)) (to . "sum"))) regions)))
          """;
      var snap =
          SchemeGraphConfigLoader.snapshot(
              "multi-region.ss", l1MultiRegionDsl, EngineSecurityPolicy.restrictedPure());
      ActorAgentGraph l1Dag =
          SchemeGraphConfigLoader.evalConfig(
              "multi-region.ss", l1MultiRegionDsl, EngineSecurityPolicy.restrictedPure(), holder);
      var l1Res =
          engine
              .submit(MerakJob.of("java-host-l1-dsl", l1Dag).withParameters(Values.of("base", 10L)))
              .await();
      if (!l1Res.isSucceed()) {
        throw new IllegalStateException("J1 L1 DSL failed", l1Res.cause());
      }
      long l1Total = ((Number) l1Res.outputs().get("sum").get("total").orElseThrow()).longValue();
      System.out.println(
          "  [J1 Java Host -> DAG]    mixedDag finalAmount="
              + j1Amount
              + " | L1 DSL total="
              + l1Total
              + " (sha256="
              + snap.sha256().substring(0, 12)
              + "...)");
      if (j1Amount != 470L || l1Total != 30L) {
        throw new AssertionError("Unexpected J1 outputs");
      }

      // =====================================================================
      // J3 (Prepared first so J2 & J4 can also reuse):
      // Java Host builds Typed Enum Merak-FSM mixing Scheme Guard/Action AND
      // a Reverse Java Action that triggers Merak DAG!
      // =====================================================================
      SchemeScriptRegistry fsmScripts = new SchemeScriptRegistry();
      fsmScripts.register(
          "risk-guard",
          """
          (import (rnrs))
          (define (evaluate-condition meta ctx)
            (let ((risk (cdr (assoc 'risk-score ctx))))
              `((matched . ,(< risk 70)) (reason . "scheme-risk-ok"))))
          """);
      fsmScripts.register(
          "scheme-approve-action",
          """
          (import (rnrs))
          (define (execute-action meta ctx)
            (let ((amt (cdr (assoc 'amount ctx))))
              `((ok . #t)
                (context-updates . ((approved-by . "scheme-policy") (approved-amount . ,amt)))
                (outputs . ("scheme-approved")))))
          """);

      // Custom Java ActionHandler inside Merak-FSM that reverse-triggers a Merak DAG!
      ActionHandler<Map<String, Object>> javaMerakTriggerAction =
          new ActionHandler<>() {
            @Override
            public ActionType supportedType() {
              return ActionType.FIXED;
            }

            @Override
            public String getHandlerId() {
              return "java-merak-trigger";
            }

            @Override
            public ActionResult execute(ActionDefinition action, Map<String, Object> ctx) {
              long amt = ((Number) ctx.getOrDefault("amount", 100L)).longValue();
              var dagResult =
                  engine
                      .submit(
                          MerakJob.of("fsm-callback-dag", mixedDag)
                              .withParameters(Values.of("amount", amt)))
                      .completion()
                      .toCompletableFuture()
                      .join();
              if (!dagResult.isSucceed()) {
                return ActionResult.fail("Merak DAG failed: " + dagResult.cause());
              }
              long net = dagResult.result().require("finalAmount", Long.class);
              return ActionResult.builder()
                  .success(true)
                  .outputs(List.of("merak-dag-net:" + net))
                  .contextUpdates(Map.of("merakNetAmount", net))
                  .build();
            }
          };

      StateMachineEngine<ApprovalState, Map<String, Object>> javaFsm =
          StateMachineBuilder.<ApprovalState, Map<String, Object>>create(
                  "java-approval-fsm", ApprovalState.class)
              .conditionEvaluator(new SchemeConditionEvaluator(fsmScripts, fsmRuntime))
              .actionHandler(new SchemeActionHandler(fsmScripts, fsmRuntime))
              .actionHandler(javaMerakTriggerAction)
              .state(ApprovalState.DRAFT)
              .initial()
              .end()
              .state(ApprovalState.APPROVED)
              .end()
              .state(ApprovalState.EXECUTED)
              .finalState()
              .end()
              .transition(ApprovalState.DRAFT, ApprovalState.APPROVED)
              .event("APPROVE")
              .when(
                  ConditionDefinition.builder()
                      .conditionId("c-risk")
                      .type(ConditionType.COMPOSITE)
                      .expression("risk-guard")
                      .build())
              .action(
                  ActionDefinition.builder()
                      .actionId("a-approve")
                      .type(ActionType.FIXED)
                      .handlerRef("scheme.scheme-approve-action")
                      .build())
              .end()
              .transition(ApprovalState.APPROVED, ApprovalState.EXECUTED)
              .event("EXECUTE")
              .always()
              .action(
                  ActionDefinition.builder()
                      .actionId("a-exec-merak")
                      .type(ActionType.FIXED)
                      .handlerRef("java-merak-trigger.run")
                      .build())
              .end()
              .build();

      // Run J3 directly from Java Host:
      // DRAFT --(APPROVE: Scheme Guard + Scheme Action)--> APPROVED
      // APPROVED --(EXECUTE: Java Action -> Merak DAG -> Scheme Node)--> EXECUTED
      javaFsm.create("APPR-1", new LinkedHashMap<>(Map.of("amount", 400L, "risk-score", 25)));
      var t1 = javaFsm.fire("APPR-1", "e1", "APPROVE", Map.of());
      var t2 = javaFsm.fire("APPR-1", "e2", "EXECUTE", Map.of());
      var inst = javaFsm.getInstance("APPR-1");
      System.out.println(
          "  [J3 Java Host -> FSM]    DRAFT -> "
              + t1.getToState()
              + " (Scheme Guard+Action) -> "
              + t2.getToState()
              + " (Java Action -> Merak DAG -> Scheme Node), merakNetAmount="
              + inst.getContext().get("merakNetAmount"));
      if (t2.getToState() != ApprovalState.EXECUTED
          || !Long.valueOf(370L).equals(inst.getContext().get("merakNetAmount"))) {
        throw new AssertionError("Unexpected J3 FSM->Merak callback result: " + inst.getContext());
      }

      // =====================================================================
      // J2: Java Host -> Merak Agent mixing Java Tool + Scheme Tool + FSM Tool
      // =====================================================================
      ToolRegistry hybridTools = new ToolRegistry();
      TaskReference javaInvRef = new TaskReference("java.inventory.check", "1");
      TaskReference schemeDiscRef = new TaskReference("scheme.discount.eval", "1");
      TaskReference fsmToolRef = new TaskReference("java.fsm.approve", "1");

      hybridTools.register(
          new ToolDescriptor(
              javaInvRef,
              ConfigurationSchema.anyObject(),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.READ_ONLY,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              Duration.ofSeconds(10),
              "java",
              4,
              0L,
              Set.of("inv.read"),
              false,
              CancellationCapability.REQUEST_ONLY),
          (call, ctx) ->
              CompletableFuture.completedStage(
                  Values.copyOf(Map.of("inStock", true, "unitPrice", 250L))));

      String schemeDiscTool =
          """
          (define (execute-tool call ctx)
            (let* ((args (cdr (assoc 'arguments call)))
                   (price (cdr (assoc 'price args))))
              (list (cons 'netPrice (- price 25)))))
          """;
      hybridTools.register(
          new ToolDescriptor(
              schemeDiscRef,
              ConfigurationSchema.anyObject(),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.READ_ONLY,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              Duration.ofSeconds(10),
              "scheme",
              4,
              0L,
              Set.of("price.calc"),
              false,
              CancellationCapability.REQUEST_ONLY),
          new SchemeToolClient("disc-tool.ss", schemeDiscTool, holder.schemePool()));

      hybridTools.register(
          new ToolDescriptor(
              fsmToolRef,
              ConfigurationSchema.anyObject(),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.WRITE,
              TaskDescriptor.Recovery.NONE,
              Duration.ofSeconds(10),
              "fsm",
              4,
              0L,
              Set.of("fsm.approve"),
              false,
              CancellationCapability.REQUEST_ONLY),
          (call, ctx) -> {
            String id = call.arguments().require("id", String.class);
            long amount = ((Number) call.arguments().get("amount").orElse(225L)).longValue();
            javaFsm.create(id, new LinkedHashMap<>(Map.of("amount", amount, "risk-score", 15)));
            var r = javaFsm.fire(id, "agent-ev-" + id, "APPROVE", Map.of());
            return CompletableFuture.completedStage(Values.of("fsmState", r.getToState().name()));
          });

      AtomicInteger turn = new AtomicInteger();
      ModelClient hybridAgentModel =
          (req, ctx) -> {
            int t = turn.incrementAndGet();
            return switch (t) {
              case 1 -> CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.CallTools(
                          List.of(new ToolCall("c1", javaInvRef, Values.of("sku", "SKU-9")))),
                      new ModelResponse.Usage(10, 5, 10)));
              case 2 -> CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.CallTools(
                          List.of(new ToolCall("c2", schemeDiscRef, Values.of("price", 250)))),
                      new ModelResponse.Usage(10, 5, 10)));
              case 3 -> CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.CallTools(
                          List.of(
                              new ToolCall(
                                  "c3",
                                  fsmToolRef,
                                  Values.copyOf(Map.of("id", "AGENT-ORD-1", "amount", 225L))))),
                      new ModelResponse.Usage(10, 5, 10)));
              default -> CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.Finish(Values.of("verdict", "JAVA+SCHEME+FSM_TOOLS_OK")),
                      new ModelResponse.Usage(8, 4, 10)));
            };
          };

      AgentDefinition hybridAgentDef =
          new AgentDefinition(
              new TaskReference("demo.java.hybrid.agent", "1"),
              hybridAgentModel,
              Values.empty(),
              "Java-hosted hybrid agent",
              hybridTools,
              Set.of(javaInvRef, schemeDiscRef, fsmToolRef),
              Set.of("inv.read", "price.calc", "fsm.approve"),
              ConfigurationSchema.anyObject(),
              AgentLimits.defaults(),
              ToolAuthorizationPolicy.declaredScopes(),
              Optional.empty());
      var j2Res =
          engine
              .submit(AgentJobs.job("java-host-hybrid-agent", hybridAgentDef, AgentInput.goal("process order")))
              .await();
      if (!j2Res.isSucceed()) {
        throw new IllegalStateException("J2 hybrid agent failed", j2Res.cause());
      }
      System.out.println(
          "  [J2 Java Host -> Agent]  verdict="
              + AgentResult.from(j2Res.result()).output().require("verdict", String.class)
              + ", fsmInstanceState="
              + javaFsm.getInstance("AGENT-ORD-1").getCurrentState());

      // =====================================================================
      // J4: Java Host -> Java Coordinator Actor -> Scheme Pricing Actor ->
      //     Java Fulfillment Actor -> Merak DAG + Merak-FSM (3-Hop Ring)
      // =====================================================================
      AtomicReference<AkkaSchemeActorSystem> sysRef = new AtomicReference<>();
      AtomicReference<ActorHandle> schemePricerRef = new AtomicReference<>();

      Behavior<AkkaInbound> javaFulfillmentActor =
          Behaviors.receiveMessage(
              msg -> {
                if (msg instanceof AkkaInbound.Ask ask) {
                  String[] parts = utf8(ask.message()).split(":");
                  String orderId = parts[0];
                  long priced = Long.parseLong(parts[1]);
                  javaFsm.create(
                      orderId, new LinkedHashMap<>(Map.of("amount", priced, "risk-score", 10)));
                  javaFsm.fire(orderId, "f1-" + orderId, "APPROVE", Map.of());
                  var execTr = javaFsm.fire(orderId, "f2-" + orderId, "EXECUTE", Map.of());
                  Object net = javaFsm.getInstance(orderId).getContext().get("merakNetAmount");
                  ask.replyTo().tell(text("FULFILLED:" + execTr.getToState() + ":net=" + net));
                }
                return Behaviors.same();
              });

      Behavior<AkkaInbound> javaCoordinatorActor =
          Behaviors.receiveMessage(
              msg -> {
                if (msg instanceof AkkaInbound.Ask ask) {
                  sysRef
                      .get()
                      .ask(schemePricerRef.get(), ask.message(), Duration.ofSeconds(5))
                      .whenComplete(
                          (reply, err) -> {
                            if (err != null) ask.replyTo().tell(text("ERR:" + err.getMessage()));
                            else ask.replyTo().tell(text("java-coord[" + utf8(reply) + "]"));
                          });
                }
                return Behaviors.same();
              });

      String schemePricingActorScript =
          """
          (import (rnrs) (parrot actor))
          (define (handle-message msg)
            (let* ((order-id (utf8->string (message-payload msg)))
                   (fulfill  (actor-lookup "/user/java-fulfillment"))
                   (req      (message "bin:parrot.text#v1"
                               (string->utf8 (string-append order-id ":600"))))
                   (res      (actor-ask fulfill req 5000)))
              (message "bin:parrot.text#v1"
                (string->utf8
                  (string-append "scheme-pricer(" (utf8->string (message-payload res)) ")")))))
          """;

      try (SchemeActorLauncher.LaunchedSystem launched =
          SchemeActorLauncher.builder()
              .systemName("java-host-actor-ring")
              .rootActorName("scheme-pricer")
              .javaActor("java-coord", javaCoordinatorActor)
              .javaActor("java-fulfillment", javaFulfillmentActor)
              .entrySource("scheme-pricer.ss", schemePricingActorScript)
              .start()) {
        sysRef.set(launched.schemeSystem());
        schemePricerRef.set(launched.rootHandle());
        ActorHandle coord = launched.javaActorHandles().get("java-coord");
        SchemeMessage ringReply =
            launched
                .schemeSystem()
                .ask(coord, text("RING-ORD-88"), Duration.ofSeconds(5))
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        String ringText = utf8(ringReply);
        System.out.println("  [J4 Java Host -> Actors] 3-hop ring reply = " + ringText);
        if (!ringText.contains("FULFILLED:EXECUTED:net=570")) {
          throw new AssertionError("Unexpected J4 actor ring reply: " + ringText);
        }
      }

      // =====================================================================
      // J5: Java Host -> Hybrid Polyglot Workers (JVM/Scheme/Python/Erlang)
      //     via RemoteTaskTransport.Composite + RemoteTaskClient Reconcile
      // =====================================================================
      try (ParrotRemoteWorkerPool polyglotPool = new ParrotRemoteWorkerPool(4)) {
        TaskReference pyRisk = new TaskReference("python.risk.score", "1");
        TaskReference erlNotify = new TaskReference("erlang.session.notify", "1");
        TaskReference scmEval = new TaskReference("scheme.eval.pure", "1");

        polyglotPool
            .registerWorker(
                new ParrotRemoteWorkerPool.WorkerNode("py-1", "python.ai")
                    .register(pyRisk, env -> Map.of("risk", 18, "runtime", "python")))
            .registerWorker(
                new ParrotRemoteWorkerPool.WorkerNode("erl-1", "erlang.beam")
                    .register(erlNotify, env -> Map.of("notified", true, "runtime", "erlang")))
            .registerWorker(
                new ParrotRemoteWorkerPool.WorkerNode("scm-1", "scheme.eval")
                    .register(
                        scmEval,
                        env -> {
                          String expr = String.valueOf(env.getArguments().get("expr"));
                          var evalRes =
                              Engine.evaluateRestricted(
                                  "remote.ss", expr, EngineSecurityPolicy.restrictedPure());
                          return Map.of("value", evalRes.value.toString(), "runtime", "scheme-L1");
                        }));

        RemoteTaskTransport composite =
            new RemoteTaskTransport.Composite(
                Map.of(
                    "python.", polyglotPool,
                    "erlang.", polyglotPool,
                    "scheme.", polyglotPool),
                polyglotPool);

        RemoteTaskClient pyClient =
            new RemoteTaskClient("python.ai", TaskDescriptor.Effect.READ_ONLY, composite, null, null, 2);
        RemoteTaskClient erlWriteClient =
            new RemoteTaskClient("erlang.beam", TaskDescriptor.Effect.WRITE, composite, null, null, 2);
        RemoteTaskClient scmClient =
            new RemoteTaskClient("scheme.eval", TaskDescriptor.Effect.READ_ONLY, composite, null, null, 1);

        Values pyOut =
            pyClient
                .invoke(new ToolCall("j5-py", pyRisk, Values.of("orderId", "RING-ORD-88")), null)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        Values scmOut =
            scmClient
                .invoke(new ToolCall("j5-scm", scmEval, Values.of("expr", "(* 600 9/10)")), null)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        Values erlOut =
            erlWriteClient
                .invoke(new ToolCall("j5-erl", erlNotify, Values.of("user", "alice")), null)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var erlReconcile =
            erlWriteClient
                .reconcile(new ToolCall("j5-erl", erlNotify, Values.empty()), null)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        System.out.println(
            "  [J5 Java Host -> Parrot] python="
                + pyOut.asMap()
                + " | scheme-L1="
                + scmOut.asMap()
                + " | erlang="
                + erlOut.asMap()
                + " (reconcile="
                + erlReconcile.status()
                + ")");
      }
    }
    System.out.println("  [OK] Demo 6 passed.");
  }
}
