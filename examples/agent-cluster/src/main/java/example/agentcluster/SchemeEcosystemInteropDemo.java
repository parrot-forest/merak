package example.agentcluster;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.Values;
import merak.fsm.scheme.*;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.scheme.*;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.actor.launcher.SchemeActorLauncher;
import parrot.lang.scheme.akka.ActorHandle;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.runtime.AkkaInbound;

/**
 * Demo 5 (Full Ecosystem Interop):
 *
 * <ol>
 *   <li><b>Scheme as Host Language</b>: One pure Scheme script imports BOTH {@code (merak)} and
 *       {@code (merak fsm)} to build/run a mixed Java+Scheme Merak DAG and drive a Scheme-guarded
 *       Merak-FSM order state machine.
 *   <li><b>Scheme as Execution Logic</b>: Scheme implements Merak DAG nodes ({@link SchemeTask}),
 *       Merak Agent tools ({@link SchemeToolClient}), Merak-FSM Guards &amp; Actions (L0 {@code
 *       .sexp} / L1 {@code .ss}), and Akka Typed Actor message handlers.
 *   <li><b>Cross-Component Mutual Calls</b>: Scheme Actor &lt;-&gt; Java Actor &lt;-&gt; Merak DAG
 *       &lt;-&gt; Merak-FSM closing the entire polyglot loop, plus tiered {@link
 *       EngineSecurityPolicy} bytecode whitelist enforcement.
 * </ol>
 */
public final class SchemeEcosystemInteropDemo {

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
    System.out.println("\n=== [Demo 5] Scheme as Host & Handler + Cross-Component Ecosystem Interop ===");

    try (MerakRuntimeHolder merakHolder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime()) {

      FsmEngineRegistry fsmRegistry = new FsmEngineRegistry();
      SchemeScriptRegistry fsmScripts = new SchemeScriptRegistry();

      // =====================================================================
      // PART A: Merak-FSM configured in L1 RESTRICTED_PURE S-Expr with inline Scheme Guard & Action
      // =====================================================================
      String orderFsmSexp =
          """
          '((id . "order-fsm")
            (states . ((CREATED . initial)
                       (PAID . normal)
                       (SHIPPED . final)))
            (transitions
             . (((from . CREATED)
                 (to . PAID)
                 (event . "PAY")
                 (condition . ((type . "scheme-ast")
                               (ast . ((import (rnrs base) (rnrs lists))
                                       (define (evaluate-condition cond-meta ctx)
                                         (let ((amt (assq 'amount ctx)))
                                           (and amt (> (cdr amt) 0))))))))
                 (action . ((type . "scheme-ast")
                            (ast . ((import (rnrs base) (rnrs lists))
                                    (define (execute-action action-meta ctx)
                                      (list (cons 'paid-by (cdr (assq 'buyer ctx)))
                                            (cons 'charged (cdr (assq 'amount ctx))))))))))
                ((from . PAID)
                 (to . SHIPPED)
                 (event . "SHIP")
                 (action . ((type . "scheme-ast")
                            (ast . ((import (rnrs base))
                                    (define (execute-action action-meta ctx)
                                      '((carrier . "EXPRESS")
                                        (shipped . #t)))))))))))
          """;
      SchemeFsmConfigLoader.evalConfig(
          "order-fsm.sexp",
          orderFsmSexp,
          EngineSecurityPolicy.restrictedPure(),
          fsmRegistry,
          fsmScripts,
          fsmRuntime);

      // Register a Java node inside Merak that calls Merak-FSM (Cross-component: Merak -> Merak-FSM!)
      merakHolder.registerJavaNode(
          "drive-order-fsm",
          () ->
              ctx -> {
                String orderId = ctx.parameters().require("orderId", String.class);
                Number amount =
                    (Number) ctx.input("scheme_pricer").get("finalAmount").orElse(100L);
                @SuppressWarnings("unchecked")
                var machine =
                    (FsmEngineRegistry.ManagedMachine<DynamicState>)
                        fsmRegistry.find("order-fsm").orElseThrow();
                machine.engine().create(orderId, new LinkedHashMap<>(Map.of("orderId", orderId)));
                var tr =
                    machine
                        .engine()
                        .fire(
                            orderId,
                            "ev-pay-" + orderId,
                            "PAY",
                            Map.of("amount", amount.longValue(), "buyer", "scheme-host"));
                String newState = machine.formatState(tr.getToState());
                ctx.setOutput("fsmState", newState);
                ctx.setResult("orderId", orderId);
                ctx.setResult("finalAmount", amount.longValue());
                ctx.setResult("fsmState", newState);
              });

      // =====================================================================
      // PART B: Scheme as HOST LANGUAGE orchestrating BOTH Merak & Merak-FSM
      // =====================================================================
      String hostScript =
          """
          (import (rnrs) (merak) (merak fsm))

          ;; 1) Pure Scheme builds a Merak DAG mixing a Scheme-logic node + a Java-FSM bridge node
          (define b (merak-graph-builder "scheme-hosted-order-dag"))
          (merak-add-node b "scheme_pricer"
            "(define (execute-node ctx inputs)
               (let ((raw (cdr (assoc 'rawAmount inputs))))
                 (list (cons 'finalAmount (- raw 20)))))")
          (merak-add-node b "fsm_bridge" '((type . "java-node") (ref . "drive-order-fsm")))
          (merak-add-edge b "scheme_pricer" "fsm_bridge")
          (define g (merak-build-graph b))

          ;; 2) Scheme runs the Merak DAG (which computes price in Scheme, then fires PAY on Merak-FSM!)
          (define dag-res (merak-graph-run g '((orderId . "ORD-900") (rawAmount . 200)) 10000))

          ;; 3) Scheme host then directly looks up Merak-FSM and fires SHIP (running Scheme Action!)
          (define m (fsm-lookup "order-fsm"))
          (define ship-res (fsm-fire m "ORD-900" "ev-ship-900" "SHIP" '()))
          (list dag-res ship-res)
          """;

      NativeLibrary merakLib = MerakSchemeLibrary.create(merakHolder);
      NativeLibrary fsmLib = MerakFsmSchemeLibrary.create(fsmRegistry, fsmScripts, fsmRuntime);
      try (Engine hostEngine =
          new Engine(
              s -> {}, Map.of(), List.of(merakLib, MerakJsonLibrary.SHARED, fsmLib), ResourceLimits.DEFAULT)) {
        var hostEval = hostEngine.evaluate("host-orchestrator.ss", hostScript);
        System.out.println("  [Part A+B] Pure Scheme Host orchestrated Merak DAG + Merak-FSM: " + hostEval.value);
      }

      // =====================================================================
      // PART C: Merak Agent invoking a Versioned Scheme Tool (SchemeToolClient)
      // =====================================================================
      ToolRegistry agentTools = new ToolRegistry();
      TaskReference taxToolRef = new TaskReference("scheme.tax.calc", "1");
      ToolDescriptor taxDesc =
          new ToolDescriptor(
              taxToolRef,
              ConfigurationSchema.anyObject(),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.READ_ONLY,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              Duration.ofSeconds(10),
              "scheme",
              4,
              0L,
              Set.of("calc.tax"),
              false,
              CancellationCapability.REQUEST_ONLY);
      String taxSchemeTool =
          """
          (define (execute-tool call ctx)
            (let* ((args (cdr (assoc 'arguments call)))
                   (price (cdr (assoc 'price args))))
              (list (cons 'tax (/ (* price 15) 100))
                    (cons 'currency "USD"))))
          """;
      agentTools.register(
          taxDesc, new SchemeToolClient("tax-tool.ss", taxSchemeTool, merakHolder.schemePool()));

      AtomicInteger agentTurn = new AtomicInteger();
      ModelClient agentModel =
          (req, ctx) -> {
            if (agentTurn.incrementAndGet() == 1) {
              return CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.CallTools(
                          List.of(new ToolCall("t1", taxToolRef, Values.of("price", 400)))),
                      new ModelResponse.Usage(10, 5, 20)));
            }
            return CompletableFuture.completedStage(
                new ModelResponse(
                    new AgentAction.Finish(Values.of("summary", "Tax calculated via SchemeToolClient")),
                    new ModelResponse.Usage(8, 4, 15)));
          };
      AgentDefinition agentDef =
          new AgentDefinition(
              new TaskReference("demo.scheme.agent", "1"),
              agentModel,
              Values.empty(),
              "Agent calling Scheme tool",
              agentTools,
              Set.of(taxToolRef),
              Set.of("calc.tax"),
              ConfigurationSchema.anyObject(),
              AgentLimits.defaults(),
              ToolAuthorizationPolicy.declaredScopes(),
              Optional.empty());
      try (MerakEngine engine = MerakEngine.createAndStart()) {
        var agentRun =
            engine.submit(AgentJobs.job("agent-scheme-tool", agentDef, AgentInput.goal("calc tax"))).await();
        if (!agentRun.isSucceed()) {
          throw new IllegalStateException("Agent SchemeToolClient failed", agentRun.cause());
        }
        System.out.println(
            "  [Part C]   Merak Agent -> SchemeToolClient: "
                + AgentResult.from(agentRun.result()).output().asMap());
      }

      // =====================================================================
      // PART D: Scheme Actor <-> Java Actor <-> Merak DAG Bidirectional Loop
      // =====================================================================
      Behavior<AkkaInbound> javaMerakBridgeActor =
          Behaviors.receiveMessage(
              msg -> {
                if (msg instanceof AkkaInbound.Ask ask) {
                  String orderId = utf8(ask.message());
                  var g = merakHolder.findGraph("scheme-hosted-order-dag").orElseThrow();
                  merakHolder
                      .runGraph(
                          "scheme-hosted-order-dag",
                          g,
                          Map.of("orderId", orderId, "rawAmount", 500L),
                          Duration.ofSeconds(10))
                      .whenComplete(
                          (res, err) -> {
                            if (err != null || !res.isSucceed()) {
                              ask.replyTo().tell(text("ERR"));
                            } else {
                              ask.replyTo()
                                  .tell(
                                      text(
                                          "MERAK_OK:"
                                              + res.result().require("finalAmount", Long.class)
                                              + ":"
                                              + res.result().require("fsmState", String.class)));
                            }
                          });
                }
                return Behaviors.same();
              });

      String schemeActorScript =
          """
          (import (rnrs) (parrot actor))
          (define (handle-message msg)
            (let* ((bridge (actor-lookup "/user/java-merak-bridge"))
                   (res (actor-ask bridge msg 5000)))
              (message "bin:parrot.text#v1"
                       (string->utf8
                         (string-append "scheme-actor[" (utf8->string (message-payload res)) "]")))))
          """;

      try (SchemeActorLauncher.LaunchedSystem launched =
          SchemeActorLauncher.builder()
              .systemName("ecosystem-demo-actor-sys")
              .rootActorName("scheme-order-actor")
              .javaActor("java-merak-bridge", javaMerakBridgeActor)
              .entrySource("scheme-order-actor.ss", schemeActorScript)
              .start()) {
        ActorHandle root = launched.rootHandle();
        SchemeMessage actorReply =
            launched
                .schemeSystem()
                .ask(root, text("ORD-ACTOR-7"), Duration.ofSeconds(5))
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
        String replyText = utf8(actorReply);
        System.out.println("  [Part D]   Scheme Actor <-> Java Actor <-> Merak <-> Merak-FSM: " + replyText);
        if (!replyText.contains("MERAK_OK:480:PAID")) {
          throw new AssertionError("Unexpected cross-component reply: " + replyText);
        }
      }

      // =====================================================================
      // PART E: Tiered EngineSecurityPolicy (L1-PURE Allow vs Opcode/Lib Deny)
      // =====================================================================
      var safeEval =
          Engine.evaluateRestricted(
              "safe-discount.ss", "(+ (* 120 8/10) 4)", EngineSecurityPolicy.restrictedPure());
      System.out.println("  [Part E]   L1-PURE Safe Restricted Eval = " + safeEval.value);
      try {
        Engine.evaluateRestricted(
            "illegal-io.ss",
            "(import (rnrs files)) (file-exists? \"/etc/passwd\")",
            EngineSecurityPolicy.restrictedPure());
        throw new AssertionError("Expected unauthorized library import to be blocked");
      } catch (Exception expected) {
        System.out.println("  [Guard]    L1-PURE Blocked unauthorized library: " + expected.getMessage());
      }
    }
    System.out.println("  [OK] Demo 5 passed.");
  }
}
