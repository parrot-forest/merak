package merak.parrot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.scheme.MerakRuntimeHolder;
import org.junit.jupiter.api.Test;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.ComponentContext;
import scala.Option;

class MerakEvalAndDatumProtocolTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void graphAndAgentComponentsSupportDatumDualProtocolAndSexpConfig() throws Exception {
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      ActorAgentGraph graph = ActorAgentGraph.builder()
          .node("step1", List.of(), () -> (Task) (MerakTaskContext ctx) -> {
            long n = ((Number) ctx.parameters().get("n").orElse(0)).longValue();
            ctx.setOutput("doubled", n * 2);
          })
          .build();
      holder.registerGraph("calc", graph);
      holder.registerAgent("echo-agent", in -> CompletableFuture.completedFuture(Map.of("echo", in.get("msg"))));

      // S-Expr component configs with comments!
      byte[] graphCfg = ";; S-Expr config\n((allowedGraphs . (\"calc\")))".getBytes(StandardCharsets.UTF_8);
      byte[] agentCfg = "((allowedAgents . (\"echo-agent\")))".getBytes(StandardCharsets.UTF_8);

      MerakGraphComponent graphSpi = new MerakGraphComponent(holder);
      MerakAgentComponent agentSpi = new MerakAgentComponent(holder);
      ActorSystem<Object> graphSys = ActorSystem.create(
          graphSpi.behavior(new ComponentContext("/user/merak-graph", "1", Option.apply(graphCfg), Option.empty())),
          "merak-graph-datum-test");
      ActorSystem<Object> agentSys = ActorSystem.create(
          agentSpi.behavior(new ComponentContext("/user/merak-agent", "1", Option.apply(agentCfg), Option.empty())),
          "merak-agent-datum-test");
      try {
        // 1. Graph +datum request -> +datum reply
        byte[] gReq = "((graph . \"calc\") (inputs . ((n . 21))))".getBytes(StandardCharsets.UTF_8);
        Object gReply = AskPattern.ask(
                graphSys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_RUN + MerakWireCodec.DATUM_SUFFIX, gReq, replyTo, Option.empty()),
                Duration.ofSeconds(10),
                graphSys.scheduler())
            .toCompletableFuture()
            .get(10, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyOk gOk = assertInstanceOf(BridgeActor.BridgeReplyOk.class, gReply);
        assertEquals(MerakWireCodec.TYPE_GRAPH_RUN_RESULT + MerakWireCodec.DATUM_SUFFIX, gOk.typeKey());
        String gText = new String(gOk.payload(), StandardCharsets.UTF_8);
        Value gDatum = Reader.readDatum("reply", gText, EngineSecurityPolicy.dataOnly().resourceLimits());
        assertTrue(gText.contains("(doubled . 42)"));
        assertTrue(gDatum instanceof Value.Pair);

        // 2. Graph Status +datum
        Object statusReply = AskPattern.ask(
                graphSys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_STATUS + MerakWireCodec.DATUM_SUFFIX,
                    "((runId . \"missing-run\"))".getBytes(StandardCharsets.UTF_8),
                    replyTo,
                    Option.empty()),
                Duration.ofSeconds(5),
                graphSys.scheduler())
            .toCompletableFuture()
            .get(5, TimeUnit.SECONDS);
        assertEquals(MerakWireCodec.CODE_NOT_FOUND, assertInstanceOf(BridgeActor.BridgeReplyErr.class, statusReply).code());

        // 3. Agent +datum request -> +datum reply
        byte[] aReq = "((agent . \"echo-agent\") (input . ((msg . \"hello-datum\"))))".getBytes(StandardCharsets.UTF_8);
        Object aReply = AskPattern.ask(
                agentSys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_AGENT_INVOKE + MerakWireCodec.DATUM_SUFFIX, aReq, replyTo, Option.empty()),
                Duration.ofSeconds(10),
                agentSys.scheduler())
            .toCompletableFuture()
            .get(10, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyOk aOk = assertInstanceOf(BridgeActor.BridgeReplyOk.class, aReply);
        assertEquals(MerakWireCodec.TYPE_AGENT_RESULT + MerakWireCodec.DATUM_SUFFIX, aOk.typeKey());
        assertTrue(new String(aOk.payload(), StandardCharsets.UTF_8).contains("hello-datum"));
      } finally {
        graphSys.terminate();
        agentSys.terminate();
      }
    }
  }

  @Test
  void evalComponentExecutesJsonAndDatumSafelyAndBlocksAllRedTeamAttacks() throws Exception {
    MerakEvalComponent evalSpi = new MerakEvalComponent(EngineSecurityPolicy.restrictedPure(), Set.of(), 4);
    ActorSystem<Object> sys = ActorSystem.create(
        evalSpi.behavior(new ComponentContext("/user/merak-eval", "1", Option.empty(), Option.empty())),
        "merak-eval-test");
    try {
      // 1. JSON request with entry + input
      byte[] jsonReq = MAPPER.writeValueAsBytes(Map.of(
          "profile", "L1-COMPUTE",
          "program", "(import (rnrs base) (rnrs lists)) (define (calc in) (+ (* 2 (cdr (assq 'x in))) 1))",
          "entry", "calc",
          "input", Map.of("x", 20)));
      BridgeActor.BridgeReplyOk jsonOk = assertInstanceOf(BridgeActor.BridgeReplyOk.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN, jsonReq));
      assertEquals(MerakWireCodec.TYPE_EVAL_RESULT, jsonOk.typeKey());
      JsonNode jsonBody = MAPPER.readTree(jsonOk.payload());
      assertTrue(jsonBody.get("ok").asBoolean());
      assertEquals(41, jsonBody.get("result").asInt());
      assertTrue(jsonBody.get("metrics").get("instructions").asLong() > 0);

      // 2. +datum request with inline AST program and exact rational arithmetic (1/10 + 2/10 = 3/10!)
      String datumReq =
          "((profile . \"L1-COMPUTE\")\n"
              + " (program . ((import (rnrs base) (rnrs lists))\n"
              + "             (define (add-tax in) (+ (cdr (assq 'price in)) 1/10))))\n"
              + " (entry . \"add-tax\")\n"
              + " (input . ((price . 2/10)))\n"
              + " (timeoutMs . 2000))\n";
      BridgeActor.BridgeReplyOk datumOk = assertInstanceOf(BridgeActor.BridgeReplyOk.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN + MerakWireCodec.DATUM_SUFFIX, datumReq.getBytes(StandardCharsets.UTF_8)));
      assertEquals(MerakWireCodec.TYPE_EVAL_RESULT + MerakWireCodec.DATUM_SUFFIX, datumOk.typeKey());
      String datumText = new String(datumOk.payload(), StandardCharsets.UTF_8);
      assertTrue(datumText.contains("(result . 3/10)"), "Exact rational 3/10 must be preserved: " + datumText);

      // 3. Ceiling clamp: requesting L2 or L3 when ceiling is L1 -> 403 profile-denied
      BridgeActor.BridgeReplyErr profErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of("profile", "L2", "program", "(import (rnrs base)) 1"))));
      assertEquals(MerakWireCodec.CODE_FORBIDDEN, profErr.code());
      assertTrue(profErr.detail().contains("merak.eval.profile-denied"));

      // 4. Red-team: file I/O library denied -> 403 library-denied
      BridgeActor.BridgeReplyErr libErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of("profile", "L1-COMPUTE", "program", "(import (rnrs files)) 1"))));
      assertEquals(MerakWireCodec.CODE_FORBIDDEN, libErr.code());
      assertTrue(libErr.detail().contains("merak.eval.library-denied"));

      // 5. Red-team: macro-smuggled CLOSURE under L1-EXPR -> 403 opcode-denied
      BridgeActor.BridgeReplyErr opErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of(
                  "profile", "L1-EXPR",
                  "program", "(import (rnrs base)) (define-syntax f (syntax-rules () ((_ x) (lambda (y) (+ x y))))) (f 1)"))));
      assertEquals(MerakWireCodec.CODE_FORBIDDEN, opErr.code());
      assertTrue(opErr.detail().contains("merak.eval.opcode-denied"));

      // 6. Red-team: infinite loop hits budget -> 429 budget-exceeded
      BridgeActor.BridgeReplyErr budErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of(
                  "profile", "L1-COMPUTE",
                  "program", "(import (rnrs base)) (let loop () (loop))"))));
      assertEquals(MerakWireCodec.CODE_BUDGET, budErr.code());
      assertTrue(budErr.detail().contains("merak.eval.budget-exceeded"));

      // 7. Red-team: returning a closure -> 400 non-data-result
      BridgeActor.BridgeReplyErr nonDataErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of(
                  "profile", "L1-COMPUTE",
                  "program", "(import (rnrs base)) (lambda (x) x)"))));
      assertEquals(MerakWireCodec.CODE_BAD_REQUEST, nonDataErr.code());
      assertTrue(nonDataErr.detail().contains("merak.eval.non-data-result"));

      // 8. Injection guard on entry identifier & unknown typeKey
      BridgeActor.BridgeReplyErr badEntry = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of(
                  "profile", "L1-COMPUTE",
                  "program", "(import (rnrs base)) (define (f x) x)",
                  "entry", "f) (evil"))));
      assertEquals(MerakWireCodec.CODE_BAD_REQUEST, badEntry.code());

      BridgeActor.BridgeReplyErr badType = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, "bin:unknown#v1", "{}".getBytes(StandardCharsets.UTF_8)));
      assertEquals(MerakWireCodec.CODE_BAD_REQUEST, badType.code());

      // 9. Graceful drain rejects subsequent requests with merak.draining
      evalSpi.parrotDrain().toCompletableFuture().get(5, TimeUnit.SECONDS);
      BridgeActor.BridgeReplyErr drainErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN, jsonReq));
      assertEquals(MerakWireCodec.CODE_INTERNAL, drainErr.code());
      assertTrue(drainErr.detail().contains("merak.draining"));
    } finally {
      sys.terminate();
    }
  }

  @Test
  void evalComponentEnforcesSha256ProgramHashAllowlist() throws Exception {
    String approvedProgram = "(import (rnrs base)) (+ 10 20)";
    String approvedHash = sha256Hex(approvedProgram);
    byte[] cfg = ("((allowedProgramHashes . (\"" + approvedHash + "\")))").getBytes(StandardCharsets.UTF_8);

    MerakEvalComponent evalSpi = new MerakEvalComponent();
    ActorSystem<Object> sys = ActorSystem.create(
        evalSpi.behavior(new ComponentContext("/user/merak-eval", "1", Option.apply(cfg), Option.empty())),
        "merak-eval-hash-test");
    try {
      // Approved hash passes
      BridgeActor.BridgeReplyOk ok = assertInstanceOf(BridgeActor.BridgeReplyOk.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of("program", approvedProgram))));
      assertEquals(30, MAPPER.readTree(ok.payload()).get("result").asInt());

      // Unapproved program rejected with 403 hash-denied
      BridgeActor.BridgeReplyErr denied = assertInstanceOf(BridgeActor.BridgeReplyErr.class,
          ask(sys, MerakWireCodec.TYPE_EVAL_RUN,
              MAPPER.writeValueAsBytes(Map.of("program", "(import (rnrs base)) (+ 10 21)"))));
      assertEquals(MerakWireCodec.CODE_FORBIDDEN, denied.code());
      assertTrue(denied.detail().contains("merak.eval.hash-denied"));
    } finally {
      sys.terminate();
    }
  }

  private static Object ask(ActorSystem<Object> sys, String typeKey, byte[] payload) throws Exception {
    return AskPattern.ask(
            sys,
            (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(typeKey, payload, replyTo, Option.empty()),
            Duration.ofSeconds(10),
            sys.scheduler())
        .toCompletableFuture()
        .get(10, TimeUnit.SECONDS);
  }

  private static String sha256Hex(String text) throws Exception {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    return HexFormat.of().formatHex(md.digest(text.getBytes(StandardCharsets.UTF_8)));
  }
}
