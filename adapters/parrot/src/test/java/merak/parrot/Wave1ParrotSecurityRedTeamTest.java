package merak.parrot;

import static org.junit.jupiter.api.Assertions.*;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import merak.graph.ActorAgentGraph;
import merak.scheme.MerakRuntimeHolder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.ComponentContext;
import scala.Option;

@Timeout(30)
class Wave1ParrotSecurityRedTeamTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void allowListParsingIsStrictlyFailClosedOnMalformedAndEmptyConfigs() throws Exception {
    // Malformed JSON and S-Expr must throw instead of silently returning empty open allowlist!
    assertThrows(
        IllegalArgumentException.class,
        () -> MerakWireCodec.parseOptionalAllowList("{not-valid-json".getBytes(StandardCharsets.UTF_8), "allowedGraphs"));
    assertThrows(
        IllegalArgumentException.class,
        () -> MerakWireCodec.parseOptionalAllowList("((allowedGraphs . \"not-a-list\"))".getBytes(StandardCharsets.UTF_8), "allowedGraphs"));
    assertThrows(
        IllegalArgumentException.class,
        () -> MerakWireCodec.parseOptionalAllowList("{\"allowedGraphs\": 123}".getBytes(StandardCharsets.UTF_8), "allowedGraphs"));

    // Explicit empty array -> Optional.of(Set.of()) (deny-all, NOT unrestricted!)
    var emptyJson = MerakWireCodec.parseOptionalAllowList("{\"allowedGraphs\": []}".getBytes(StandardCharsets.UTF_8), "allowedGraphs");
    assertTrue(emptyJson.isPresent());
    assertTrue(emptyJson.get().isEmpty());

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.registerGraph("secret-graph", ActorAgentGraph.builder().node("n1", List.of(), () -> ctx -> {}).build());
      MerakGraphComponent spi = new MerakGraphComponent(holder);
      byte[] denyAllCfg = "{\"allowedGraphs\": []}".getBytes(StandardCharsets.UTF_8);
      ActorSystem<Object> sys = ActorSystem.create(
          spi.behavior(new ComponentContext("/user/merak-graph", "1", Option.apply(denyAllCfg), Option.empty())),
          "merak-graph-denyall-test");
      try {
        Object reply = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_RUN,
                    "{\"graph\":\"secret-graph\"}".getBytes(StandardCharsets.UTF_8),
                    replyTo,
                    Option.empty()),
                Duration.ofSeconds(5),
                sys.scheduler())
            .toCompletableFuture()
            .get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyErr err = assertInstanceOf(BridgeActor.BridgeReplyErr.class, reply);
        assertEquals(MerakWireCodec.CODE_FORBIDDEN, err.code());
      } finally {
        sys.terminate();
      }
    }
  }

  @Test
  void evalComponentClampsByIntersectionAndBlocksEntryInjectionAndBuiltins() throws Exception {
    // Custom stricter ceiling: L1-COMPUTE rank, but ONLY 500 instructions and 40ms wall time!
    EngineSecurityPolicy strictCeiling =
        EngineSecurityPolicy.restrictedPure()
            .toBuilder()
            .maxInstructionBudget(500L)
            .maxWallTime(Duration.ofMillis(40))
            .build();
    MerakEvalComponent evalSpi = new MerakEvalComponent(strictCeiling, Set.of(), 2);

    // Lower-rank L1-EXPR request MUST NOT relax ceiling's 500-instruction / 40ms limits!
    EngineSecurityPolicy clamped = evalSpi.clampPolicy("L1-EXPR", 5000L);
    assertEquals(500L, clamped.maxInstructionBudget());
    assertEquals(Duration.ofMillis(40), clamped.maxWallTime());
    assertFalse(clamped.allowedOpcodes().contains(EngineSecurityPolicy.Opcode.CLOSURE));

    ActorSystem<Object> sys = ActorSystem.create(
        evalSpi.behavior(new ComponentContext("/user/merak-eval", "1", Option.empty(), Option.empty())),
        "merak-eval-redteam-test");
    try {
      // 1) Entry referencing inherited built-in '+' (not user-defined) must be rejected!
      Object builtinReply = AskPattern.ask(
              sys,
              (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                  MerakWireCodec.TYPE_EVAL_RUN,
                  MAPPER.writeValueAsBytes(Map.of(
                      "profile", "L1-COMPUTE",
                      "program", "(import (rnrs base)) 1",
                      "entry", "+",
                      "input", 5)),
                  replyTo,
                  Option.empty()),
              Duration.ofSeconds(5),
              sys.scheduler())
          .toCompletableFuture()
          .get(5, TimeUnit.SECONDS);
      assertEquals(MerakWireCodec.CODE_BAD_REQUEST, assertInstanceOf(BridgeActor.BridgeReplyErr.class, builtinReply).code());

      // 2) Program ending with trailing comment + valid user entry works cleanly (no concat corruption!)
      Object trailingCommentReply = AskPattern.ask(
              sys,
              (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                  MerakWireCodec.TYPE_EVAL_RUN,
                  MAPPER.writeValueAsBytes(Map.of(
                      "profile", "L1-COMPUTE",
                      "program", "(import (rnrs base)) (define (id x) x) ; trailing comment without newline",
                      "entry", "id",
                      "input", 77)),
                  replyTo,
                  Option.empty()),
              Duration.ofSeconds(5),
              sys.scheduler())
          .toCompletableFuture()
          .get(5, TimeUnit.SECONDS);
      BridgeActor.BridgeReplyOk ok = assertInstanceOf(BridgeActor.BridgeReplyOk.class, trailingCommentReply);
      assertEquals(77, MAPPER.readTree(ok.payload()).get("result").asInt());

      // 3) Pipe/backslash escape in entry identifier rejected
      Object badId = AskPattern.ask(
              sys,
              (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                  MerakWireCodec.TYPE_EVAL_RUN,
                  MAPPER.writeValueAsBytes(Map.of(
                      "profile", "L1-COMPUTE",
                      "program", "(import (rnrs base)) (define (id x) x)",
                      "entry", "|id|")),
                  replyTo,
                  Option.empty()),
              Duration.ofSeconds(5),
              sys.scheduler())
          .toCompletableFuture()
          .get(5, TimeUnit.SECONDS);
      assertEquals(MerakWireCodec.CODE_BAD_REQUEST, assertInstanceOf(BridgeActor.BridgeReplyErr.class, badId).code());
    } finally {
      sys.terminate();
    }
  }
}
