package merak.parrot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import merak.agent.AgentBudgetExceededException;
import merak.agent.ToolCall;
import merak.agent.ToolClient;
import merak.api.Values;
import merak.fsm.core.StateMachineBuilder;
import merak.fsm.core.StateMachineEngine;
import merak.fsm.parrot.FsmWireCodec;
import merak.fsm.scheme.FsmEngineRegistry;
import merak.graph.ActorAgentGraph;
import merak.graph.TaskReference;
import merak.scheme.MerakRuntimeHolder;
import merak.scheme.SchemeTask;
import org.junit.jupiter.api.Test;
import parrot.lang.scheme.akka.ReceptionEvent;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.CausalTrace;
import parrot.protocol.jvm.ComponentContext;
import scala.Option;

class MerakParrotComprehensiveTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  enum OrderState {
    INIT,
    PAID,
    SHIPPED
  }

  @Test
  void wireCodecCoversAllLimitsAndErrorMappings() {
    assertThrows(MerakWireCodec.WireError.class, () -> MerakWireCodec.parseEnvelope(null));
    assertThrows(MerakWireCodec.WireError.class,
        () -> MerakWireCodec.parseEnvelope(new byte[MerakWireCodec.MAX_PAYLOAD_BYTES + 1]));
    assertThrows(MerakWireCodec.WireError.class,
        () -> MerakWireCodec.parseEnvelope("{bad".getBytes(StandardCharsets.UTF_8)));
    assertThrows(MerakWireCodec.WireError.class,
        () -> MerakWireCodec.parseEnvelope("[1]".getBytes(StandardCharsets.UTF_8)));
    String deep = "{\"k\":".repeat(70) + "1" + "}".repeat(70);
    assertThrows(MerakWireCodec.WireError.class,
        () -> MerakWireCodec.parseEnvelope(deep.getBytes(StandardCharsets.UTF_8)));

    assertEquals(MerakWireCodec.CODE_BUDGET,
        MerakWireCodec.mapThrowable(new AgentBudgetExceededException("budget")).code());
    assertEquals(MerakWireCodec.CODE_TIMEOUT,
        MerakWireCodec.mapThrowable(new TimeoutException("slow")).code());
    assertEquals(MerakWireCodec.CODE_BAD_REQUEST,
        MerakWireCodec.mapThrowable(new IllegalArgumentException("bad")).code());
    assertEquals(MerakWireCodec.CODE_INTERNAL,
        MerakWireCodec.mapThrowable(new RuntimeException("err")).code());

    assertThrows(
        IllegalArgumentException.class,
        () -> MerakWireCodec.parseAllowList("{bad".getBytes(StandardCharsets.UTF_8), "allowedGraphs"));
  }

  @Test
  void agentComponentCoversAskDeliverWhitelistNotFoundDrainAndPostDrainRejection() throws Exception {
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.registerAgent("planner", in ->
          CompletableFuture.completedFuture(Map.of("plan", "steps-for-" + in.get("goal"))));

      AtomicReference<String> replyTarget = new AtomicReference<>();
      AtomicReference<Optional<TraceParent>> replyTrace = new AtomicReference<>();
      CompletableFuture<Void> asyncSent = new CompletableFuture<>();
      SchemeParrotPort port = new SchemeParrotPort() {
        @Override public CompletionStage<SchemeMessage> ask(String p, SchemeMessage m, Duration t, Optional<TraceParent> tr) {
          return CompletableFuture.completedFuture(m);
        }
        @Override public CompletionStage<Void> tell(String p, SchemeMessage m, Optional<TraceParent> tr) {
          replyTarget.set(p);
          replyTrace.set(tr);
          asyncSent.complete(null);
          return CompletableFuture.completedFuture(null);
        }
        @Override public CompletionStage<Void> deliver(String p, SchemeMessage m, Duration t, Optional<TraceParent> tr) {
          return tell(p, m, tr);
        }
        @Override public Flow.Publisher<ReceptionEvent> subscribe(String key) { return s -> {}; }
        @Override public void close() {}
      };

      MerakAgentComponent spi = new MerakAgentComponent(holder);
      byte[] cfg = "{\"allowedAgents\":[\"planner\"]}".getBytes(StandardCharsets.UTF_8);
      ComponentContext ctx = new ComponentContext("/user/merak-agent", "1", Option.apply(cfg), Option.apply(port));
      ActorSystem<Object> sys = ActorSystem.create(spi.behavior(ctx), "merak-agent-comp-test");
      try {
        // Ask success
        Object ok = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_AGENT_INVOKE,
                    "{\"agent\":\"planner\",\"input\":{\"goal\":\"ship\"}}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyOk okReply = assertInstanceOf(BridgeActor.BridgeReplyOk.class, ok);
        assertEquals("steps-for-ship", MAPPER.readTree(okReply.payload()).get("plan").asText());

        // Whitelist rejection
        Object forbidden = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_AGENT_INVOKE,
                    "{\"agent\":\"admin-agent\",\"input\":{}}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(MerakWireCodec.CODE_FORBIDDEN, assertInstanceOf(BridgeActor.BridgeReplyErr.class, forbidden).code());

        // Unsupported typeKey
        Object badType = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    "bin:wrong#v1", "{}".getBytes(StandardCharsets.UTF_8), replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(MerakWireCodec.CODE_BAD_REQUEST, assertInstanceOf(BridgeActor.BridgeReplyErr.class, badType).code());

        // Deliver with async replyTo + TraceParent
        CausalTrace.Parent trace = new CausalTrace.Parent("abcdef0123456789abcdef0123456789", "abcdef0123456789");
        String deliverJson = ""
            + "{\"correlationId\":\"c-ag-1\",\"replyTo\":\"parrot://erl-gw-1/user/agent-caller\","
            + "\"request\":{\"agent\":\"planner\",\"input\":{\"goal\":\"audit\"}}}";
        Object delivered = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeDeliver(
                    MerakWireCodec.TYPE_AGENT_INVOKE,
                    deliverJson.getBytes(StandardCharsets.UTF_8),
                    replyTo,
                    Option.apply(trace)),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(BridgeActor.BridgeCompleted$.MODULE$, delivered);
        asyncSent.get(3, TimeUnit.SECONDS);
        assertEquals("parrot://erl-gw-1/user/agent-caller", replyTarget.get());
        assertEquals("abcdef0123456789abcdef0123456789", replyTrace.get().orElseThrow().traceId());

        // Drain then verify subsequent request is rejected as draining
        spi.parrotDrain().get(3, TimeUnit.SECONDS);
        Object afterDrain = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_AGENT_INVOKE,
                    "{\"agent\":\"planner\",\"input\":{}}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyErr drainErr = assertInstanceOf(BridgeActor.BridgeReplyErr.class, afterDrain);
        assertTrue(drainErr.detail().contains("merak.draining"));
      } finally {
        sys.terminate();
      }
    }
  }

  @Test
  void graphComponentConcurrentSameRunIdExecutesOnceAndStatusQueryWorks() throws Exception {
    AtomicInteger runCounter = new AtomicInteger(0);
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      ActorAgentGraph g = ActorAgentGraph.builder()
          .node("slow", List.of(), () -> ctx -> {
            runCounter.incrementAndGet();
            Thread.sleep(50);
            ctx.setOutput("v", 77);
          })
          .build();
      holder.registerGraph("concurrent-g", g);

      MerakGraphComponent spi = new MerakGraphComponent(holder);
      ComponentContext ctx = new ComponentContext("/user/merak-graph", "1", Option.empty(), Option.empty());
      ActorSystem<Object> sys = ActorSystem.create(spi.behavior(ctx), "merak-concurrent-runid-test");
      try {
        byte[] payload = "{\"graph\":\"concurrent-g\",\"runId\":\"same-id\",\"inputs\":{}}".getBytes(StandardCharsets.UTF_8);
        List<CompletableFuture<Object>> futures = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
          futures.add(AskPattern.ask(
                  sys,
                  (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(MerakWireCodec.TYPE_GRAPH_RUN, payload, replyTo),
                  Duration.ofSeconds(5),
                  sys.scheduler())
              .toCompletableFuture());
        }
        for (CompletableFuture<Object> f : futures) {
          BridgeActor.BridgeReplyOk ok = assertInstanceOf(BridgeActor.BridgeReplyOk.class, f.get(5, TimeUnit.SECONDS));
          assertEquals(77, MAPPER.readTree(ok.payload()).get("outputs").get("slow").get("v").asInt());
        }
        assertEquals(1, runCounter.get());

        // Status query for completed runId and unknown runId
        Object stOk = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_STATUS,
                    "{\"runId\":\"same-id\"}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals("SUCCEEDED", MAPPER.readTree(assertInstanceOf(BridgeActor.BridgeReplyOk.class, stOk).payload()).get("state").asText());

        Object stMissing = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_STATUS,
                    "{\"runId\":\"missing\"}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(MerakWireCodec.CODE_NOT_FOUND, assertInstanceOf(BridgeActor.BridgeReplyErr.class, stMissing).code());

        // Post-drain rejection
        spi.parrotDrain().get(3, TimeUnit.SECONDS);
        Object postDrain = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(MerakWireCodec.TYPE_GRAPH_RUN, payload, replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(assertInstanceOf(BridgeActor.BridgeReplyErr.class, postDrain).detail().contains("merak.draining"));
      } finally {
        sys.terminate();
      }
    }
  }

  @Test
  void sharedGoldenVectorsValidateAcrossFsmAndMerakCodecs() throws Exception {
    Path vectorsFile = Path.of("examples/parrot-polyglot/golden-vectors.json");
    assertTrue(Files.isRegularFile(vectorsFile), "golden-vectors.json should exist at " + vectorsFile.toAbsolutePath());
    JsonNode root = MAPPER.readTree(Files.readString(vectorsFile, StandardCharsets.UTF_8));

    FsmEngineRegistry fsmReg = new FsmEngineRegistry();
    StateMachineEngine<OrderState, Map<String, Object>> fsmEngine =
        StateMachineBuilder.<OrderState, Map<String, Object>>create("order-flow", OrderState.class)
            .state(OrderState.INIT).initial().end()
            .state(OrderState.PAID).end()
            .state(OrderState.SHIPPED).finalState().end()
            .transition(OrderState.INIT, OrderState.PAID).event("pay").always().end()
            .transition(OrderState.PAID, OrderState.SHIPPED).event("ship").always().end()
            .build();
    fsmReg.registerEnumMachine("order-flow", OrderState.class, fsmEngine);
    fsmEngine.create("ord-001", Map.of());

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.registerGraph("order-pipeline", ActorAgentGraph.builder()
          .node("echo", List.of(), () -> new SchemeTask(
              "echo.ss",
              "(import (rnrs)) (define (execute-node c i) `((amount . ,(cdr (assoc 'amount i)))))",
              holder.schemePool()))
          .build());

      for (JsonNode vec : root.get("vectors")) {
        String name = vec.get("name").asText();
        String typeKey = vec.get("typeKey").asText();
        byte[] bytes = MAPPER.writeValueAsBytes(vec.get("payload"));
        if ("fsm_fire_request".equals(name)) {
          FsmWireCodec.WireReply r = FsmWireCodec.dispatch(fsmReg, java.util.Set.of(), typeKey, bytes);
          assertEquals("PAID", MAPPER.readTree(r.payload()).get("toState").asText());
        } else if ("async_reply_correlation_envelope".equals(name)) {
          FsmWireCodec.WireReply r = FsmWireCodec.dispatch(fsmReg, java.util.Set.of(), typeKey, bytes);
          assertEquals("c-91ab", r.correlationId());
          assertEquals("parrot://erl-gw-1/user/session-mgr", r.replyTo());
          assertEquals("SHIPPED", MAPPER.readTree(r.payload()).get("toState").asText());
        } else if ("graph_run_request".equals(name)) {
          MerakWireCodec.RequestEnvelope env = MerakWireCodec.parseEnvelope(bytes);
          assertEquals("order-pipeline", env.body().get("graph").asText());
          assertEquals("run-20261211-0001", env.body().get("runId").asText());
        }
      }
    }
  }
}
