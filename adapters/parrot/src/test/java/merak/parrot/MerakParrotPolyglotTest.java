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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import merak.agent.ToolCall;
import merak.agent.ToolClient;
import merak.api.Values;
import merak.fsm.core.StateMachineBuilder;
import merak.fsm.core.StateMachineEngine;
import merak.fsm.parrot.FsmWireCodec;
import merak.fsm.scheme.FsmEngineRegistry;
import merak.fsm.scheme.MerakFsmSchemeLibrary;
import merak.fsm.scheme.SchemeFsmRuntime;
import merak.fsm.scheme.SchemeScriptRegistry;
import merak.graph.ActorAgentGraph;
import merak.graph.TaskReference;
import merak.scheme.MerakJsonLibrary;
import merak.scheme.MerakRuntimeHolder;
import merak.scheme.MerakSchemeLibrary;
import merak.scheme.SchemeTask;
import org.junit.jupiter.api.Test;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.actor.launcher.SchemeActorLauncher;
import parrot.lang.scheme.akka.ReceptionEvent;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.ComponentContext;
import scala.Option;

class MerakParrotPolyglotTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  enum OrderState {
    INIT,
    PROCESSING,
    DONE
  }

  @Test
  void graphAndAgentComponentsSupportRunIdDedupAsyncReplyAndDrain() throws Exception {
    AtomicInteger executions = new AtomicInteger(0);
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      ActorAgentGraph graph = ActorAgentGraph.builder()
          .node("step1", List.of(), () -> new SchemeTask(
              "step1.ss",
              "(import (rnrs))\n"
                  + "(define (execute-node ctx inputs)\n"
                  + "  `((doubled . ,(* 2 (cdr (assoc 'amount inputs))))))\n",
              holder.schemePool()))
          .node("step2", List.of("step1"), () -> ctx -> {
            executions.incrementAndGet();
            long d = ((Number) ctx.input("step1").get("doubled").orElse(0L)).longValue();
            ctx.setOutput("final", d + 5);
          })
          .build();
      holder.registerGraph("order-pipeline", graph);
      holder.registerAgent("quote-agent", in ->
          CompletableFuture.completedFuture(Map.of("quote", "Q-" + in.get("sku"))));

      AtomicReference<String> asyncTarget = new AtomicReference<>();
      AtomicReference<SchemeMessage> asyncMsg = new AtomicReference<>();
      CompletableFuture<Void> asyncDone = new CompletableFuture<>();
      SchemeParrotPort fakeOutbound = new SchemeParrotPort() {
        @Override
        public CompletionStage<SchemeMessage> ask(
            String path, SchemeMessage message, Duration timeout, Optional<TraceParent> trace) {
          return CompletableFuture.completedFuture(
              new SchemeMessage("bin:merak.risk.Score#v1", "{\"score\":23}".getBytes(StandardCharsets.UTF_8)));
        }

        @Override
        public CompletionStage<Void> tell(
            String path, SchemeMessage message, Optional<TraceParent> trace) {
          asyncTarget.set(path);
          asyncMsg.set(message);
          asyncDone.complete(null);
          return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> deliver(
            String path, SchemeMessage message, Duration timeout, Optional<TraceParent> trace) {
          return tell(path, message, trace);
        }

        @Override
        public Flow.Publisher<ReceptionEvent> subscribe(String key) {
          return sub -> {};
        }

        @Override
        public void close() {}
      };

      // Verify ParrotOutboundTools bridging Python/Erlang component into Merak ToolClient
      ToolClient pyRiskTool = ParrotOutboundTools.forPath(
          fakeOutbound, "parrot://py-gw-1/user/risk-scorer", "bin:merak.risk.Assess#v1", Duration.ofSeconds(3));
      Values riskOut = pyRiskTool
          .invoke(new ToolCall("c-1", new TaskReference("py.risk", "1"), Values.of("amount", 100)), null)
          .toCompletableFuture().get(3, TimeUnit.SECONDS);
      assertEquals(23, ((Number) riskOut.get("score").orElseThrow()).intValue());

      MerakGraphComponent graphSpi = new MerakGraphComponent(holder);
      byte[] cfg = "{\"allowedGraphs\":[\"order-pipeline\"]}".getBytes(StandardCharsets.UTF_8);
      ComponentContext ctx = new ComponentContext("/user/merak-graph", "1.0.0", Option.apply(cfg), Option.apply(fakeOutbound));

      ActorSystem<Object> sys = ActorSystem.create(graphSpi.behavior(ctx), "merak-graph-component-test");
      try {
        String reqJson = "{\"graph\":\"order-pipeline\",\"runId\":\"run-1\",\"inputs\":{\"amount\":50}}";
        Object r1 = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_RUN, reqJson.getBytes(StandardCharsets.UTF_8), replyTo),
                Duration.ofSeconds(5),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyOk ok1 = assertInstanceOf(BridgeActor.BridgeReplyOk.class, r1);
        assertEquals(MerakWireCodec.TYPE_GRAPH_RUN_RESULT, ok1.typeKey());
        assertEquals(105, MAPPER.readTree(ok1.payload()).get("outputs").get("step2").get("final").asInt());
        assertEquals(1, executions.get());

        // Duplicate runId returns cached result without re-executing
        Object rDup = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_RUN, reqJson.getBytes(StandardCharsets.UTF_8), replyTo),
                Duration.ofSeconds(5),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertInstanceOf(BridgeActor.BridgeReplyOk.class, rDup);
        assertEquals(1, executions.get());

        // BridgeDeliver with replyTo + correlationId for Erlang/Python async correlation
        String deliverJson = ""
            + "{\"correlationId\":\"c-py-7\",\"replyTo\":\"parrot://py-gw-1/user/caller\","
            + "\"request\":{\"graph\":\"order-pipeline\",\"runId\":\"run-2\",\"inputs\":{\"amount\":10}}}";
        Object delivered = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeDeliver(
                    MerakWireCodec.TYPE_GRAPH_RUN, deliverJson.getBytes(StandardCharsets.UTF_8), replyTo, Option.empty()),
                Duration.ofSeconds(5),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(BridgeActor.BridgeCompleted$.MODULE$, delivered);
        asyncDone.get(3, TimeUnit.SECONDS);
        assertEquals("parrot://py-gw-1/user/caller", asyncTarget.get());
        JsonNode wrapped = MAPPER.readTree(asyncMsg.get().payload());
        assertEquals("c-py-7", wrapped.get("correlationId").asText());
        assertEquals(25, wrapped.get("body").get("outputs").get("step2").get("final").asInt());

        // Whitelist rejection
        Object forbidden = AskPattern.ask(
                sys,
                (ActorRef<Object> replyTo) -> new BridgeActor.BridgeAsk(
                    MerakWireCodec.TYPE_GRAPH_RUN,
                    "{\"graph\":\"secret-graph\",\"inputs\":{}}".getBytes(StandardCharsets.UTF_8),
                    replyTo),
                Duration.ofSeconds(3),
                sys.scheduler())
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyErr err = assertInstanceOf(BridgeActor.BridgeReplyErr.class, forbidden);
        assertEquals(MerakWireCodec.CODE_FORBIDDEN, err.code());
        assertEquals("merak.forbidden", MAPPER.readTree(err.detail()).get("error").asText());

        graphSpi.parrotDrain().get(3, TimeUnit.SECONDS);
      } finally {
        sys.terminate();
      }
    }
  }

  @Test
  void schemeActorCombinesParrotActorMerakFsmAndJsonInSingleJvmWithSharedModeAState() throws Exception {
    FsmEngineRegistry fsmRegistry = new FsmEngineRegistry();
    StateMachineEngine<OrderState, Map<String, Object>> fsmEngine =
        StateMachineBuilder.<OrderState, Map<String, Object>>create("order-flow", OrderState.class)
            .state(OrderState.INIT).initial().end()
            .state(OrderState.PROCESSING).end()
            .state(OrderState.DONE).finalState().end()
            .transition(OrderState.INIT, OrderState.PROCESSING).event("submit").always().end()
            .transition(OrderState.PROCESSING, OrderState.DONE).event("fulfilled").always().end()
            .build();
    fsmRegistry.registerEnumMachine("order-flow", OrderState.class, fsmEngine);
    fsmEngine.create("ord-99", Map.of("amount", 100));

    try (MerakRuntimeHolder merakHolder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime()) {
      ActorAgentGraph fulfilGraph = ActorAgentGraph.builder()
          .node("price", List.of(), () -> new SchemeTask(
              "price.ss",
              "(import (rnrs))\n"
                  + "(define (execute-node ctx inputs)\n"
                  + "  `((final-total . ,(- (cdr (assoc 'amount inputs)) 15))))\n",
              merakHolder.schemePool()))
          .build();
      merakHolder.registerGraph("fulfil-order", fulfilGraph);

      NativeLibrary merakLib = MerakSchemeLibrary.create(merakHolder);
      NativeLibrary fsmLib = MerakFsmSchemeLibrary.create(fsmRegistry, new SchemeScriptRegistry(), fsmRuntime);

      // Mode B Scheme Actor importing ALL FOUR libraries: (parrot actor), (merak), (merak fsm), (merak json)!
      String orchestratorSource = ""
          + "(import (rnrs) (parrot actor) (merak) (merak fsm) (merak json))\n"
          + "(define (handle-message msg)\n"
          + "  (let* ((req (json->scheme (utf8->string (message-payload msg))))\n"
          + "         (oid (cdr (assoc \"orderId\" req)))\n"
          + "         (amt (cdr (assoc \"amount\" req)))\n"
          + "         (fsm (fsm-lookup \"order-flow\"))\n"
          + "         (t1  (fsm-fire fsm oid \"e-submit\" \"submit\" '()))\n"
          + "         (g   (merak-graph-lookup \"fulfil-order\"))\n"
          + "         (gr  (merak-graph-run g `((amount . ,amt)) 5000))\n"
          + "         (tot (cdr (assoc 'final-total (cdr (assoc 'price (cdr (assoc 'outputs gr)))))))\n"
          + "         (t2  (fsm-fire fsm oid \"e-done\" \"fulfilled\" '())))\n"
          + "    (message \"bin:merak.order.Done#v1\"\n"
          + "      (string->utf8\n"
          + "        (scheme->json\n"
          + "          `((orderId . ,oid)\n"
          + "            (state . ,(cdr (assoc 'to-state t2)))\n"
          + "            (finalTotal . ,tot)))))))\n";

      try (SchemeActorLauncher.LaunchedSystem launched = SchemeActorLauncher.builder()
          .systemName("polyglot-orchestrator-test")
          .rootActorName("orchestrator")
          .nativeLibraries(List.of(merakLib, fsmLib, MerakJsonLibrary.SHARED))
          .entrySource("order_orchestrator.ss", orchestratorSource)
          .start()) {
        SchemeMessage reply = launched.askRoot(
                new SchemeMessage(
                    "bin:merak.order.Submit#v1",
                    "{\"orderId\":\"ord-99\",\"amount\":100}".getBytes(StandardCharsets.UTF_8)),
                Duration.ofSeconds(5))
            .toCompletableFuture()
            .get(8, TimeUnit.SECONDS);

        JsonNode replyJson = MAPPER.readTree(reply.payload());
        assertEquals("ord-99", replyJson.get("orderId").asText());
        assertEquals("DONE", replyJson.get("state").asText());
        assertEquals(85, replyJson.get("finalTotal").asInt());

        // Mode A Wire codec sees the exact same DONE state & updated version in FsmEngineRegistry!
        FsmWireCodec.WireReply modeAGet = FsmWireCodec.dispatch(
            fsmRegistry,
            java.util.Set.of("order-flow"),
            FsmWireCodec.TYPE_GET,
            "{\"machineId\":\"order-flow\",\"instanceId\":\"ord-99\"}".getBytes(StandardCharsets.UTF_8));
        JsonNode snap = MAPPER.readTree(modeAGet.payload());
        assertEquals("DONE", snap.get("state").asText());
        assertTrue(snap.get("version").asLong() >= 2L);
      }
    }
  }
}
