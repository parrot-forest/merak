package merak.parrot;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import merak.scheme.MerakRuntimeHolder;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.CausalTrace;
import parrot.protocol.jvm.ComponentContext;
import parrot.protocol.jvm.ComponentSpi;

/**
 * Parrot JVM {@link ComponentSpi} exposing Merak Agents at {@code /user/merak-agent}.
 */
public final class MerakAgentComponent implements ComponentSpi {
  private final MerakRuntimeHolder holder;
  private final AtomicInteger inFlight = new AtomicInteger(0);
  private final Object drainLock = new Object();
  private volatile boolean draining = false;
  private CompletableFuture<Void> drainFuture;

  public MerakAgentComponent() {
    this(MerakRuntimeHolder.shared());
  }

  public MerakAgentComponent(MerakRuntimeHolder holder) {
    this.holder = holder;
  }

  @Override
  public Behavior<Object> behavior(ComponentContext ctx) {
    Optional<Set<String>> allowedAgents =
        MerakWireCodec.parseOptionalAllowList(ctx.configJava().orElse(null), "allowedAgents");
    Optional<SchemeParrotPort> outbound = ctx.outboundPortJava();

    return Behaviors.setup(actorContext -> Behaviors.receiveMessage(msg -> {
      if (msg instanceof BridgeActor.BridgeAsk ask) {
        handleInvoke(allowedAgents, ask.typeKey(), ask.payload())
            .whenComplete((reply, err) -> {
              if (err == null) {
                ask.replyTo().tell(new BridgeActor.BridgeReplyOk(reply.typeKey(), reply.payload()));
              } else {
                MerakWireCodec.WireError wire = MerakWireCodec.mapThrowable(err);
                ask.replyTo().tell(new BridgeActor.BridgeReplyErr(wire.code(), wire.detailJson()));
              }
            });
      } else if (msg instanceof BridgeActor.BridgeDeliver deliver) {
        Optional<TraceParent> trace = toSchemeTrace(deliver.traceParent());
        handleInvoke(allowedAgents, deliver.typeKey(), deliver.payload())
            .whenComplete((reply, err) -> {
              if (err == null) {
                if (reply.replyTo() != null && reply.correlationId() != null && outbound.isPresent()) {
                  byte[] wrapped = MerakWireCodec.wrapAsyncReply(
                      reply.correlationId(), reply.typeKey(), reply.payload());
                  outbound.get().tell(
                      reply.replyTo(), new SchemeMessage(MerakWireCodec.TYPE_REPLY, wrapped, trace), trace);
                }
                deliver.replyTo().tell(BridgeActor.BridgeCompleted$.MODULE$);
              } else {
                MerakWireCodec.WireError wire = MerakWireCodec.mapThrowable(err);
                deliver.replyTo().tell(new BridgeActor.BridgeReplyErr(wire.code(), wire.detailJson()));
              }
            });
      }
      return Behaviors.same();
    }));
  }

  private record Reply(String typeKey, byte[] payload, String correlationId, String replyTo) {}

  private CompletableFuture<Reply> handleInvoke(
      Optional<Set<String>> allowedAgents, String typeKey, byte[] payload) {
    boolean isDatum = MerakWireCodec.isDatumTypeKey(typeKey);
    String baseType = MerakWireCodec.stripDatumSuffix(typeKey);
    if (!MerakWireCodec.TYPE_AGENT_INVOKE.equals(baseType)) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Unsupported typeKey: " + typeKey));
    }
    synchronized (drainLock) {
      if (draining) {
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_INTERNAL, "merak.draining", true, "MerakAgentComponent is draining"));
      }
      inFlight.incrementAndGet();
    }
    try {
      MerakWireCodec.RequestEnvelope env = MerakWireCodec.parseEnvelope(isDatum, payload);
      String agentName = MerakWireCodec.requireText(env.body(), "agent");
      if (allowedAgents.isPresent() && !allowedAgents.get().contains(agentName)) {
        onComplete();
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_FORBIDDEN, "merak.forbidden", false, "Agent not permitted: " + agentName));
      }
      if (holder.findAgent(agentName).isEmpty()) {
        onComplete();
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_NOT_FOUND, "merak.agent.not-found", false, "Unknown agent: " + agentName));
      }
      Map<String, Object> input = MerakWireCodec.toMap(env.body().get("input"));
      return holder
          .invokeAgent(agentName, input)
          .toCompletableFuture()
          .thenApply(res -> {
            byte[] jsonBytes = MerakWireCodec.encodeJson(res == null ? Map.of() : res);
            if (isDatum) {
              return new Reply(
                  MerakWireCodec.TYPE_AGENT_RESULT + MerakWireCodec.DATUM_SUFFIX,
                  MerakWireCodec.encodeJsonAsDatum(jsonBytes),
                  env.correlationId(),
                  env.replyTo());
            }
            return new Reply(MerakWireCodec.TYPE_AGENT_RESULT, jsonBytes, env.correlationId(), env.replyTo());
          })
          .whenComplete((ok, err) -> onComplete());
    } catch (Throwable err) {
      onComplete();
      return CompletableFuture.failedFuture(err);
    }
  }

  private void onComplete() {
    if (inFlight.decrementAndGet() == 0) {
      CompletableFuture<Void> done;
      synchronized (drainLock) {
        done = draining ? drainFuture : null;
      }
      if (done != null) done.complete(null);
    }
  }

  @Override
  public CompletableFuture<?> parrotDrain() {
    synchronized (drainLock) {
      draining = true;
      if (drainFuture == null) drainFuture = new CompletableFuture<>();
      if (inFlight.get() == 0) drainFuture.complete(null);
      return drainFuture;
    }
  }

  private static Optional<TraceParent> toSchemeTrace(scala.Option<CausalTrace.Parent> opt) {
    if (opt == null || opt.isEmpty()) return Optional.empty();
    CausalTrace.Parent parent = opt.get();
    return Optional.of(new TraceParent(parent.traceId(), parent.spanId()));
  }
}
