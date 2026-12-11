package merak.parrot;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import merak.graph.ActorAgentGraph;
import merak.scheme.MerakRuntimeHolder;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.CausalTrace;
import parrot.protocol.jvm.ComponentContext;
import parrot.protocol.jvm.ComponentSpi;

/**
 * Parrot JVM {@link ComponentSpi} exposing Merak task graphs at {@code /user/merak-graph}.
 *
 * <p>Supports {@code bin:merak.graph.Run#v1}, {@code bin:merak.graph.Status#v1}, {@code runId}
 * idempotent deduplication, {@code allowedGraphs} whitelisting, {@code parrotDrain()}, and the
 * {@code replyTo} + {@code correlationId} async reply pattern for Erlang/Python callers.
 */
public final class MerakGraphComponent implements ComponentSpi {
  private static final int MAX_RUN_CACHE = 4096;

  private final MerakRuntimeHolder holder;
  private final ConcurrentHashMap<String, CompletableFuture<byte[]>> runResults = new ConcurrentHashMap<>();
  private final AtomicInteger inFlight = new AtomicInteger(0);
  private final Object drainLock = new Object();
  private volatile boolean draining = false;
  private CompletableFuture<Void> drainFuture;

  public MerakGraphComponent() {
    this(MerakRuntimeHolder.shared());
  }

  public MerakGraphComponent(MerakRuntimeHolder holder) {
    this.holder = holder;
  }

  @Override
  public Behavior<Object> behavior(ComponentContext ctx) {
    Set<String> allowedGraphs = MerakWireCodec.parseAllowList(ctx.configJava().orElse(null), "allowedGraphs");
    Optional<SchemeParrotPort> outbound = ctx.outboundPortJava();

    return Behaviors.setup(actorContext -> Behaviors.receiveMessage(msg -> {
      if (msg instanceof BridgeActor.BridgeAsk ask) {
        handleMessage(allowedGraphs, ask.typeKey(), ask.payload())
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
        handleMessage(allowedGraphs, deliver.typeKey(), deliver.payload())
            .whenComplete((reply, err) -> {
              if (err == null) {
                maybeSendAsyncReply(outbound, reply, trace);
                deliver.replyTo().tell(BridgeActor.BridgeCompleted$.MODULE$);
              } else {
                MerakWireCodec.WireError wire = MerakWireCodec.mapThrowable(err);
                deliver.replyTo().tell(new BridgeActor.BridgeReplyErr(wire.code(), wire.detailJson()));
              }
            });
      } else if (msg instanceof BridgeActor.BridgeTell tell) {
        Optional<TraceParent> trace = toSchemeTrace(tell.traceParent());
        handleMessage(allowedGraphs, tell.typeKey(), tell.payload())
            .whenComplete((reply, err) -> {
              if (err == null) maybeSendAsyncReply(outbound, reply, trace);
            });
      }
      return Behaviors.same();
    }));
  }

  private record Reply(String typeKey, byte[] payload, String correlationId, String replyTo) {}

  private CompletableFuture<Reply> handleMessage(Set<String> allowedGraphs, String typeKey, byte[] payload) {
    synchronized (drainLock) {
      if (draining) {
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_INTERNAL, "merak.draining", true, "MerakGraphComponent is draining"));
      }
      inFlight.incrementAndGet();
    }
    try {
      boolean isDatum = MerakWireCodec.isDatumTypeKey(typeKey);
      String baseType = MerakWireCodec.stripDatumSuffix(typeKey);
      MerakWireCodec.RequestEnvelope env = MerakWireCodec.parseEnvelope(isDatum, payload);
      CompletableFuture<Reply> future =
          switch (baseType) {
            case MerakWireCodec.TYPE_GRAPH_RUN -> handleRun(allowedGraphs, env);
            case MerakWireCodec.TYPE_GRAPH_STATUS -> handleStatus(env);
            default -> CompletableFuture.failedFuture(
                new MerakWireCodec.WireError(
                    MerakWireCodec.CODE_BAD_REQUEST,
                    "merak.bad-request",
                    false,
                    "Unsupported MerakGraph typeKey: " + typeKey));
          };
      if (isDatum) {
        future = future.thenApply(r -> new Reply(
            r.typeKey() + MerakWireCodec.DATUM_SUFFIX,
            MerakWireCodec.encodeJsonAsDatum(r.payload()),
            r.correlationId(),
            r.replyTo()));
      }
      return future.whenComplete((ok, err) -> onComplete());
    } catch (Throwable err) {
      onComplete();
      return CompletableFuture.failedFuture(err);
    }
  }

  private CompletableFuture<Reply> handleRun(Set<String> allowedGraphs, MerakWireCodec.RequestEnvelope env) {
    String graphName = MerakWireCodec.requireText(env.body(), "graph");
    if (!allowedGraphs.isEmpty() && !allowedGraphs.contains(graphName)) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_FORBIDDEN, "merak.forbidden", false, "Graph not permitted: " + graphName));
    }
    ActorAgentGraph graph =
        holder
            .findGraph(graphName)
            .orElseThrow(() -> new MerakWireCodec.WireError(
                MerakWireCodec.CODE_NOT_FOUND, "merak.graph.not-found", false, "Unknown graph: " + graphName));
    String runId = MerakWireCodec.textOrNull(env.body(), "runId");
    Map<String, Object> inputs = MerakWireCodec.toMap(env.body().get("inputs"));
    long timeoutMs = env.body().hasNonNull("timeoutMs") ? env.body().get("timeoutMs").asLong() : 10_000L;

    if (runId != null) {
      CompletableFuture<byte[]> existing = runResults.get(runId);
      if (existing != null) {
        return existing.thenApply(bytes -> new Reply(
            MerakWireCodec.TYPE_GRAPH_RUN_RESULT, bytes, env.correlationId(), env.replyTo()));
      }
    }

    CompletableFuture<byte[]> runFuture =
        holder
            .runGraph(graphName, graph, inputs, Duration.ofMillis(Math.max(1L, timeoutMs)))
            .toCompletableFuture()
            .thenApply(res -> MerakWireCodec.encodeGraphResult(runId, res));

    if (runId != null && runResults.size() < MAX_RUN_CACHE) {
      CompletableFuture<byte[]> raced = runResults.putIfAbsent(runId, runFuture);
      if (raced != null) runFuture = raced;
    }
    return runFuture.thenApply(bytes -> new Reply(
        MerakWireCodec.TYPE_GRAPH_RUN_RESULT, bytes, env.correlationId(), env.replyTo()));
  }

  private CompletableFuture<Reply> handleStatus(MerakWireCodec.RequestEnvelope env) {
    String runId = MerakWireCodec.requireText(env.body(), "runId");
    CompletableFuture<byte[]> existing = runResults.get(runId);
    if (existing == null) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_NOT_FOUND, "merak.run.not-found", false, "Unknown runId: " + runId));
    }
    String state = existing.isCompletedExceptionally() ? "FAILED" : (existing.isDone() ? "COMPLETED" : "RUNNING");
    byte[] bytes = MerakWireCodec.encodeJson(Map.of("runId", runId, "state", state));
    return CompletableFuture.completedFuture(
        new Reply(MerakWireCodec.TYPE_GRAPH_RUN_STATUS, bytes, env.correlationId(), env.replyTo()));
  }

  private static void maybeSendAsyncReply(
      Optional<SchemeParrotPort> outbound, Reply reply, Optional<TraceParent> trace) {
    if (reply.replyTo() != null && reply.correlationId() != null && outbound.isPresent()) {
      byte[] wrapped = MerakWireCodec.wrapAsyncReply(reply.correlationId(), reply.typeKey(), reply.payload());
      outbound.get().tell(reply.replyTo(), new SchemeMessage(MerakWireCodec.TYPE_REPLY, wrapped, trace), trace);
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
