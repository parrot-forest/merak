package merak.parrot;

import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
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
 * <p>Wave 5 hardening:
 * <ul>
 *   <li>Atomic {@code runId} deduplication placeholder eliminating duplicate concurrent launches;</li>
 *   <li>Bounded LRU run-cache eviction preventing unbounded memory growth;</li>
 *   <li>Accurate terminal status reporting ({@code SUCCEEDED}/{@code FAILED}/{@code CANCELLED}/
 *       {@code TIMED_OUT}) in {@code bin:merak.graph.Status#v1};</li>
 *   <li>Full {@code +datum} async reply &amp; error envelopes on {@code BridgeDeliver}/{@code BridgeTell}.</li>
 * </ul>
 */
public final class MerakGraphComponent implements ComponentSpi {
  private static final int MAX_RUN_CACHE = 4096;

  private record CachedRun(CompletableFuture<RunOutcome> future) {}

  private record RunOutcome(String status, byte[] jsonBytes) {}

  private final MerakRuntimeHolder holder;
  private final Object cacheLock = new Object();
  private final Map<String, CachedRun> runResults =
      new LinkedHashMap<>(128, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, CachedRun> eldest) {
          return size() > MAX_RUN_CACHE && eldest.getValue().future().isDone();
        }
      };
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
    Optional<Set<String>> allowedGraphs =
        MerakWireCodec.parseOptionalAllowList(ctx.configJava().orElse(null), "allowedGraphs");
    Optional<SchemeParrotPort> outbound = ctx.outboundPortJava();

    return Behaviors.setup(
        actorContext ->
            Behaviors.receiveMessage(
                msg -> {
                  if (msg instanceof BridgeActor.BridgeAsk ask) {
                    handleMessage(allowedGraphs, ask.typeKey(), ask.payload())
                        .whenComplete(
                            (reply, err) -> {
                              if (err == null) {
                                ask.replyTo()
                                    .tell(
                                        new BridgeActor.BridgeReplyOk(
                                            reply.typeKey(), reply.payload()));
                              } else {
                                MerakWireCodec.WireError wire = MerakWireCodec.mapThrowable(err);
                                ask.replyTo()
                                    .tell(
                                        new BridgeActor.BridgeReplyErr(
                                            wire.code(), wire.detailJson()));
                              }
                            });
                  } else if (msg instanceof BridgeActor.BridgeDeliver deliver) {
                    Optional<TraceParent> trace = toSchemeTrace(deliver.traceParent());
                    handleMessage(allowedGraphs, deliver.typeKey(), deliver.payload())
                        .whenComplete(
                            (reply, err) -> {
                              if (err == null) {
                                maybeSendAsyncReply(outbound, reply, trace);
                                deliver.replyTo().tell(BridgeActor.BridgeCompleted$.MODULE$);
                              } else {
                                MerakWireCodec.WireError wire = MerakWireCodec.mapThrowable(err);
                                deliver
                                    .replyTo()
                                    .tell(
                                        new BridgeActor.BridgeReplyErr(
                                            wire.code(), wire.detailJson()));
                              }
                            });
                  } else if (msg instanceof BridgeActor.BridgeTell tell) {
                    Optional<TraceParent> trace = toSchemeTrace(tell.traceParent());
                    handleMessage(allowedGraphs, tell.typeKey(), tell.payload())
                        .whenComplete(
                            (reply, err) -> {
                              if (err == null) {
                                maybeSendAsyncReply(outbound, reply, trace);
                              } else if (outbound.isPresent()) {
                                MerakWireCodec.peekAsyncMeta(tell.typeKey(), tell.payload())
                                    .ifPresent(
                                        meta -> {
                                          MerakWireCodec.WireError wire =
                                              MerakWireCodec.mapThrowable(err);
                                          byte[] wrappedErr =
                                              MerakWireCodec.wrapAsyncError(
                                                  meta.correlationId(), wire, meta.isDatum());
                                          String replyType =
                                              meta.isDatum()
                                                  ? MerakWireCodec.TYPE_REPLY
                                                      + MerakWireCodec.DATUM_SUFFIX
                                                  : MerakWireCodec.TYPE_REPLY;
                                          outbound
                                              .get()
                                              .tell(
                                                  meta.replyTo(),
                                                  new SchemeMessage(replyType, wrappedErr, trace),
                                                  trace);
                                        });
                              }
                            });
                  }
                  return Behaviors.same();
                }));
  }

  private record Reply(String typeKey, byte[] payload, String correlationId, String replyTo) {}

  private CompletableFuture<Reply> handleMessage(
      Optional<Set<String>> allowedGraphs, String typeKey, byte[] payload) {
    synchronized (drainLock) {
      if (draining) {
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_INTERNAL,
                "merak.draining",
                true,
                "MerakGraphComponent is draining"));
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
        future =
            future.thenApply(
                r ->
                    new Reply(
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

  private CompletableFuture<Reply> handleRun(
      Optional<Set<String>> allowedGraphs, MerakWireCodec.RequestEnvelope env) {
    String graphName = MerakWireCodec.requireText(env.body(), "graph");
    if (allowedGraphs.isPresent() && !allowedGraphs.get().contains(graphName)) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_FORBIDDEN,
              "merak.forbidden",
              false,
              "Graph not permitted: " + graphName));
    }
    ActorAgentGraph graph =
        holder
            .findGraph(graphName)
            .orElseThrow(
                () ->
                    new MerakWireCodec.WireError(
                        MerakWireCodec.CODE_NOT_FOUND,
                        "merak.graph.not-found",
                        false,
                        "Unknown graph: " + graphName));
    String runId = MerakWireCodec.textOrNull(env.body(), "runId");
    Map<String, Object> inputs = MerakWireCodec.toMap(env.body().get("inputs"));
    long timeoutMs =
        env.body().hasNonNull("timeoutMs") ? env.body().get("timeoutMs").asLong() : 10_000L;

    CompletableFuture<RunOutcome> outcomeFuture;
    boolean shouldLaunch;
    if (runId != null) {
      synchronized (cacheLock) {
        CachedRun existing = runResults.get(runId);
        if (existing != null) {
          outcomeFuture = existing.future();
          shouldLaunch = false;
        } else {
          outcomeFuture = new CompletableFuture<>();
          runResults.put(runId, new CachedRun(outcomeFuture));
          shouldLaunch = true;
        }
      }
    } else {
      outcomeFuture = new CompletableFuture<>();
      shouldLaunch = true;
    }

    if (shouldLaunch) {
      try {
        holder
            .runGraph(graphName, graph, inputs, Duration.ofMillis(Math.max(1L, timeoutMs)))
            .whenComplete(
                (res, err) -> {
                  if (err != null) {
                    outcomeFuture.completeExceptionally(err);
                  } else {
                    try {
                      byte[] bytes = MerakWireCodec.encodeGraphResult(runId, res);
                      outcomeFuture.complete(new RunOutcome(res.status().name(), bytes));
                    } catch (Throwable encodeErr) {
                      outcomeFuture.completeExceptionally(encodeErr);
                    }
                  }
                });
      } catch (Throwable submitErr) {
        outcomeFuture.completeExceptionally(submitErr);
      }
    }

    return outcomeFuture.thenApply(
        outcome ->
            new Reply(
                MerakWireCodec.TYPE_GRAPH_RUN_RESULT,
                outcome.jsonBytes(),
                env.correlationId(),
                env.replyTo()));
  }

  private CompletableFuture<Reply> handleStatus(MerakWireCodec.RequestEnvelope env) {
    String runId = MerakWireCodec.requireText(env.body(), "runId");
    CachedRun existing;
    synchronized (cacheLock) {
      existing = runResults.get(runId);
    }
    if (existing == null) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_NOT_FOUND, "merak.run.not-found", false, "Unknown runId: " + runId));
    }
    CompletableFuture<RunOutcome> fut = existing.future();
    String state;
    if (!fut.isDone()) {
      state = "RUNNING";
    } else if (fut.isCompletedExceptionally()) {
      state = "FAILED";
    } else {
      RunOutcome outcome = fut.getNow(null);
      state = outcome == null ? "COMPLETED" : outcome.status();
    }
    byte[] bytes = MerakWireCodec.encodeJson(Map.of("runId", runId, "state", state));
    return CompletableFuture.completedFuture(
        new Reply(MerakWireCodec.TYPE_GRAPH_RUN_STATUS, bytes, env.correlationId(), env.replyTo()));
  }

  private static void maybeSendAsyncReply(
      Optional<SchemeParrotPort> outbound, Reply reply, Optional<TraceParent> trace) {
    if (reply.replyTo() != null && reply.correlationId() != null && outbound.isPresent()) {
      boolean isDatum = MerakWireCodec.isDatumTypeKey(reply.typeKey());
      byte[] wrapped =
          MerakWireCodec.wrapAsyncReply(reply.correlationId(), reply.typeKey(), reply.payload());
      String replyType =
          isDatum ? MerakWireCodec.TYPE_REPLY + MerakWireCodec.DATUM_SUFFIX : MerakWireCodec.TYPE_REPLY;
      outbound.get().tell(reply.replyTo(), new SchemeMessage(replyType, wrapped, trace), trace);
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
