package merak.parrot;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;
import merak.cluster.api.RemoteTaskEnvelope;
import merak.cluster.api.RemoteTaskResult;
import merak.cluster.api.RemoteTaskTransport;
import merak.scheme.SchemeValueCodec;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;

/**
 * Genuine Parrot Wire 1.0 {@link RemoteTaskTransport} dispatching Merak remote tasks over
 * {@link SchemeParrotPort} (TCP/QUIC Wire 1.0) in either JSON ({@code bin:merak.worker.Invoke#v1})
 * or S-Expression {@code +datum} ({@code bin:merak.worker.Invoke#v1+datum}) format.
 *
 * <p>Strictly obeys the {@code Effect.WRITE} reconciliation contract: any transport, timeout, or
 * decoding error during {@link #reconcile} conservatively returns {@link RemoteTaskResult.Status#UNKNOWN}.
 */
public final class ParrotWireRemoteTaskTransport implements RemoteTaskTransport {
  public static final String TYPE_WORKER_INVOKE = "bin:merak.worker.Invoke#v1";
  public static final String TYPE_WORKER_RECONCILE = "bin:merak.worker.Reconcile#v1";

  private final SchemeParrotPort port;
  private final String workerPath;
  private final boolean useDatum;
  private final Duration defaultTimeout;

  public ParrotWireRemoteTaskTransport(
      SchemeParrotPort port, String workerPath, boolean useDatum, Duration defaultTimeout) {
    this.port = Objects.requireNonNull(port, "port");
    this.workerPath = Objects.requireNonNull(workerPath, "workerPath");
    this.useDatum = useDatum;
    this.defaultTimeout = defaultTimeout == null ? Duration.ofSeconds(15) : defaultTimeout;
  }

  @Override
  public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
    Objects.requireNonNull(envelope, "envelope");
    String typeKey = useDatum ? TYPE_WORKER_INVOKE + MerakWireCodec.DATUM_SUFFIX : TYPE_WORKER_INVOKE;
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("operationKey", envelope.getOperationKey());
    body.put("runId", envelope.getRunId());
    body.put("fencingGeneration", envelope.getFencingGeneration());
    body.put("workerPool", envelope.getWorkerPool());
    body.put("taskType", envelope.getTaskType());
    body.put("taskVersion", envelope.getTaskVersion());
    body.put("effect", envelope.getEffect().name());
    body.put("deadlineEpochMs", envelope.getDeadlineEpochMs());
    body.put("arguments", envelope.getArguments());
    if (envelope.getTraceParent() != null) {
      body.put("traceParent", envelope.getTraceParent());
    }
    byte[] encoded = encode(typeKey, body);
    Duration timeout = computeTimeout(envelope.getDeadlineEpochMs());
    return port.ask(
            workerPath, new SchemeMessage(typeKey, encoded, Optional.empty()), timeout, Optional.empty())
        .handle(
            (reply, err) -> {
              if (err != null || reply == null) {
                return RemoteTaskResult.unknown(
                    envelope.getOperationKey(),
                    "Parrot Wire dispatch failed: " + (err == null ? "null reply" : err.getMessage()));
              }
              return decodeResult(envelope.getOperationKey(), reply.typeKey(), reply.payload());
            });
  }

  @Override
  public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
    String typeKey =
        useDatum ? TYPE_WORKER_RECONCILE + MerakWireCodec.DATUM_SUFFIX : TYPE_WORKER_RECONCILE;
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("workerPool", workerPool);
    body.put("operationKey", operationKey);
    byte[] encoded = encode(typeKey, body);
    return port.ask(
            workerPath,
            new SchemeMessage(typeKey, encoded, Optional.empty()),
            defaultTimeout,
            Optional.empty())
        .handle(
            (reply, err) -> {
              if (err != null || reply == null) {
                // Fail-closed: unreachable Parrot Wire peer MUST return UNKNOWN, never NOT_STARTED!
                return RemoteTaskResult.unknown(
                    operationKey,
                    "Parrot Wire reconcile unreachable: "
                        + (err == null ? "null reply" : err.getMessage()));
              }
              return decodeResult(operationKey, reply.typeKey(), reply.payload());
            });
  }

  private Duration computeTimeout(long deadlineEpochMs) {
    if (deadlineEpochMs <= 0L) return defaultTimeout;
    long rem = deadlineEpochMs - System.currentTimeMillis();
    if (rem <= 0L) return Duration.ofMillis(1);
    return Duration.ofMillis(Math.min(defaultTimeout.toMillis(), rem));
  }

  private static byte[] encode(String typeKey, Map<String, Object> body) {
    if (MerakWireCodec.isDatumTypeKey(typeKey)) {
      return Printer.render(SchemeValueCodec.toScheme(body), false).getBytes(StandardCharsets.UTF_8);
    }
    return MerakWireCodec.encodeJson(body);
  }

  @SuppressWarnings("unchecked")
  private static RemoteTaskResult decodeResult(String operationKey, String typeKey, byte[] payload) {
    try {
      Map<String, Object> map;
      if (MerakWireCodec.isDatumTypeKey(typeKey)) {
        Value v =
            Reader.readDatum(
                "worker-reply.sexp",
                new String(payload, StandardCharsets.UTF_8),
                EngineSecurityPolicy.dataOnly().resourceLimits());
        map = SchemeValueCodec.toMap(v);
      } else {
        map = MerakWireCodec.MAPPER.readValue(payload, LinkedHashMap.class);
      }
      String status = String.valueOf(map.getOrDefault("status", "UNKNOWN"));
      String workerId = String.valueOf(map.getOrDefault("workerId", "parrot-wire-worker"));
      String errMsg = map.get("error") == null ? null : String.valueOf(map.get("error"));
      Map<String, Object> outMap =
          map.get("output") instanceof Map<?, ?> m ? stripNulls(m) : Map.of();
      return switch (status.toUpperCase(Locale.ROOT)) {
        case "COMPLETED" -> RemoteTaskResult.completed(operationKey, workerId, outMap);
        case "NOT_STARTED" -> RemoteTaskResult.notStarted(operationKey);
        case "IN_PROGRESS" -> RemoteTaskResult.inProgress(operationKey, workerId);
        case "FENCED_REJECTED", "FAILED" -> RemoteTaskResult.failed(
            operationKey, workerId, errMsg == null ? "failed" : errMsg);
        default -> RemoteTaskResult.unknown(operationKey, errMsg == null ? "unknown status: " + status : errMsg);
      };
    } catch (Exception err) {
      return RemoteTaskResult.unknown(
          operationKey, "Malformed Parrot Wire worker reply: " + err.getMessage());
    }
  }

  private static Map<String, Object> stripNulls(Map<?, ?> raw) {
    Map<String, Object> out = new LinkedHashMap<>();
    raw.forEach(
        (k, v) -> {
          if (k != null && v != null) out.put(String.valueOf(k), v);
        });
    return out;
  }
}
