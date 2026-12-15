package merak.parrot;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import merak.agent.AgentCallContext;
import merak.agent.AgentOperationResolution;
import merak.agent.ReconcilingToolClient;
import merak.agent.ToolCall;
import merak.agent.ToolClient;
import merak.api.Values;
import merak.graph.TaskReference;
import merak.scheme.SchemeValueCodec;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;

/**
 * Bridges Parrot outbound calls ({@link SchemeParrotPort}) into Merak {@link ToolClient} /
 * {@link ReconcilingToolClient} so Merak Agents can invoke remote Rust, Python (Ray), Erlang
 * (BEAM), or JVM components over Parrot Wire 1.0 (supporting both JSON and {@code +datum}
 * S-Expression envelopes plus {@code operationKey} &amp; {@link TraceParent} propagation).
 */
public final class ParrotOutboundTools {
  private ParrotOutboundTools() {}

  public static ToolClient forPath(
      SchemeParrotPort port, String targetPath, String requestTypeKey, Duration timeout) {
    Objects.requireNonNull(port, "port");
    Objects.requireNonNull(targetPath, "targetPath");
    Objects.requireNonNull(requestTypeKey, "requestTypeKey");
    Objects.requireNonNull(timeout, "timeout");
    return (call, context) -> invokeOutbound(port, targetPath, requestTypeKey, timeout, call, context);
  }

  /**
   * Creates a {@link ReconcilingToolClient} targeting a Parrot Wire 1.0 component that supports
   * idempotent reconciliation at {@code reconcileTypeKey}. Any transport error conservatively returns
   * {@link AgentOperationResolution#unknown()}.
   */
  public static ReconcilingToolClient forPathReconciling(
      SchemeParrotPort port,
      String targetPath,
      String requestTypeKey,
      String reconcileTypeKey,
      TaskReference recoveryRef,
      Duration timeout) {
    Objects.requireNonNull(port, "port");
    Objects.requireNonNull(targetPath, "targetPath");
    Objects.requireNonNull(requestTypeKey, "requestTypeKey");
    Objects.requireNonNull(reconcileTypeKey, "reconcileTypeKey");
    Objects.requireNonNull(recoveryRef, "recoveryRef");
    Objects.requireNonNull(timeout, "timeout");
    return new ReconcilingToolClient() {
      @Override
      public TaskReference recoveryReference() {
        return recoveryRef;
      }

      @Override
      public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
        return invokeOutbound(port, targetPath, requestTypeKey, timeout, call, context);
      }

      @Override
      public CompletionStage<AgentOperationResolution<Values>> reconcile(
          ToolCall call, AgentCallContext context) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("operationKey", context == null ? call.id() : context.operationKey());
        byte[] payload = encodePayload(reconcileTypeKey, body);
        SchemeMessage req = new SchemeMessage(reconcileTypeKey, payload, Optional.empty());
        return port.ask(targetPath, req, timeout, Optional.empty())
            .handle(
                (reply, err) -> {
                  if (err != null || reply == null) {
                    return AgentOperationResolution.unknown();
                  }
                  try {
                    Values decoded = decodeValues(reply.typeKey(), reply.payload());
                    String status = String.valueOf(decoded.get("status").orElse("UNKNOWN"));
                    if ("COMPLETED".equalsIgnoreCase(status)) {
                      Object rawOut = decoded.get("result").orElse(null);
                      Values resVal =
                          rawOut instanceof Map<?, ?> m
                              ? Values.copyOf(stripNulls(m))
                              : decoded;
                      return AgentOperationResolution.completed(resVal);
                    }
                    if ("NOT_STARTED".equalsIgnoreCase(status)) {
                      return AgentOperationResolution.notStarted();
                    }
                    return AgentOperationResolution.unknown();
                  } catch (Exception parseErr) {
                    return AgentOperationResolution.unknown();
                  }
                });
      }
    };
  }

  private static CompletionStage<Values> invokeOutbound(
      SchemeParrotPort port,
      String targetPath,
      String requestTypeKey,
      Duration timeout,
      ToolCall call,
      AgentCallContext context) {
    if (context != null && context.isCancelled()) {
      return CompletableFuture.failedStage(new InterruptedException("Tool call cancelled"));
    }
    Map<String, Object> body = new LinkedHashMap<>(call.arguments().asMap());
    if (context != null && context.operationKey() != null && !body.containsKey("operationKey")) {
      body.put("operationKey", context.operationKey());
    }
    byte[] payload = encodePayload(requestTypeKey, body);
    Optional<TraceParent> trace = deriveTrace(context);
    SchemeMessage req = new SchemeMessage(requestTypeKey, payload, trace);
    return port.ask(targetPath, req, timeout, trace)
        .thenApply(reply -> decodeValues(reply.typeKey(), reply.payload()));
  }

  private static Optional<TraceParent> deriveTrace(AgentCallContext context) {
    if (context == null || context.attempt() == null) return Optional.empty();
    String runHex = context.attempt().node().runId().toString().replace("-", "");
    String attHex = context.attempt().id().toString().replace("-", "").substring(0, 16);
    return Optional.of(new TraceParent(runHex, attHex));
  }

  private static byte[] encodePayload(String typeKey, Map<String, Object> body) {
    if (MerakWireCodec.isDatumTypeKey(typeKey)) {
      return Printer.render(SchemeValueCodec.toScheme(body), false)
          .getBytes(StandardCharsets.UTF_8);
    }
    return MerakWireCodec.encodeJson(body);
  }

  @SuppressWarnings("unchecked")
  private static Values decodeValues(String typeKey, byte[] bytes) {
    try {
      if (MerakWireCodec.isDatumTypeKey(typeKey)) {
        Value datum =
            Reader.readDatum(
                "parrot-reply.sexp",
                new String(bytes, StandardCharsets.UTF_8),
                EngineSecurityPolicy.dataOnly().resourceLimits());
        Map<String, Object> map = SchemeValueCodec.toMap(datum);
        return Values.copyOf(stripNulls(map));
      }
      JsonNode node = MerakWireCodec.MAPPER.readTree(bytes);
      Map<String, Object> raw = MerakWireCodec.MAPPER.convertValue(node, LinkedHashMap.class);
      return Values.copyOf(stripNulls(raw));
    } catch (Exception err) {
      throw new IllegalStateException("Failed to decode Parrot reply (" + typeKey + ")", err);
    }
  }

  private static Map<String, Object> stripNulls(Map<?, ?> raw) {
    Map<String, Object> nonNull = new LinkedHashMap<>();
    raw.forEach(
        (k, v) -> {
          if (k != null && v != null) nonNull.put(String.valueOf(k), v);
        });
    return nonNull;
  }
}
