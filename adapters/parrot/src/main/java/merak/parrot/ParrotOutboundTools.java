package merak.parrot;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import merak.agent.ToolClient;
import merak.api.Values;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;

/**
 * Bridges Parrot outbound calls ({@link SchemeParrotPort}) into Merak {@link ToolClient} so Merak
 * Agents can invoke remote Rust, Python (Ray), Erlang (BEAM), or JVM components over Wire 1.0.
 */
public final class ParrotOutboundTools {
  private ParrotOutboundTools() {}

  public static ToolClient forPath(
      SchemeParrotPort port, String targetPath, String requestTypeKey, Duration timeout) {
    Objects.requireNonNull(port, "port");
    Objects.requireNonNull(targetPath, "targetPath");
    Objects.requireNonNull(requestTypeKey, "requestTypeKey");
    Objects.requireNonNull(timeout, "timeout");
    return (call, context) -> {
      byte[] payload = MerakWireCodec.encodeJson(call.arguments().asMap());
      SchemeMessage req = new SchemeMessage(requestTypeKey, payload, Optional.empty());
      return port.ask(targetPath, req, timeout, Optional.empty())
          .thenApply(reply -> decodeValues(reply.payload()));
    };
  }

  @SuppressWarnings("unchecked")
  private static Values decodeValues(byte[] bytes) {
    try {
      JsonNode node = MerakWireCodec.MAPPER.readTree(bytes);
      Map<String, Object> raw = MerakWireCodec.MAPPER.convertValue(node, LinkedHashMap.class);
      Map<String, Object> nonNull = new LinkedHashMap<>();
      raw.forEach((k, v) -> {
        if (v != null) nonNull.put(k, v);
      });
      return Values.copyOf(nonNull);
    } catch (Exception err) {
      throw new IllegalStateException("Failed to decode Parrot reply JSON", err);
    }
  }
}
