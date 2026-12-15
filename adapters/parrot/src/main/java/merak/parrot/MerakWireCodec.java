package merak.parrot;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import merak.agent.AgentBudgetExceededException;
import merak.agent.AgentExecutionException;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.scheme.SchemeValueCodec;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;

/** Wire 1.0 dual-protocol (JSON + L0 S-Expr {@code +datum}) codec and error mapper. */
public final class MerakWireCodec {
  public static final String DATUM_SUFFIX = "+datum";
  public static final String TYPE_GRAPH_RUN = "bin:merak.graph.Run#v1";
  public static final String TYPE_GRAPH_RUN_RESULT = "bin:merak.graph.RunResult#v1";
  public static final String TYPE_GRAPH_STATUS = "bin:merak.graph.Status#v1";
  public static final String TYPE_GRAPH_RUN_STATUS = "bin:merak.graph.RunStatus#v1";
  public static final String TYPE_AGENT_INVOKE = "bin:merak.agent.Invoke#v1";
  public static final String TYPE_AGENT_RESULT = "bin:merak.agent.Result#v1";
  public static final String TYPE_EVAL_RUN = "bin:merak.eval.Run#v1";
  public static final String TYPE_EVAL_RESULT = "bin:merak.eval.Result#v1";
  public static final String TYPE_REPLY = "bin:merak.Reply#v1";

  public static final int MAX_PAYLOAD_BYTES = (1024 * 1024) - 28;
  public static final int MAX_JSON_DEPTH = 64;

  public static final int CODE_BAD_REQUEST = 400;
  public static final int CODE_FORBIDDEN = 403;
  public static final int CODE_NOT_FOUND = 404;
  public static final int CODE_TIMEOUT = 408;
  public static final int CODE_BUDGET = 429;
  public static final int CODE_INTERNAL = 500;

  static final ObjectMapper MAPPER = new ObjectMapper();

  public record RequestEnvelope(JsonNode body, String correlationId, String replyTo) {}

  public static final class WireError extends RuntimeException {
    private final int code;
    private final String errorId;
    private final boolean retryable;

    public WireError(int code, String errorId, boolean retryable, String message) {
      super(message);
      this.code = code;
      this.errorId = errorId;
      this.retryable = retryable;
    }

    public int code() {
      return code;
    }

    public String detailJson() {
      try {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", errorId);
        body.put("retryable", retryable);
        body.put("message", getMessage() == null ? errorId : getMessage());
        return MAPPER.writeValueAsString(body);
      } catch (JsonProcessingException ignored) {
        return "{\"error\":\"" + errorId + "\",\"retryable\":" + retryable + "}";
      }
    }
  }

  private MerakWireCodec() {}

  public static boolean isDatumTypeKey(String typeKey) {
    return typeKey != null && typeKey.endsWith(DATUM_SUFFIX);
  }

  public static String stripDatumSuffix(String typeKey) {
    return isDatumTypeKey(typeKey) ? typeKey.substring(0, typeKey.length() - DATUM_SUFFIX.length()) : typeKey;
  }

  public static RequestEnvelope parseEnvelope(byte[] payload) {
    return parseEnvelope(false, payload);
  }

  public static RequestEnvelope parseEnvelope(boolean isDatum, byte[] payload) {
    if (payload == null || payload.length > MAX_PAYLOAD_BYTES) {
      throw new WireError(
          CODE_BAD_REQUEST, "merak.bad-request", false, "Payload missing or exceeds 1 MiB Wire budget");
    }
    try {
      JsonNode root;
      if (isDatum) {
        String text = new String(payload, StandardCharsets.UTF_8);
        Value datum = Reader.readDatum("merak-wire", text, EngineSecurityPolicy.dataOnly().resourceLimits());
        Map<String, Object> map = SchemeValueCodec.toMap(datum);
        root = MAPPER.valueToTree(map);
      } else {
        root = MAPPER.readTree(payload);
      }
      if (root == null || !root.isObject()) {
        throw new WireError(CODE_BAD_REQUEST, "merak.bad-request", false, "JSON object required");
      }
      checkDepth(root, 0);
      String correlationId = textOrNull(root, "correlationId");
      String replyTo = textOrNull(root, "replyTo");
      JsonNode body = (replyTo != null && root.has("request")) ? root.get("request") : root;
      return new RequestEnvelope(body, correlationId, replyTo);
    } catch (WireError error) {
      throw error;
    } catch (Exception err) {
      throw new WireError(CODE_BAD_REQUEST, "merak.bad-request", false, "Invalid payload: " + err.getMessage());
    }
  }

  public static byte[] encodeJsonAsDatum(byte[] jsonBytes) {
    try {
      @SuppressWarnings("unchecked")
      Map<String, Object> map = MAPPER.readValue(jsonBytes, LinkedHashMap.class);
      byte[] bytes = Printer.render(SchemeValueCodec.toScheme(map), false).getBytes(StandardCharsets.UTF_8);
      if (bytes.length > MAX_PAYLOAD_BYTES) {
        throw new WireError(CODE_INTERNAL, "merak.payload-too-large", false, "Datum reply exceeds 1 MiB Wire budget");
      }
      return bytes;
    } catch (WireError wire) {
      throw wire;
    } catch (Exception err) {
      throw new WireError(CODE_INTERNAL, "merak.encode", false, err.getMessage());
    }
  }

  public static byte[] encodeGraphResult(String runId, MerakJobResult result) {
    Map<String, Object> out = new LinkedHashMap<>();
    if (runId != null) out.put("runId", runId);
    out.put("jobId", result.jobId().toString());
    out.put("status", result.status().name());
    out.put("succeed", result.isSucceed());
    Map<String, Object> outputs = new LinkedHashMap<>();
    for (Map.Entry<String, Values> e : result.outputs().entrySet()) {
      outputs.put(e.getKey(), e.getValue().asMap());
    }
    out.put("outputs", outputs);
    out.put("result", result.result().asMap());
    if (result.cause() != null) out.put("error", result.cause().getMessage());
    return encodeJson(out);
  }

  public static byte[] encodeJson(Object value) {
    try {
      byte[] bytes = MAPPER.writeValueAsBytes(value);
      if (bytes.length > MAX_PAYLOAD_BYTES) {
        throw new WireError(
            CODE_INTERNAL, "merak.payload-too-large", false, "Reply exceeds 1 MiB Wire budget");
      }
      return bytes;
    } catch (WireError wire) {
      throw wire;
    } catch (JsonProcessingException err) {
      throw new WireError(CODE_INTERNAL, "merak.encode", false, err.getMessage());
    }
  }

  public static byte[] wrapAsyncReply(String correlationId, String innerTypeKey, byte[] innerPayload) {
    try {
      if (isDatumTypeKey(innerTypeKey)) {
        String rawDatum = new String(innerPayload, StandardCharsets.UTF_8);
        Value bodyVal =
            Reader.readDatum("merak-async-reply", rawDatum, EngineSecurityPolicy.dataOnly().resourceLimits());
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("correlationId", correlationId);
        env.put("typeKey", innerTypeKey);
        env.put("ok", true);
        env.put("body", bodyVal);
        byte[] bytes = Printer.render(SchemeValueCodec.toScheme(env), false).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_PAYLOAD_BYTES) {
          throw new WireError(
              CODE_INTERNAL, "merak.payload-too-large", false, "Async datum reply exceeds 1 MiB Wire budget");
        }
        return bytes;
      }
      Map<String, Object> env = new LinkedHashMap<>();
      env.put("correlationId", correlationId);
      env.put("typeKey", innerTypeKey);
      env.put("ok", true);
      env.put("body", MAPPER.readTree(innerPayload));
      return encodeJson(env);
    } catch (WireError wire) {
      throw wire;
    } catch (Exception err) {
      throw new IllegalStateException("Failed to wrap async reply", err);
    }
  }

  public static byte[] wrapAsyncError(String correlationId, WireError error, boolean isDatum) {
    try {
      if (isDatum) {
        Map<String, Object> errMap = new LinkedHashMap<>();
        errMap.put("code", error.code());
        errMap.put("message", error.getMessage() == null ? "error" : error.getMessage());
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("correlationId", correlationId);
        env.put("ok", false);
        env.put("code", error.code());
        env.put("error", errMap);
        return Printer.render(SchemeValueCodec.toScheme(env), false).getBytes(StandardCharsets.UTF_8);
      }
      Map<String, Object> env = new LinkedHashMap<>();
      env.put("correlationId", correlationId);
      env.put("ok", false);
      env.put("code", error.code());
      env.put("error", MAPPER.readTree(error.detailJson()));
      return encodeJson(env);
    } catch (Exception err) {
      return error.detailJson().getBytes(StandardCharsets.UTF_8);
    }
  }

  public record AsyncMeta(String correlationId, String replyTo, boolean isDatum) {}

  public static Optional<AsyncMeta> peekAsyncMeta(String typeKey, byte[] payload) {
    try {
      boolean isDatum = isDatumTypeKey(typeKey);
      RequestEnvelope env = parseEnvelope(isDatum, payload);
      if (env.correlationId() != null && env.replyTo() != null) {
        return Optional.of(new AsyncMeta(env.correlationId(), env.replyTo(), isDatum));
      }
      return Optional.empty();
    } catch (Exception ignored) {
      return Optional.empty();
    }
  }

  public static WireError mapThrowable(Throwable err) {
    Throwable cause = err.getCause() != null ? err.getCause() : err;
    if (cause instanceof WireError wire) return wire;
    if (cause instanceof AgentBudgetExceededException) {
      return new WireError(CODE_BUDGET, "merak.agent.budget-exceeded", false, cause.getMessage());
    }
    if (cause instanceof AgentExecutionException) {
      return new WireError(CODE_INTERNAL, "merak.agent.failed", false, cause.getMessage());
    }
    if (cause instanceof java.util.concurrent.TimeoutException) {
      return new WireError(CODE_TIMEOUT, "merak.graph.timeout", true, cause.getMessage());
    }
    if (cause instanceof IllegalArgumentException) {
      return new WireError(CODE_BAD_REQUEST, "merak.bad-request", false, cause.getMessage());
    }
    return new WireError(CODE_INTERNAL, "merak.internal", false, cause.getMessage());
  }

  @SuppressWarnings("unchecked")
  public static Map<String, Object> toMap(JsonNode node) {
    if (node == null || node.isNull()) return Map.of();
    if (!node.isObject()) {
      throw new WireError(CODE_BAD_REQUEST, "merak.bad-request", false, "Expected JSON object");
    }
    return MAPPER.convertValue(node, LinkedHashMap.class);
  }

  public static String requireText(JsonNode node, String field) {
    String value = textOrNull(node, field);
    if (value == null || value.isBlank()) {
      throw new WireError(CODE_BAD_REQUEST, "merak.bad-request", false, "Missing required field: " + field);
    }
    return value;
  }

  public static String textOrNull(JsonNode node, String field) {
    JsonNode child = node.get(field);
    return (child != null && child.isTextual()) ? child.asText() : null;
  }

  /**
   * Parses an optional allowlist field from JSON or S-Expression component configuration using
   * strict Fail-Closed semantics:
   * <ul>
   *   <li>Absent/empty config or absent field -&gt; {@link Optional#empty()} (unrestricted).</li>
   *   <li>Explicit empty array/list ({@code []} / {@code ()}) -&gt; {@code Optional.of(Set.of())} (deny all).</li>
   *   <li>Malformed config or non-list field -&gt; throws {@link IllegalArgumentException} (fail fast).</li>
   * </ul>
   */
  public static Optional<Set<String>> parseOptionalAllowList(byte[] configBytes, String fieldName) {
    if (configBytes == null || configBytes.length == 0) return Optional.empty();
    String text = new String(configBytes, StandardCharsets.UTF_8).trim();
    if (text.isEmpty()) return Optional.empty();
    try {
      if (text.startsWith("(") || text.startsWith(";")) {
        Value datum = Reader.readDatum("merak-config.sexp", text, EngineSecurityPolicy.dataOnly().resourceLimits());
        Map<String, Object> map = SchemeValueCodec.toMap(datum);
        if (!map.containsKey(fieldName)) return Optional.empty();
        Object raw = map.get(fieldName);
        if (raw == null) {
          throw new IllegalArgumentException("Config field '" + fieldName + "' must be a list of strings");
        }
        if (raw instanceof java.util.List<?> items) {
          Set<String> set = new LinkedHashSet<>();
          for (Object item : items) {
            if (item == null) {
              throw new IllegalArgumentException("Config field '" + fieldName + "' contains null entry");
            }
            set.add(String.valueOf(item));
          }
          return Optional.of(Set.copyOf(set));
        }
        throw new IllegalArgumentException("Config field '" + fieldName + "' must be a list of strings");
      }
      JsonNode root = MAPPER.readTree(configBytes);
      if (root == null || !root.isObject()) {
        throw new IllegalArgumentException("Component config must be a JSON object");
      }
      if (!root.has(fieldName)) return Optional.empty();
      JsonNode list = root.get(fieldName);
      if (list == null || !list.isArray()) {
        throw new IllegalArgumentException("Config field '" + fieldName + "' must be a JSON array of strings");
      }
      Set<String> set = new LinkedHashSet<>();
      for (JsonNode item : list) {
        if (!item.isTextual()) {
          throw new IllegalArgumentException("Config field '" + fieldName + "' must contain only strings");
        }
        set.add(item.asText());
      }
      return Optional.of(Set.copyOf(set));
    } catch (IllegalArgumentException bad) {
      throw bad;
    } catch (Exception err) {
      throw new IllegalArgumentException("Failed to parse component config for '" + fieldName + "': " + err.getMessage(), err);
    }
  }

  public static Set<String> parseAllowList(byte[] configBytes, String fieldName) {
    return parseOptionalAllowList(configBytes, fieldName).orElse(Set.of());
  }

  private static void checkDepth(JsonNode node, int depth) {
    if (depth > MAX_JSON_DEPTH) {
      throw new WireError(
          CODE_BAD_REQUEST, "merak.bad-request", false, "JSON nesting exceeds " + MAX_JSON_DEPTH);
    }
    if (node.isObject() || node.isArray()) {
      for (JsonNode child : node) checkDepth(child, depth + 1);
    }
  }

  public static byte[] utf8(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }
}
