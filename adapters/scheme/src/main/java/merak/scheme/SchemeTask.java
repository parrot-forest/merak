package merak.scheme;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.api.Values;
import parrot.lang.scheme.Value;

/**
 * Merak {@link Task} executing a Scheme node script via {@code (execute-node ctx inputs)}.
 */
public final class SchemeTask implements Task {
  public static final String ENTRY_FUNCTION = "execute-node";
  public static final String DEPTH_PARAM = "_merakSchemeDepth";

  private final String sourceName;
  private final String source;
  private final SchemeExecutionPool pool;
  private final Duration timeout;

  public SchemeTask(String sourceName, String source, SchemeExecutionPool pool) {
    this(sourceName, source, pool, Duration.ofSeconds(10));
  }

  public SchemeTask(String sourceName, String source, SchemeExecutionPool pool, Duration timeout) {
    this.sourceName = Objects.requireNonNull(sourceName, "sourceName");
    this.source = Objects.requireNonNull(source, "source");
    this.pool = Objects.requireNonNull(pool, "pool");
    this.timeout = Objects.requireNonNull(timeout, "timeout");
  }

  @Override
  public void execute(MerakTaskContext context) throws Exception {
    Map<String, Object> params = context.parameters().asMap();
    int depth = 1;
    Object rawDepth = params.get(DEPTH_PARAM);
    if (rawDepth instanceof Number n) depth = n.intValue() + 1;

    Map<String, Object> ctxMap = new LinkedHashMap<>();
    ctxMap.put("node-id", context.nodeId());
    ctxMap.put("depth", depth);
    ctxMap.put("parameters", params);

    // Merge job parameters + predecessor outputs + declared inputBindings into a single flat inputs alist
    // for ergonomics, while also exposing predecessor-keyed map under 'predecessors and bound map under 'bound.
    Map<String, Object> inputsMap = new LinkedHashMap<>(params);
    Map<String, Object> byPred = new LinkedHashMap<>();
    for (Map.Entry<String, Values> entry : context.inputs().entrySet()) {
      Map<String, Object> predMap = entry.getValue().asMap();
      byPred.put(entry.getKey(), predMap);
      inputsMap.putAll(predMap);
    }
    Map<String, Object> boundMap = context.boundInputs().asMap();
    if (!boundMap.isEmpty()) {
      inputsMap.putAll(boundMap);
      inputsMap.put("bound", boundMap);
    }
    inputsMap.put("predecessors", byPred);

    Value result =
        pool.invoke(
            sourceName,
            source,
            ENTRY_FUNCTION,
            List.of(SchemeValueCodec.toScheme(ctxMap), SchemeValueCodec.toScheme(inputsMap)),
            depth,
            timeout);

    if (result != null && result != Value.UNSPECIFIED && result != Value.NIL) {
      Map<String, Object> outputMap = SchemeValueCodec.toMap(result);
      outputMap.forEach((key, value) -> {
        if (value != null) context.setOutput(key, value);
      });
    }
  }
}
