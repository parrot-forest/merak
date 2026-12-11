package merak.scheme;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import merak.agent.AgentCallContext;
import merak.agent.ToolCall;
import merak.agent.ToolClient;
import merak.api.Values;

/**
 * Merak {@link ToolClient} backed by a Scheme script exporting {@code (execute-tool call ctx)}.
 *
 * <p>Allows {@code AgentController} to invoke Scheme scripts as bounded, schema-validated tools.
 */
public final class SchemeToolClient implements ToolClient {
  public static final String ENTRY_FUNCTION = "execute-tool";

  private final String sourceName;
  private final String source;
  private final SchemeExecutionPool pool;

  public SchemeToolClient(String sourceName, String source, SchemeExecutionPool pool) {
    this.sourceName = Objects.requireNonNull(sourceName, "sourceName");
    this.source = Objects.requireNonNull(source, "source");
    this.pool = Objects.requireNonNull(pool, "pool");
  }

  @Override
  public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
    Map<String, Object> callMap = new LinkedHashMap<>();
    callMap.put("id", call.id());
    callMap.put("tool-type", call.tool().type());
    callMap.put("tool-version", call.tool().version());
    callMap.put("arguments", call.arguments().asMap());

    Map<String, Object> ctxMap = new LinkedHashMap<>();
    if (context != null) {
      ctxMap.put("context", context.toString());
    }

    return pool.invokeAsync(
            sourceName,
            source,
            ENTRY_FUNCTION,
            List.of(SchemeValueCodec.toScheme(callMap), SchemeValueCodec.toScheme(ctxMap)),
            1)
        .thenApply(SchemeValueCodec::toValues);
  }
}
