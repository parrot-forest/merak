package merak.scheme;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import merak.agent.AgentCallContext;
import merak.agent.ToolCall;
import merak.agent.ToolClient;
import merak.api.CancellationRegistration;
import merak.api.Values;

/**
 * Merak {@link ToolClient} backed by a Scheme script exporting {@code (execute-tool call ctx)}.
 *
 * <p>Allows {@code AgentController} to invoke Scheme scripts as bounded, schema-validated,
 * cooperatively cancellable tools.
 */
public final class SchemeToolClient implements ToolClient {
  public static final String ENTRY_FUNCTION = "execute-tool";
  public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

  private final String sourceName;
  private final String source;
  private final SchemeExecutionPool pool;
  private final Duration timeout;

  public SchemeToolClient(String sourceName, String source, SchemeExecutionPool pool) {
    this(sourceName, source, pool, DEFAULT_TIMEOUT);
  }

  public SchemeToolClient(
      String sourceName, String source, SchemeExecutionPool pool, Duration timeout) {
    this.sourceName = Objects.requireNonNull(sourceName, "sourceName");
    this.source = Objects.requireNonNull(source, "source");
    this.pool = Objects.requireNonNull(pool, "pool");
    this.timeout = Objects.requireNonNull(timeout, "timeout");
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("timeout must be positive");
    }
  }

  @Override
  public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context) {
    Map<String, Object> callMap = new LinkedHashMap<>();
    callMap.put("id", call.id());
    callMap.put("tool-type", call.tool().type());
    callMap.put("tool-version", call.tool().version());
    callMap.put("arguments", call.arguments().asMap());

    Map<String, Object> ctxMap = new LinkedHashMap<>();
    AtomicBoolean cancelled = new AtomicBoolean(false);
    CancellationRegistration registration = null;
    if (context != null) {
      if (context.isCancelled()) {
        return CompletableFuture.failedFuture(new IllegalStateException("Tool call cancelled"));
      }
      ctxMap.put("operation-key", context.operationKey());
      if (context.attempt() != null) {
        ctxMap.put("run-id", context.attempt().node().runId().toString());
        ctxMap.put("node-id", context.attempt().node().nodeId());
        ctxMap.put("attempt", context.attempt().number());
      }
      if (context.cancellationCapability() != null) {
        ctxMap.put("cancellation-capability", context.cancellationCapability().name());
      }
      try {
        registration = context.onCancellation(() -> cancelled.set(true));
      } catch (UnsupportedOperationException ignored) {
        // Manual test context without cancellation registration scope.
      }
    }

    CancellationRegistration finalReg = registration;
    CompletableFuture<Values> future =
        pool.invokeAsync(
                sourceName,
                source,
                ENTRY_FUNCTION,
                List.of(SchemeValueCodec.toScheme(callMap), SchemeValueCodec.toScheme(ctxMap)),
                1,
                cancelled)
            .thenApply(SchemeValueCodec::toValues)
            .orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
    future.whenComplete((ok, err) -> {
      if (err != null) {
        cancelled.set(true);
      }
      if (finalReg != null) {
        finalReg.close();
      }
    });
    return future;
  }
}
