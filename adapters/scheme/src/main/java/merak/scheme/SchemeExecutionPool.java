package merak.scheme;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.Value;

/**
 * Isolated worker pool and compiled-program cache for executing Merak Scheme tasks and tools.
 *
 * <p>Each invocation runs in an isolated child {@link Engine} on a worker thread (avoiding
 * {@code NativeLibrary.IN_CALL} reentrancy) with bounded instruction budget and recursion depth.
 */
public final class SchemeExecutionPool implements AutoCloseable {
  public static final long DEFAULT_INSTRUCTION_BUDGET = 10_000_000L;
  public static final int DEFAULT_MAX_DEPTH = 8;
  private static final int MAX_COMPILED_CACHE = 256;
  private static final AtomicInteger THREAD_SEQ = new AtomicInteger(1);

  private final ExecutorService executor;
  private final long instructionBudget;
  private final int maxDepth;
  private final ResourceLimits resourceLimits;
  private final List<NativeLibrary> nodeLibraries;
  private final Map<String, Engine.CompiledProgram> compiledCache = new ConcurrentHashMap<>();

  public SchemeExecutionPool() {
    this(DEFAULT_INSTRUCTION_BUDGET, DEFAULT_MAX_DEPTH, ResourceLimits.DEFAULT, List.of(MerakJsonLibrary.SHARED));
  }

  public SchemeExecutionPool(
      long instructionBudget,
      int maxDepth,
      ResourceLimits resourceLimits,
      List<NativeLibrary> nodeLibraries) {
    if (instructionBudget < 1) throw new IllegalArgumentException("instructionBudget must be positive");
    if (maxDepth < 1) throw new IllegalArgumentException("maxDepth must be positive");
    this.instructionBudget = instructionBudget;
    this.maxDepth = maxDepth;
    this.resourceLimits = Objects.requireNonNull(resourceLimits, "resourceLimits");
    this.nodeLibraries = List.copyOf(Objects.requireNonNull(nodeLibraries, "nodeLibraries"));
    this.executor = Executors.newCachedThreadPool(r -> {
      Thread t = new Thread(r, "merak-scheme-worker-" + THREAD_SEQ.getAndIncrement());
      t.setDaemon(true);
      return t;
    });
  }

  public ExecutorService executor() {
    return executor;
  }

  public int maxDepth() {
    return maxDepth;
  }

  public CompletableFuture<Value> invokeAsync(
      String sourceName, String source, String functionName, List<Value> arguments, int depth) {
    if (depth > maxDepth) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Merak Scheme nesting depth exceeded maximum " + maxDepth));
    }
    return CompletableFuture.supplyAsync(
        () -> evalOnWorker(sourceName, source, functionName, arguments), executor);
  }

  public Value invoke(
      String sourceName,
      String source,
      String functionName,
      List<Value> arguments,
      int depth,
      Duration timeout) {
    CompletableFuture<Value> future = invokeAsync(sourceName, source, functionName, arguments, depth);
    try {
      return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (Exception error) {
      future.cancel(true);
      Throwable cause = error.getCause() != null ? error.getCause() : error;
      if (cause instanceof RuntimeException runtime) throw runtime;
      throw new IllegalStateException("Merak Scheme execution failed: " + cause.getMessage(), cause);
    }
  }

  private Value evalOnWorker(
      String sourceName, String source, String functionName, List<Value> arguments) {
    try (Engine engine = new Engine(text -> {}, Map.of(), nodeLibraries, resourceLimits)) {
      Engine.CompiledProgram cached = cachedProgram(sourceName, source);
      Engine.Interaction interaction;
      if (cached != null) {
        interaction = engine.interaction(cached, instructionBudget);
      } else {
        interaction = engine.interaction();
        interaction.budget(instructionBudget);
        interaction.evaluate(sourceName, source);
      }
      Value fn = interaction.binding(functionName);
      if (!(fn instanceof Value.Procedure)) {
        throw new IllegalStateException("Scheme script '" + sourceName + "' must define: " + functionName);
      }
      return interaction.apply(sourceName + "@" + functionName, fn, arguments).value;
    }
  }

  private Engine.CompiledProgram cachedProgram(String sourceName, String source) {
    if (!resourceLimits.equals(ResourceLimits.DEFAULT)) return null;
    Engine.CompiledProgram existing = compiledCache.get(source);
    if (existing != null) return existing;
    try {
      Engine.CompiledProgram compiled = Engine.compile(sourceName, source, Map.of(), nodeLibraries);
      if (compiled.isShareable()) {
        if (compiledCache.size() < MAX_COMPILED_CACHE) compiledCache.putIfAbsent(source, compiled);
        return compiled;
      }
    } catch (RuntimeException ignored) {
      // Fall back to fresh evaluation so syntax/runtime errors surface directly.
    }
    return null;
  }

  @Override
  public void close() {
    executor.shutdownNow();
  }
}
