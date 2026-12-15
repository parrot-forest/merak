package merak.scheme;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.Value;

/**
 * Isolated, bounded, security-enforced worker pool and compiled-program LRU cache for executing
 * Merak Scheme tasks and tools.
 *
 * <p>Each invocation runs in a fresh isolated child {@link Engine} on a bounded worker thread
 * (avoiding {@code NativeLibrary.IN_CALL} reentrancy) under an explicit {@link
 * EngineSecurityPolicy} (defaulting to {@link EngineSecurityPolicy#safeWorkerSandbox(Set)} — zero
 * host/file/port/program/eval I/O), with real VM cooperative cancellation via {@link
 * AtomicBoolean}, bounded instruction budget, and recursion depth limits.
 */
public final class SchemeExecutionPool implements AutoCloseable {
  public static final long DEFAULT_INSTRUCTION_BUDGET = 10_000_000L;
  public static final int DEFAULT_MAX_DEPTH = 8;
  public static final int DEFAULT_MAX_WORKERS = Math.max(4, Math.min(32, Runtime.getRuntime().availableProcessors() * 2));
  public static final int DEFAULT_QUEUE_CAPACITY = 256;
  private static final int MAX_COMPILED_CACHE = 256;
  private static final AtomicInteger THREAD_SEQ = new AtomicInteger(1);

  private record CacheKey(String sourceName, String source, EngineSecurityPolicy policy) {}

  private final ThreadPoolExecutor executor;
  private final long instructionBudget;
  private final int maxDepth;
  private final ResourceLimits resourceLimits;
  private final List<NativeLibrary> nodeLibraries;
  private final EngineSecurityPolicy securityPolicy;
  private final Map<CacheKey, Engine.CompiledProgram> compiledCache =
      Collections.synchronizedMap(
          new LinkedHashMap<>(64, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<CacheKey, Engine.CompiledProgram> eldest) {
              return size() > MAX_COMPILED_CACHE;
            }
          });

  public SchemeExecutionPool() {
    this(DEFAULT_INSTRUCTION_BUDGET, DEFAULT_MAX_DEPTH, ResourceLimits.DEFAULT, List.of(MerakJsonLibrary.SHARED));
  }

  public SchemeExecutionPool(
      long instructionBudget,
      int maxDepth,
      ResourceLimits resourceLimits,
      List<NativeLibrary> nodeLibraries) {
    this(
        instructionBudget,
        maxDepth,
        resourceLimits,
        nodeLibraries,
        defaultSandboxPolicy(instructionBudget, resourceLimits, nodeLibraries),
        DEFAULT_MAX_WORKERS,
        DEFAULT_QUEUE_CAPACITY);
  }

  public SchemeExecutionPool(
      long instructionBudget,
      int maxDepth,
      ResourceLimits resourceLimits,
      List<NativeLibrary> nodeLibraries,
      EngineSecurityPolicy securityPolicy) {
    this(
        instructionBudget,
        maxDepth,
        resourceLimits,
        nodeLibraries,
        securityPolicy,
        DEFAULT_MAX_WORKERS,
        DEFAULT_QUEUE_CAPACITY);
  }

  public SchemeExecutionPool(
      long instructionBudget,
      int maxDepth,
      ResourceLimits resourceLimits,
      List<NativeLibrary> nodeLibraries,
      EngineSecurityPolicy securityPolicy,
      int maxWorkers,
      int queueCapacity) {
    if (instructionBudget < 1) throw new IllegalArgumentException("instructionBudget must be positive");
    if (maxDepth < 1) throw new IllegalArgumentException("maxDepth must be positive");
    if (maxWorkers < 1) throw new IllegalArgumentException("maxWorkers must be positive");
    if (queueCapacity < 1) throw new IllegalArgumentException("queueCapacity must be positive");
    this.instructionBudget = instructionBudget;
    this.maxDepth = maxDepth;
    this.resourceLimits = Objects.requireNonNull(resourceLimits, "resourceLimits");
    this.nodeLibraries = List.copyOf(Objects.requireNonNull(nodeLibraries, "nodeLibraries"));
    this.securityPolicy = Objects.requireNonNull(securityPolicy, "securityPolicy");
    this.executor =
        new ThreadPoolExecutor(
            maxWorkers,
            maxWorkers,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            r -> {
              Thread t = new Thread(r, "merak-scheme-worker-" + THREAD_SEQ.getAndIncrement());
              t.setDaemon(true);
              return t;
            },
            new ThreadPoolExecutor.AbortPolicy());
    this.executor.allowCoreThreadTimeOut(true);
  }

  private static EngineSecurityPolicy defaultSandboxPolicy(
      long instructionBudget, ResourceLimits resourceLimits, List<NativeLibrary> nodeLibraries) {
    Objects.requireNonNull(resourceLimits, "resourceLimits");
    Objects.requireNonNull(nodeLibraries, "nodeLibraries");
    Set<List<String>> extraLibs = new LinkedHashSet<>();
    for (NativeLibrary lib : nodeLibraries) {
      extraLibs.add(List.of(lib.name.split(" ")));
    }
    long boundedBudget = Math.max(1L, Math.min(1_000_000_000L, instructionBudget));
    return EngineSecurityPolicy.safeWorkerSandbox(extraLibs)
        .toBuilder()
        .resourceLimits(resourceLimits)
        .maxInstructionBudget(boundedBudget)
        .build();
  }

  public ExecutorService executor() {
    return executor;
  }

  public int maxDepth() {
    return maxDepth;
  }

  public EngineSecurityPolicy securityPolicy() {
    return securityPolicy;
  }

  public CompletableFuture<Value> invokeAsync(
      String sourceName, String source, String functionName, List<Value> arguments, int depth) {
    return invokeAsync(sourceName, source, functionName, arguments, depth, new AtomicBoolean(false));
  }

  public CompletableFuture<Value> invokeAsync(
      String sourceName,
      String source,
      String functionName,
      List<Value> arguments,
      int depth,
      AtomicBoolean cancelled) {
    Objects.requireNonNull(cancelled, "cancelled");
    if (depth > maxDepth) {
      return CompletableFuture.failedFuture(
          new IllegalStateException("Merak Scheme nesting depth exceeded maximum " + maxDepth));
    }
    if (cancelled.get()) {
      return CompletableFuture.failedFuture(new IllegalStateException("Merak Scheme execution cancelled"));
    }
    try {
      CompletableFuture<Value> future =
          CompletableFuture.supplyAsync(
              () -> evalOnWorker(sourceName, source, functionName, arguments, cancelled), executor);
      future.whenComplete((ignored, err) -> {
        if (future.isCancelled()) {
          cancelled.set(true);
        }
      });
      return future;
    } catch (RuntimeException rejected) {
      return CompletableFuture.failedFuture(rejected);
    }
  }

  public Value invoke(
      String sourceName,
      String source,
      String functionName,
      List<Value> arguments,
      int depth,
      Duration timeout) {
    return invoke(sourceName, source, functionName, arguments, depth, timeout, new AtomicBoolean(false));
  }

  public Value invoke(
      String sourceName,
      String source,
      String functionName,
      List<Value> arguments,
      int depth,
      Duration timeout,
      AtomicBoolean cancelled) {
    Objects.requireNonNull(timeout, "timeout");
    Objects.requireNonNull(cancelled, "cancelled");
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("timeout must be positive");
    }
    CompletableFuture<Value> future =
        invokeAsync(sourceName, source, functionName, arguments, depth, cancelled);
    try {
      return future.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException interrupted) {
      cancelled.set(true);
      future.cancel(true);
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Merak Scheme execution interrupted", interrupted);
    } catch (TimeoutException timedOut) {
      cancelled.set(true);
      future.cancel(true);
      throw new IllegalStateException("Merak Scheme execution timed out after " + timeout, timedOut);
    } catch (Exception error) {
      cancelled.set(true);
      future.cancel(true);
      Throwable cause = error.getCause() != null ? error.getCause() : error;
      if (cause instanceof RuntimeException runtime) throw runtime;
      throw new IllegalStateException("Merak Scheme execution failed: " + cause.getMessage(), cause);
    }
  }

  private Value evalOnWorker(
      String sourceName,
      String source,
      String functionName,
      List<Value> arguments,
      AtomicBoolean cancelled) {
    long effectiveBudget =
        securityPolicy.isUnrestricted()
            ? instructionBudget
            : Math.min(instructionBudget, securityPolicy.maxInstructionBudget());
    EngineSecurityPolicy effectivePolicy =
        resourceLimits.equals(securityPolicy.resourceLimits())
            ? securityPolicy
            : securityPolicy.toBuilder().resourceLimits(resourceLimits).build();
    try (Engine engine = new Engine(effectivePolicy, nodeLibraries)) {
      Engine.CompiledProgram cached = cachedProgram(sourceName, source);
      Engine.Interaction interaction;
      if (cached != null) {
        interaction = engine.interaction(cached, effectiveBudget, cancelled);
      } else {
        interaction = engine.interaction(cancelled);
        interaction.budget(effectiveBudget);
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
    if (!resourceLimits.equals(ResourceLimits.DEFAULT)
        && !resourceLimits.equals(securityPolicy.resourceLimits())) {
      return null;
    }
    CacheKey key = new CacheKey(sourceName, source, securityPolicy);
    Engine.CompiledProgram existing = compiledCache.get(key);
    if (existing != null) return existing;
    try {
      EngineSecurityPolicy compilePolicy = securityPolicy.isUnrestricted() ? null : securityPolicy;
      Engine.CompiledProgram compiled =
          Engine.compile(sourceName, source, Map.of(), nodeLibraries, compilePolicy);
      if (compiled.isShareable()) {
        compiledCache.put(key, compiled);
        return compiled;
      }
    } catch (RuntimeException ignored) {
      // Fall back to fresh evaluation so syntax/security/runtime errors surface directly.
    }
    return null;
  }

  @Override
  public void close() {
    executor.shutdownNow();
  }
}
