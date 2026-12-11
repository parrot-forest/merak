package merak.scheme;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import merak.MerakEngine;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.Values;
import merak.graph.ActorAgentGraph;

/**
 * Per-JVM shared holder for Merak runtime, graphs, Java node factories, agents, and Scheme pool.
 *
 * <p>Both Mode A ({@code merak-adapter-parrot}) and Mode B ({@code (merak)} Scheme library) resolve
 * graphs, agents, and runtime resources from this holder so state and execution semantics stay
 * unified.
 */
public final class MerakRuntimeHolder implements AutoCloseable {
  private static final MerakRuntimeHolder SHARED = new MerakRuntimeHolder();

  private volatile MerakEngine engine;
  private final Object engineLock = new Object();
  private final SchemeExecutionPool schemePool;
  private final Map<String, ActorAgentGraph> graphs = new ConcurrentHashMap<>();
  private final Map<String, Supplier<? extends Task>> javaNodeFactories = new ConcurrentHashMap<>();
  private final Map<String, Function<Map<String, Object>, CompletionStage<Map<String, Object>>>> agents =
      new ConcurrentHashMap<>();

  public MerakRuntimeHolder() {
    this(new SchemeExecutionPool());
  }

  public MerakRuntimeHolder(SchemeExecutionPool schemePool) {
    this.schemePool = Objects.requireNonNull(schemePool, "schemePool");
  }

  public MerakRuntimeHolder(MerakEngine engine, SchemeExecutionPool schemePool) {
    this.engine = Objects.requireNonNull(engine, "engine");
    this.schemePool = Objects.requireNonNull(schemePool, "schemePool");
  }

  public static MerakRuntimeHolder shared() {
    return SHARED;
  }

  public MerakEngine engine() {
    MerakEngine current = engine;
    if (current != null) return current;
    synchronized (engineLock) {
      if (engine == null) {
        engine = MerakEngine.createAndStart();
      }
      return engine;
    }
  }

  public SchemeExecutionPool schemePool() {
    return schemePool;
  }

  public void registerGraph(String name, ActorAgentGraph graph) {
    graphs.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(graph, "graph"));
  }

  public Optional<ActorAgentGraph> findGraph(String name) {
    return Optional.ofNullable(graphs.get(name));
  }

  public void registerJavaNode(String ref, Supplier<? extends Task> factory) {
    javaNodeFactories.put(Objects.requireNonNull(ref, "ref"), Objects.requireNonNull(factory, "factory"));
  }

  public Optional<Supplier<? extends Task>> findJavaNode(String ref) {
    return Optional.ofNullable(javaNodeFactories.get(ref));
  }

  public void registerAgent(
      String name, Function<Map<String, Object>, CompletionStage<Map<String, Object>>> handler) {
    agents.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(handler, "handler"));
  }

  public Optional<Function<Map<String, Object>, CompletionStage<Map<String, Object>>>> findAgent(
      String name) {
    return Optional.ofNullable(agents.get(name));
  }

  public CompletionStage<MerakJobResult> runGraph(
      String name, ActorAgentGraph graph, Map<String, Object> inputs, Duration timeout) {
    Map<String, Object> clean = new LinkedHashMap<>();
    if (inputs != null) {
      inputs.forEach((k, v) -> {
        if (v != null) clean.put(k, v);
      });
    }
    MerakJob job =
        MerakJob.of(name, graph)
            .withParameters(Values.copyOf(clean))
            .withTimeout(timeout == null ? Duration.ofSeconds(10) : timeout);
    JobHandle handle = engine().submit(job);
    return handle.completion();
  }

  public CompletionStage<Map<String, Object>> invokeAgent(
      String name, Map<String, Object> input) {
    var agent = agents.get(name);
    if (agent == null) {
      return CompletableFuture.failedFuture(
          new IllegalArgumentException("Unknown Merak agent: " + name));
    }
    return agent.apply(input == null ? Map.of() : input);
  }

  public void clearRegistries() {
    graphs.clear();
    javaNodeFactories.clear();
    agents.clear();
  }

  @Override
  public void close() {
    schemePool.close();
    synchronized (engineLock) {
      if (engine != null) {
        try {
          engine.close();
        } finally {
          engine = null;
        }
      }
    }
  }
}
