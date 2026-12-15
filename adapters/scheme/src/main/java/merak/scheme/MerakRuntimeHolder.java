package merak.scheme;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import merak.MerakEngine;
import merak.agent.team.DynamicTeamCoordinator;
import merak.api.EventReceipt;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.Values;
import merak.api.WaitEvent;
import merak.api.WaitSnapshot;
import merak.graph.ActorAgentGraph;
import merak.graph.TaskRegistry;

/**
 * Per-JVM shared holder for Merak runtime, graphs, Java node factories, agents, and Scheme pool.
 *
 * <p>Both Mode A ({@code merak-adapter-parrot}) and Mode B ({@code (merak)} Scheme library) resolve
 * graphs, agents, and runtime resources from this holder so state and execution semantics stay
 * unified.
 */
public final class MerakRuntimeHolder implements AutoCloseable {
  private static final MerakRuntimeHolder SHARED = new MerakRuntimeHolder();

  public static final long MAX_SCRIPT_FILE_BYTES = 1024L * 1024L;

  private volatile MerakEngine engine;
  private final Object engineLock = new Object();
  private final SchemeExecutionPool schemePool;
  private volatile Path allowedScriptDirectory;
  private volatile TaskRegistry taskRegistry = new TaskRegistry();
  private final Map<String, ActorAgentGraph> graphs = new ConcurrentHashMap<>();
  private final Map<String, Supplier<? extends Task>> javaNodeFactories = new ConcurrentHashMap<>();
  private final Map<String, Function<Map<String, Object>, CompletionStage<Map<String, Object>>>> agents =
      new ConcurrentHashMap<>();
  private final Map<String, DynamicTeamCoordinator> teams = new ConcurrentHashMap<>();
  private final Map<String, JobHandle> activeHandles = new ConcurrentHashMap<>();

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

  /**
   * Explicitly authorizes {@code scheme-file} node loading confined strictly under {@code dir}.
   * Passing {@code null} disables {@code scheme-file} loading (the secure default).
   */
  public void allowScriptDirectory(Path dir) {
    this.allowedScriptDirectory = dir == null ? null : dir.toAbsolutePath().normalize();
  }

  public Optional<Path> allowedScriptDirectory() {
    return Optional.ofNullable(allowedScriptDirectory);
  }

  /**
   * Reads a {@code scheme-file} script strictly confined within {@code allowedBaseDir}, rejecting
   * symlinks, path traversal escapes, non-regular files, and files exceeding {@value #MAX_SCRIPT_FILE_BYTES} bytes.
   */
  public static String readConfinedScript(Path allowedBaseDir, String requestedPath) {
    if (allowedBaseDir == null) {
      throw new IllegalArgumentException(
          "scheme-file loading is disabled by default; configure MerakRuntimeHolder.allowScriptDirectory(Path)");
    }
    if (requestedPath == null || requestedPath.isBlank()) {
      throw new IllegalArgumentException("scheme-file path must not be blank");
    }
    try {
      Path canonicalBase = allowedBaseDir.toRealPath();
      Path raw = Path.of(requestedPath);
      Path resolved = raw.isAbsolute() ? raw.normalize() : canonicalBase.resolve(raw).normalize();
      if (!resolved.startsWith(canonicalBase)) {
        throw new IllegalArgumentException("scheme-file path escapes allowed script directory: " + requestedPath);
      }
      // Reject symlinks on every path component inside canonicalBase.
      Path rel = canonicalBase.relativize(resolved);
      Path cursor = canonicalBase;
      for (Path segment : rel) {
        cursor = cursor.resolve(segment);
        if (Files.isSymbolicLink(cursor)) {
          throw new IllegalArgumentException("scheme-file must not traverse symbolic links: " + requestedPath);
        }
      }
      BasicFileAttributes attrs = Files.readAttributes(resolved, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      if (!attrs.isRegularFile()) {
        throw new IllegalArgumentException("scheme-file must be a regular file: " + requestedPath);
      }
      if (attrs.size() > MAX_SCRIPT_FILE_BYTES) {
        throw new IllegalArgumentException("scheme-file exceeds maximum size of " + MAX_SCRIPT_FILE_BYTES + " bytes");
      }
      return Files.readString(resolved, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException bad) {
      throw bad;
    } catch (IOException err) {
      throw new IllegalArgumentException("Failed to read confined Scheme node file: " + requestedPath, err);
    }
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

  public TaskRegistry taskRegistry() {
    return taskRegistry;
  }

  public void setTaskRegistry(TaskRegistry registry) {
    this.taskRegistry = Objects.requireNonNull(registry, "registry");
  }

  public void registerTeam(String name, DynamicTeamCoordinator coordinator) {
    teams.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(coordinator, "coordinator"));
  }

  public Optional<DynamicTeamCoordinator> findTeam(String name) {
    return Optional.ofNullable(teams.get(name));
  }

  public String submitGraphHandle(
      String name, ActorAgentGraph graph, Map<String, Object> inputs, Duration timeout) {
    Map<String, Object> clean = new LinkedHashMap<>();
    if (inputs != null) {
      inputs.forEach(
          (k, v) -> {
            if (v != null) clean.put(k, v);
          });
    }
    MerakJob job =
        MerakJob.of(name, graph)
            .withParameters(Values.copyOf(clean))
            .withTimeout(timeout == null ? Duration.ofSeconds(10) : timeout);
    JobHandle handle = engine().submit(job);
    String runId = handle.id().toString();
    activeHandles.put(runId, handle);
    handle.completion().whenComplete((res, err) -> activeHandles.remove(runId));
    return runId;
  }

  public Optional<JobHandle> findActiveHandle(String runId) {
    return Optional.ofNullable(activeHandles.get(runId));
  }

  public boolean cancelRun(String runId) {
    JobHandle handle = activeHandles.get(runId);
    return handle != null && handle.cancel();
  }

  public CompletionStage<EventReceipt> signalRun(
      String runId, String eventKey, Map<String, Object> payload) {
    JobHandle handle = activeHandles.get(runId);
    if (handle == null) {
      return CompletableFuture.failedStage(
          new IllegalArgumentException("No active Merak run with id: " + runId));
    }
    WaitSnapshot matched = null;
    for (WaitSnapshot snap : handle.waitSnapshots().values()) {
      if (snap.phase() == WaitSnapshot.Phase.WAITING && eventKey.equals(snap.request().key())) {
        matched = snap;
        break;
      }
    }
    if (matched == null) {
      return CompletableFuture.failedStage(
          new IllegalStateException("No active wait matching key '" + eventKey + "' on run " + runId));
    }
    Map<String, Object> clean = new LinkedHashMap<>();
    if (payload != null) {
      payload.forEach(
          (k, v) -> {
            if (v != null) clean.put(k, v);
          });
    }
    WaitEvent event = matched.event(UUID.randomUUID(), Values.copyOf(clean));
    return handle.signal(event);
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
    teams.clear();
    activeHandles.clear();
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
