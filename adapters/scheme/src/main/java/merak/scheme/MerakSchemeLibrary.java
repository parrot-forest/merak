package merak.scheme;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import parrot.lang.scheme.HostCallContext;
import parrot.lang.scheme.HostOutcome;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.PendingToken;
import parrot.lang.scheme.Source;
import parrot.lang.scheme.Value;

/**
 * Exposes Merak graph construction, execution, and Agent invocation as the standard Scheme library
 * {@code (merak)}.
 */
public final class MerakSchemeLibrary {
  public static final String LIBRARY_NAME = "merak";

  public static final Value.HostType<GraphDraft> BUILDER_TYPE =
      new Value.HostType<>("merak-graph-builder", GraphDraft.class);
  public static final Value.HostType<NamedGraph> GRAPH_TYPE =
      new Value.HostType<>("merak-graph", NamedGraph.class);
  public static final Value.HostType<AgentRef> AGENT_TYPE =
      new Value.HostType<>("merak-agent", AgentRef.class);

  public record NamedGraph(String name, ActorAgentGraph graph) {}

  public record AgentRef(String name) {}

  public static final class GraphDraft {
    final String name;
    final Map<String, Supplier<? extends Task>> nodes = new LinkedHashMap<>();
    final Map<String, List<String>> dependencies = new LinkedHashMap<>();

    GraphDraft(String name) {
      this.name = name;
    }
  }

  private MerakSchemeLibrary() {}

  public static NativeLibrary create(MerakRuntimeHolder holder) {
    Objects.requireNonNull(holder, "holder");
    Map<String, NativeLibrary.Function> fns = new LinkedHashMap<>();

    fns.put(
        "merak-graph-builder",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> List.of(BUILDER_TYPE.wrap(new GraphDraft(expectString(args.get(0), "name"))))));

    fns.put(
        "merak-add-node",
        new NativeLibrary.Function(
            3,
            3,
            (args, span) -> {
              GraphDraft draft = unwrap(BUILDER_TYPE, args.get(0), "merak-graph-builder");
              String id = expectString(args.get(1), "node-id");
              Supplier<? extends Task> factory = resolveNodeFactory(holder, id, args.get(2));
              draft.nodes.put(id, factory);
              draft.dependencies.computeIfAbsent(id, k -> new ArrayList<>());
              return List.of(args.get(0));
            }));

    fns.put(
        "merak-add-edge",
        new NativeLibrary.Function(
            3,
            3,
            (args, span) -> {
              GraphDraft draft = unwrap(BUILDER_TYPE, args.get(0), "merak-graph-builder");
              String from = expectString(args.get(1), "from");
              String to = expectString(args.get(2), "to");
              draft.dependencies.computeIfAbsent(to, k -> new ArrayList<>()).add(from);
              return List.of(args.get(0));
            }));

    fns.put(
        "merak-build-graph",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              GraphDraft draft = unwrap(BUILDER_TYPE, args.get(0), "merak-graph-builder");
              ActorAgentGraph.Builder gb = ActorAgentGraph.builder();
              for (Map.Entry<String, Supplier<? extends Task>> e : draft.nodes.entrySet()) {
                List<String> deps = draft.dependencies.getOrDefault(e.getKey(), List.of());
                gb.node(e.getKey(), List.copyOf(deps), e.getValue());
              }
              ActorAgentGraph built = gb.build();
              holder.registerGraph(draft.name, built);
              return List.of(GRAPH_TYPE.wrap(new NamedGraph(draft.name, built)));
            }));

    fns.put(
        "merak-graph-lookup",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              String name = expectString(args.get(0), "graph-name");
              return List.of(
                  holder
                      .findGraph(name)
                      .<Value>map(g -> GRAPH_TYPE.wrap(new NamedGraph(name, g)))
                      .orElse(Value.FALSE));
            }));

    fns.put(
        "merak-graph-run",
        NativeLibrary.Function.asynchronous(
            2,
            3,
            (ctx, args) -> {
              NamedGraph ng = unwrap(GRAPH_TYPE, args.get(0), "merak-graph");
              Map<String, Object> inputs = SchemeValueCodec.toMap(args.get(1));
              Duration timeout = args.size() >= 3 ? Duration.ofMillis(expectPositiveLong(args.get(2))) : Duration.ofSeconds(10);
              return runGraphAsync(ctx, holder, ng, inputs, timeout);
            }));

    fns.put(
        "merak-agent-lookup",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              String name = expectString(args.get(0), "agent-name");
              return List.of(
                  holder.findAgent(name).isPresent() ? AGENT_TYPE.wrap(new AgentRef(name)) : Value.FALSE);
            }));

    fns.put(
        "merak-agent-invoke",
        NativeLibrary.Function.asynchronous(
            2,
            3,
            (ctx, args) -> {
              AgentRef ref = unwrap(AGENT_TYPE, args.get(0), "merak-agent");
              Map<String, Object> input =
                  args.get(1) instanceof Value.Str s
                      ? Map.of("input", s.text())
                      : SchemeValueCodec.toMap(args.get(1));
              Duration timeout = args.size() >= 3 ? Duration.ofMillis(expectPositiveLong(args.get(2))) : Duration.ofSeconds(10);
              return invokeAgentAsync(ctx, holder, ref, input, timeout);
            }));

    return new NativeLibrary(LIBRARY_NAME, List.of(BigInteger.ONE), fns);
  }

  private static HostOutcome runGraphAsync(
      HostCallContext ctx,
      MerakRuntimeHolder holder,
      NamedGraph ng,
      Map<String, Object> inputs,
      Duration timeout) {
    CompletableFuture<MerakJobResult> future =
        holder.runGraph(ng.name(), ng.graph(), inputs, timeout).toCompletableFuture();
    PendingToken token = ctx.pending(timeout, () -> future.cancel(true), () -> {});
    future.whenComplete((result, error) -> {
      if (error != null) {
        token.fail(asHostError(error, ctx.source));
        return;
      }
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("status", result.status().name());
      out.put("succeed", result.isSucceed());
      Map<String, Object> nodeOutputs = new LinkedHashMap<>();
      for (Map.Entry<String, Values> e : result.outputs().entrySet()) {
        nodeOutputs.put(e.getKey(), e.getValue().asMap());
      }
      out.put("outputs", nodeOutputs);
      out.put("result", result.result().asMap());
      if (result.cause() != null) out.put("error", result.cause().getMessage());
      token.succeed(List.of(SchemeValueCodec.toScheme(out)));
    });
    return HostOutcome.pending(token);
  }

  private static HostOutcome invokeAgentAsync(
      HostCallContext ctx,
      MerakRuntimeHolder holder,
      AgentRef ref,
      Map<String, Object> input,
      Duration timeout) {
    CompletableFuture<Map<String, Object>> future =
        holder.invokeAgent(ref.name(), input).toCompletableFuture();
    PendingToken token = ctx.pending(timeout, () -> future.cancel(true), () -> {});
    future.whenComplete((res, error) -> {
      if (error != null) token.fail(asHostError(error, ctx.source));
      else token.succeed(List.of(SchemeValueCodec.toScheme(res == null ? Map.of() : res)));
    });
    return HostOutcome.pending(token);
  }

  private static Supplier<? extends Task> resolveNodeFactory(
      MerakRuntimeHolder holder, String nodeId, Value specVal) {
    if (specVal instanceof Value.Str sourceStr) {
      String src = sourceStr.text();
      return () -> new SchemeTask(nodeId + ".ss", src, holder.schemePool());
    }
    Map<String, Object> spec = SchemeValueCodec.toMap(specVal);
    String type = String.valueOf(spec.getOrDefault("type", "scheme")).toLowerCase();
    return switch (type) {
      case "scheme" -> {
        String source = requireString(spec.get("source"), "node.source");
        yield () -> new SchemeTask(nodeId + ".ss", source, holder.schemePool());
      }
      case "scheme-file" -> {
        String path = requireString(spec.get("path"), "node.path");
        String source;
        try {
          source = Files.readString(Path.of(path), StandardCharsets.UTF_8);
        } catch (IOException err) {
          throw new IllegalArgumentException("Failed to read Scheme node file: " + path, err);
        }
        yield () -> new SchemeTask(path, source, holder.schemePool());
      }
      case "java-node" -> {
        String ref = requireString(spec.get("ref"), "node.ref");
        yield holder
            .findJavaNode(ref)
            .orElseThrow(() -> new IllegalArgumentException("Unknown registered Java node: " + ref));
      }
      default -> throw new IllegalArgumentException("Unsupported node type: " + type);
    };
  }

  private static Source.Error asHostError(Throwable err, Source.Span span) {
    Throwable cause = err.getCause() != null ? err.getCause() : err;
    Source.Error failure = new Source.Error("host", "Merak operation failed: " + cause.getMessage(), span);
    failure.initCause(cause);
    return failure;
  }

  private static <T> T unwrap(Value.HostType<T> type, Value value, String expected) {
    if (!type.accepts(value)) throw new IllegalArgumentException("Expected " + expected);
    return type.unwrap(value);
  }

  private static String expectString(Value value, String label) {
    if (value instanceof Value.Str s) return s.text();
    throw new IllegalArgumentException(label + " must be a string");
  }

  private static long expectPositiveLong(Value value) {
    if (value instanceof Value.Int n) {
      long v = n.value.longValueExact();
      if (v > 0) return v;
    }
    throw new IllegalArgumentException("timeout-ms must be a positive exact integer");
  }

  private static String requireString(Object obj, String label) {
    if (obj == null) throw new IllegalArgumentException("Missing required field: " + label);
    return String.valueOf(obj);
  }
}
