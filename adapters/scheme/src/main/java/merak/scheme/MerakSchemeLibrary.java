package merak.scheme;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import merak.agent.team.DynamicTeamCoordinator;
import merak.agent.team.TeamTopologySpec;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.GraphPatch;
import parrot.lang.scheme.HostCallContext;
import parrot.lang.scheme.HostOutcome;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.PendingToken;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Source;
import parrot.lang.scheme.Value;

/**
 * Exposes full Merak graph construction (both fluent builder and full {@link SchemeGraphParser} /
 * {@link merak.graph.GraphDocument} / {@link GraphPatch} compilation), execution, async run
 * lifecycle ({@code submit} / {@code cancel} / {@code signal}), Agent invocation, and
 * {@link DynamicTeamCoordinator} execution as the standard Scheme library {@code (merak)}.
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

    // --- Fluent graph builder (backward-compatible) ---
    fns.put(
        "merak-graph-builder",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) ->
                List.of(BUILDER_TYPE.wrap(new GraphDraft(expectString(args.get(0), "name"))))));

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

    // --- Full GraphDocumentCompiler / SchemeGraphParser parity (Gap #2) ---
    fns.put(
        "merak-graph-parse",
        new NativeLibrary.Function(
            2,
            2,
            (args, span) -> {
              String name = expectString(args.get(0), "graph-name");
              String sexp =
                  args.get(1) instanceof Value.Str str
                      ? str.text()
                      : Printer.render(args.get(1), false);
              SchemeGraphParser parser = new SchemeGraphParser(holder.taskRegistry());
              ActorAgentGraph built = parser.parseDatum(sexp);
              holder.registerGraph(name, built);
              return List.of(GRAPH_TYPE.wrap(new NamedGraph(name, built)));
            }));

    fns.put(
        "merak-graph-patch",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              String sexp =
                  args.get(0) instanceof Value.Str str
                      ? str.text()
                      : Printer.render(args.get(0), false);
              SchemeGraphParser parser = new SchemeGraphParser(holder.taskRegistry());
              GraphPatch patch = parser.parsePatchDatum(sexp);
              Map<String, Object> summary = new LinkedHashMap<>();
              summary.put("contentHash", patch.contentHash());
              summary.put("operationCount", patch.operationCount());
              summary.put("documentBytes", patch.documentBytes());
              return List.of(SchemeValueCodec.toScheme(summary));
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
              Duration timeout =
                  args.size() >= 3
                      ? Duration.ofMillis(expectPositiveLong(args.get(2)))
                      : Duration.ofSeconds(10);
              return runGraphAsync(ctx, holder, ng, inputs, timeout);
            }));

    fns.put(
        "merak-graph-submit",
        new NativeLibrary.Function(
            2,
            3,
            (args, span) -> {
              NamedGraph ng = unwrap(GRAPH_TYPE, args.get(0), "merak-graph");
              Map<String, Object> inputs = SchemeValueCodec.toMap(args.get(1));
              Duration timeout =
                  args.size() >= 3
                      ? Duration.ofMillis(expectPositiveLong(args.get(2)))
                      : Duration.ofSeconds(30);
              String runId = holder.submitGraphHandle(ng.name(), ng.graph(), inputs, timeout);
              return List.of(new Value.Str(runId, false));
            }));

    fns.put(
        "merak-run-cancel",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              String runId = expectString(args.get(0), "run-id");
              return List.of(Value.bool(holder.cancelRun(runId)));
            }));

    fns.put(
        "merak-run-signal",
        NativeLibrary.Function.asynchronous(
            2,
            3,
            (ctx, args) -> {
              String runId = expectString(args.get(0), "run-id");
              String eventKey = expectString(args.get(1), "event-key");
              Map<String, Object> payload =
                  args.size() >= 3 ? SchemeValueCodec.toMap(args.get(2)) : Map.of();
              CompletableFuture<?> fut = holder.signalRun(runId, eventKey, payload).toCompletableFuture();
              PendingToken token = ctx.pending(Duration.ofSeconds(10), () -> fut.cancel(true), () -> {});
              fut.whenComplete(
                  (receipt, err) -> {
                    if (err != null) token.fail(asHostError(err, ctx.source));
                    else token.succeed(List.of(Value.TRUE));
                  });
              return HostOutcome.pending(token);
            }));

    // --- Agent & DynamicTeamCoordinator invocation ---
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
              Duration timeout =
                  args.size() >= 3
                      ? Duration.ofMillis(expectPositiveLong(args.get(2)))
                      : Duration.ofSeconds(10);
              return invokeAgentAsync(ctx, holder, ref, input, timeout);
            }));

    fns.put(
        "merak-team-run",
        NativeLibrary.Function.asynchronous(
            2,
            3,
            (ctx, args) -> {
              String teamName = expectString(args.get(0), "team-name");
              Map<String, Object> topoMap = SchemeValueCodec.toMap(args.get(1));
              Duration timeout =
                  args.size() >= 3
                      ? Duration.ofMillis(expectPositiveLong(args.get(2)))
                      : Duration.ofSeconds(30);
              return runTeamAsync(ctx, holder, teamName, topoMap, timeout);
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
    future.whenComplete(
        (result, error) -> {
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
    future.whenComplete(
        (res, error) -> {
          if (error != null) token.fail(asHostError(error, ctx.source));
          else token.succeed(List.of(SchemeValueCodec.toScheme(res == null ? Map.of() : res)));
        });
    return HostOutcome.pending(token);
  }

  private static HostOutcome runTeamAsync(
      HostCallContext ctx,
      MerakRuntimeHolder holder,
      String teamName,
      Map<String, Object> topoMap,
      Duration timeout) {
    DynamicTeamCoordinator coordinator =
        holder
            .findTeam(teamName)
            .orElseThrow(() -> new IllegalArgumentException("Unknown registered team: " + teamName));
    TeamTopologySpec spec = TeamTopologySpec.fromValues(Values.copyOf(topoMap));
    CompletableFuture<DynamicTeamCoordinator.TeamExecutionResult> future =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return coordinator.execute(holder.engine(), "scheme-host", spec, 0, timeout);
              } catch (Exception err) {
                throw new java.util.concurrent.CompletionException(err);
              }
            });
    PendingToken token = ctx.pending(timeout, () -> future.cancel(true), () -> {});
    future.whenComplete(
        (res, err) -> {
          if (err != null) {
            token.fail(asHostError(err, ctx.source));
            return;
          }
          Map<String, Object> out = new LinkedHashMap<>();
          out.put("topologyId", res.topologyId());
          out.put("succeed", res.succeed());
          Map<String, Object> members = new LinkedHashMap<>();
          res.memberOutputs().forEach((k, v) -> members.put(k, v.asMap()));
          out.put("members", members);
          if (res.cause() != null) out.put("error", res.cause().getMessage());
          token.succeed(List.of(SchemeValueCodec.toScheme(out)));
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
        String source =
            MerakRuntimeHolder.readConfinedScript(holder.allowedScriptDirectory().orElse(null), path);
        yield () -> new SchemeTask(nodeId + ".ss", source, holder.schemePool());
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
    Source.Error failure =
        new Source.Error("host", "Merak operation failed: " + cause.getMessage(), span);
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
