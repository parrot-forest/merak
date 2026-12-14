package merak.scheme;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import merak.api.Task;
import merak.graph.ActorAgentGraph;
import merak.graph.GraphDocument;
import merak.graph.GraphPatch;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;

/**
 * Tiered Scheme configuration loader for Merak DAGs supporting L0 pure-data {@code .sexp} configs
 * ({@link #loadDatum}) and L1 restricted computable {@code .ss} DSL configs ({@link #evalConfig})
 * with inline {@code scheme-ast} node compilation and deterministic SHA-256 snapshots.
 */
public final class SchemeGraphConfigLoader {

  public record CanonicalSnapshot(String canonicalSexp, String sha256) {}

  private SchemeGraphConfigLoader() {}

  /** L0 DATA_ONLY: loads a static S-Expression DAG config with zero code evaluation. */
  public static ActorAgentGraph loadDatum(String name, String sexpText, MerakRuntimeHolder holder) {
    Objects.requireNonNull(sexpText, "sexpText");
    Value datum = Reader.readDatum(name, sexpText, EngineSecurityPolicy.dataOnly().resourceLimits());
    return buildFromSpecValue(datum, holder);
  }

  public static ActorAgentGraph loadDatum(Path file, MerakRuntimeHolder holder) throws IOException {
    return loadDatum(file.getFileName().toString(), Files.readString(file, StandardCharsets.UTF_8), holder);
  }

  /** L1 RESTRICTED_PURE: evaluates a computable Scheme graph DSL under {@link EngineSecurityPolicy}. */
  public static ActorAgentGraph evalConfig(
      String name, String schemeSource, EngineSecurityPolicy policy, MerakRuntimeHolder holder) {
    EngineSecurityPolicy effective = policy == null ? EngineSecurityPolicy.restrictedPure() : policy;
    Engine.Result evaluated = Engine.evaluateRestricted(name, schemeSource, effective);
    return buildFromSpecValue(evaluated.value, holder);
  }

  public static ActorAgentGraph evalConfig(
      Path file, EngineSecurityPolicy policy, MerakRuntimeHolder holder) throws IOException {
    return evalConfig(
        file.getFileName().toString(), Files.readString(file, StandardCharsets.UTF_8), policy, holder);
  }

  /** L0 DATA_ONLY: parses a full schemaVersion=1 {@link GraphDocument} backed by shared {@code GraphDocumentCompiler}. */
  public static GraphDocument loadDocument(String sexpText) {
    return GraphDocument.parse(sexpText, SchemeGraphCodec.dataOnly());
  }

  /** L1 RESTRICTED_PURE: evaluates a Scheme DSL into a full schemaVersion=1 {@link GraphDocument}. */
  public static GraphDocument evalDocument(String schemeSource, EngineSecurityPolicy policy) {
    SchemeGraphCodec codec =
        policy == null ? SchemeGraphCodec.restrictedPure() : SchemeGraphCodec.withPolicy(policy);
    return GraphDocument.parse(schemeSource, codec);
  }

  /** L0 DATA_ONLY: parses a structural {@link GraphPatch} from pure S-Expression text. */
  public static GraphPatch loadPatch(String sexpText) {
    return GraphPatch.parse(sexpText, SchemeGraphCodec.dataOnly());
  }

  /** L1 RESTRICTED_PURE: evaluates a Scheme DSL into a structural {@link GraphPatch}. */
  public static GraphPatch evalPatch(String schemeSource, EngineSecurityPolicy policy) {
    SchemeGraphCodec codec =
        policy == null ? SchemeGraphCodec.restrictedPure() : SchemeGraphCodec.withPolicy(policy);
    return GraphPatch.parse(schemeSource, codec);
  }

  /** Evaluates a graph config DSL and produces an auditable canonical S-Expr snapshot + SHA-256. */
  public static CanonicalSnapshot snapshot(String name, String schemeSource, EngineSecurityPolicy policy) {
    EngineSecurityPolicy effective = policy == null ? EngineSecurityPolicy.restrictedPure() : policy;
    Engine.Result evaluated = Engine.evaluateRestricted(name, schemeSource, effective);
    String rendered = Printer.render(evaluated.value, false);
    return new CanonicalSnapshot(rendered, sha256Hex(rendered));
  }

  /** Renders a proper list of top-level Scheme forms into canonical R6RS source text. */
  public static String renderAstForms(Value astForms) {
    if (!(astForms instanceof Value.Pair)) {
      throw new IllegalArgumentException("scheme-ast expects a non-empty list of top-level Scheme forms");
    }
    StringBuilder sb = new StringBuilder();
    Value cursor = astForms;
    while (cursor instanceof Value.Pair pair) {
      sb.append(Printer.render(pair.car(), false)).append('\n');
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw new IllegalArgumentException("scheme-ast must be a proper list of forms");
    }
    return sb.toString();
  }

  static ActorAgentGraph buildFromSpecValue(Value specVal, MerakRuntimeHolder holder) {
    Map<String, Value> rawTop = toRawAlist(specVal);
    Map<String, Object> spec = SchemeValueCodec.toMap(specVal);
    String graphName = requireString(spec.get("name"), "spec.name");

    Map<String, Supplier<? extends Task>> nodeFactories = new LinkedHashMap<>();
    Map<String, List<String>> deps = new LinkedHashMap<>();

    Value rawNodes = rawTop.get("nodes");
    if (!(rawNodes instanceof Value.Pair)) {
      throw new IllegalArgumentException("spec.nodes must be a non-empty list");
    }
    Value nCursor = rawNodes;
    while (nCursor instanceof Value.Pair pair) {
      Value nodeVal = pair.car();
      Map<String, Value> rawNode = toRawAlist(nodeVal);
      Map<String, Object> nodeMap = SchemeValueCodec.toMap(nodeVal);
      String id = requireString(nodeMap.get("id"), "node.id");
      String type = String.valueOf(nodeMap.getOrDefault("type", "scheme")).toLowerCase();
      Supplier<? extends Task> factory = switch (type) {
        case "scheme" -> {
          String src = requireString(nodeMap.get("source"), "node.source");
          yield () -> new SchemeTask(id + ".ss", src, holder.schemePool());
        }
        case "scheme-ast" -> {
          String src = renderAstForms(rawNode.get("ast"));
          yield () -> new SchemeTask(id + ".ss", src, holder.schemePool());
        }
        case "scheme-file" -> {
          String p = requireString(nodeMap.get("path"), "node.path");
          String src;
          try {
            src = Files.readString(Path.of(p), StandardCharsets.UTF_8);
          } catch (IOException err) {
            throw new IllegalArgumentException("Failed to read Scheme node file: " + p, err);
          }
          yield () -> new SchemeTask(p, src, holder.schemePool());
        }
        case "java-node" -> {
          String ref = requireString(nodeMap.get("ref"), "node.ref");
          yield holder.findJavaNode(ref)
              .orElseThrow(() -> new IllegalArgumentException("Unknown registered Java node: " + ref));
        }
        default -> throw new IllegalArgumentException("Unsupported node type: " + type);
      };
      nodeFactories.put(id, factory);
      deps.computeIfAbsent(id, k -> new ArrayList<>());
      nCursor = pair.cdr();
    }

    Value rawEdges = rawTop.get("edges");
    if (rawEdges instanceof Value.Pair) {
      Value eCursor = rawEdges;
      while (eCursor instanceof Value.Pair pair) {
        Map<String, Object> edge = SchemeValueCodec.toMap(pair.car());
        String from = requireString(edge.get("from"), "edge.from");
        String to = requireString(edge.get("to"), "edge.to");
        deps.computeIfAbsent(to, k -> new ArrayList<>()).add(from);
        eCursor = pair.cdr();
      }
    }

    ActorAgentGraph.Builder gb = ActorAgentGraph.builder();
    for (Map.Entry<String, Supplier<? extends Task>> entry : nodeFactories.entrySet()) {
      gb.node(entry.getKey(), List.copyOf(deps.getOrDefault(entry.getKey(), List.of())), entry.getValue());
    }
    ActorAgentGraph built = gb.build();
    holder.registerGraph(graphName, built);
    return built;
  }

  private static Map<String, Value> toRawAlist(Value value) {
    Map<String, Value> map = new LinkedHashMap<>();
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) {
        throw new IllegalArgumentException("Expected alist entry pair");
      }
      map.put(SchemeValueCodec.asKey(entry.car()), entry.cdr());
      cursor = pair.cdr();
    }
    return map;
  }

  private static String requireString(Object obj, String label) {
    if (obj == null) throw new IllegalArgumentException("Missing required field: " + label);
    return String.valueOf(obj);
  }

  private static String sha256Hex(String text) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception err) {
      throw new IllegalStateException(err);
    }
  }
}
