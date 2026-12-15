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
  public static final int MAX_CONFIG_BYTES = 1024 * 1024;

  public record CanonicalSnapshot(String canonicalSexp, String sha256) {}

  private SchemeGraphConfigLoader() {}

  /** L0 DATA_ONLY: loads a static S-Expression DAG config with zero code evaluation. */
  public static ActorAgentGraph loadDatum(String name, String sexpText, MerakRuntimeHolder holder) {
    Objects.requireNonNull(sexpText, "sexpText");
    checkSize(sexpText, name);
    Value datum = Reader.readDatum(name, sexpText, EngineSecurityPolicy.dataOnly().resourceLimits());
    return buildFromSpecValue(datum, holder, holder.allowedScriptDirectory().orElse(null));
  }

  public static ActorAgentGraph loadDatum(Path file, MerakRuntimeHolder holder) throws IOException {
    Objects.requireNonNull(file, "file");
    long size = Files.size(file);
    if (size > MAX_CONFIG_BYTES) {
      throw new IllegalArgumentException("Config file exceeds max size " + MAX_CONFIG_BYTES + " bytes: " + file);
    }
    String text = Files.readString(file, StandardCharsets.UTF_8);
    Path effectiveBaseDir =
        holder.allowedScriptDirectory().orElse(file.toAbsolutePath().normalize().getParent());
    Value datum =
        Reader.readDatum(file.getFileName().toString(), text, EngineSecurityPolicy.dataOnly().resourceLimits());
    return buildFromSpecValue(datum, holder, effectiveBaseDir);
  }

  /** L1 RESTRICTED_PURE: evaluates a computable Scheme graph DSL under {@link EngineSecurityPolicy}. */
  public static ActorAgentGraph evalConfig(
      String name, String schemeSource, EngineSecurityPolicy policy, MerakRuntimeHolder holder) {
    Objects.requireNonNull(schemeSource, "schemeSource");
    checkSize(schemeSource, name);
    EngineSecurityPolicy effective = policy == null ? EngineSecurityPolicy.restrictedPure() : policy;
    Engine.Result evaluated = Engine.evaluateRestricted(name, schemeSource, effective);
    return buildFromSpecValue(evaluated.value, holder, holder.allowedScriptDirectory().orElse(null));
  }

  public static ActorAgentGraph evalConfig(
      Path file, EngineSecurityPolicy policy, MerakRuntimeHolder holder) throws IOException {
    Objects.requireNonNull(file, "file");
    long size = Files.size(file);
    if (size > MAX_CONFIG_BYTES) {
      throw new IllegalArgumentException("Config file exceeds max size " + MAX_CONFIG_BYTES + " bytes: " + file);
    }
    String source = Files.readString(file, StandardCharsets.UTF_8);
    EngineSecurityPolicy effective = policy == null ? EngineSecurityPolicy.restrictedPure() : policy;
    Engine.Result evaluated = Engine.evaluateRestricted(file.getFileName().toString(), source, effective);
    Path effectiveBaseDir =
        holder.allowedScriptDirectory().orElse(file.toAbsolutePath().normalize().getParent());
    return buildFromSpecValue(evaluated.value, holder, effectiveBaseDir);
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
    Objects.requireNonNull(schemeSource, "schemeSource");
    checkSize(schemeSource, name);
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

  static ActorAgentGraph buildFromSpecValue(
      Value specVal, MerakRuntimeHolder holder, Path allowedScriptBaseDir) {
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
      if (nodeFactories.containsKey(id)) {
        throw new IllegalArgumentException("Duplicate node id: " + id);
      }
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
          String src = MerakRuntimeHolder.readConfinedScript(allowedScriptBaseDir, p);
          yield () -> new SchemeTask(id + ".ss", src, holder.schemePool());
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
    if (nCursor != Value.NIL) {
      throw new IllegalArgumentException("spec.nodes must be a proper list");
    }

    Value rawEdges = rawTop.get("edges");
    if (rawEdges != null && rawEdges != Value.NIL) {
      if (!(rawEdges instanceof Value.Pair)) {
        throw new IllegalArgumentException("spec.edges must be a proper list");
      }
      Value eCursor = rawEdges;
      while (eCursor instanceof Value.Pair pair) {
        Map<String, Object> edge = SchemeValueCodec.toMap(pair.car());
        String from = requireString(edge.get("from"), "edge.from");
        String to = requireString(edge.get("to"), "edge.to");
        if (!nodeFactories.containsKey(from)) {
          throw new IllegalArgumentException("Edge references unknown source node: " + from);
        }
        if (!nodeFactories.containsKey(to)) {
          throw new IllegalArgumentException("Edge references unknown target node: " + to);
        }
        if (from.equals(to)) {
          throw new IllegalArgumentException("Self-loop edge is not permitted: " + from);
        }
        deps.get(to).add(from);
        eCursor = pair.cdr();
      }
      if (eCursor != Value.NIL) {
        throw new IllegalArgumentException("spec.edges must be a proper list");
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

  private static void checkSize(String text, String name) {
    if (text.getBytes(StandardCharsets.UTF_8).length > MAX_CONFIG_BYTES) {
      throw new IllegalArgumentException("Config exceeds max size " + MAX_CONFIG_BYTES + " bytes: " + name);
    }
  }

  private static Map<String, Value> toRawAlist(Value value) {
    if (value != Value.NIL && !(value instanceof Value.Pair)) {
      throw new IllegalArgumentException("Expected alist");
    }
    Map<String, Value> map = new LinkedHashMap<>();
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) {
        throw new IllegalArgumentException("Expected alist entry pair");
      }
      map.put(SchemeValueCodec.asKey(entry.car()), entry.cdr());
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw new IllegalArgumentException("Expected proper alist (no dotted tail)");
    }
    return map;
  }

  private static String requireString(Object obj, String label) {
    if (obj == null) throw new IllegalArgumentException("Missing required field: " + label);
    String s = String.valueOf(obj);
    if (s.isBlank()) throw new IllegalArgumentException("Required field must not be blank: " + label);
    return s;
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
