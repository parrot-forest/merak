package merak.scheme;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import merak.api.GraphEvolutionException;
import merak.api.Values;
import merak.graph.GraphCompilerLimits;
import merak.graph.GraphDefinitionException;
import merak.graph.GraphDocument;
import merak.graph.GraphDocumentCodec;
import merak.graph.GraphPatch;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;

/**
 * Format-specific Scheme R6RS / S-Expression frontend implementing {@link GraphDocumentCodec} for
 * Merak's shared {@link merak.graph.GraphDocumentCompiler}.
 *
 * <p>Supports two tiered evaluation modes:
 * <ul>
 *   <li><b>L0 {@code DATA_ONLY}</b> ({@link #dataOnly()}): pure S-Expression datum parsing via
 *       {@link Reader#readDatum} with zero code evaluation;</li>
 *   <li><b>L1 {@code RESTRICTED_PURE}</b> ({@link #restrictedPure()} / {@link #withPolicy}):
 *       computable Scheme DSL evaluated under {@link EngineSecurityPolicy} so graphs, fan-outs,
 *       loops, policies, and patches can be generated programmatically with full sandbox safety.</li>
 * </ul>
 *
 * <p>Accepts both idiomatic Scheme kebab-case (e.g. {@code schema-version}, {@code depends-on},
 * {@code execution-policy}, {@code fan-outs}) and JSON camelCase interchangeably on Merak
 * structural keys while preserving user-defined keys (inside {@code config}, {@code inputBindings},
 * {@code outputMapping}, {@code ports}, {@code fanOuts}, {@code loops}, {@code inputSchema},
 * {@code outputSchema}, and {@code reconnect}) verbatim.
 */
public final class SchemeGraphCodec implements GraphDocumentCodec {
  private static final BigInteger MIN_INT = BigInteger.valueOf(Integer.MIN_VALUE);
  private static final BigInteger MAX_INT = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger MIN_LONG = BigInteger.valueOf(Long.MIN_VALUE);
  private static final BigInteger MAX_LONG = BigInteger.valueOf(Long.MAX_VALUE);

  private static final SchemeGraphCodec DATA_ONLY = new SchemeGraphCodec(Mode.DATA_ONLY, null);
  private static final SchemeGraphCodec RESTRICTED_PURE =
      new SchemeGraphCodec(Mode.RESTRICTED_DSL, EngineSecurityPolicy.restrictedPure());

  public enum Mode {
    DATA_ONLY,
    RESTRICTED_DSL
  }

  private static final Map<String, String> TOP_GRAPH_KEYS =
      Map.of(
          "schema-version", "schemaVersion",
          "input-schema", "inputSchema",
          "output-mapping", "outputMapping",
          "graph-ref", "graphRef",
          "evolution-regions", "evolutionRegions",
          "document-version", "documentVersion");

  private static final Map<String, String> REGION_KEYS = Map.of("ttl-millis", "ttlMillis");

  private static final Map<String, String> NODE_KEYS =
      Map.of(
          "depends-on", "dependsOn",
          "input-bindings", "inputBindings",
          "output-mapping", "outputMapping",
          "input-schema", "inputSchema",
          "output-schema", "outputSchema",
          "execution-policy", "executionPolicy",
          "fan-outs", "fanOuts",
          "inherit-evolution", "inheritEvolution");

  private static final Map<String, String> POLICY_KEYS =
      Map.of(
          "attempt-timeout-millis", "attemptTimeoutMillis",
          "queue-timeout-millis", "queueTimeoutMillis",
          "execution-profile", "executionProfile");

  private static final Map<String, String> RETRY_KEYS =
      Map.of(
          "max-attempts", "maxAttempts",
          "initial-backoff-millis", "initialBackoffMillis",
          "max-backoff-millis", "maxBackoffMillis",
          "max-elapsed-millis", "maxElapsedMillis",
          "retry-on", "retryOn");

  private static final Map<String, String> CONTROLS_KEYS =
      Map.of("handled-failure-inputs", "handledFailureInputs");

  private static final Map<String, String> FAN_OUT_ITEM_KEYS =
      Map.of("graph-ref", "graphRef", "failure-policy", "failurePolicy");

  private static final Map<String, String> FAN_OUT_LIMIT_KEYS =
      Map.of(
          "max-children", "maxChildren",
          "max-nodes", "maxNodes",
          "max-depth", "maxDepth",
          "max-concurrency", "maxConcurrency",
          "max-input-bytes", "maxInputBytes",
          "max-output-bytes", "maxOutputBytes");

  private static final Map<String, String> LOOP_ITEM_KEYS = Map.of("graph-ref", "graphRef");

  private static final Map<String, String> LOOP_LIMIT_KEYS =
      Map.of(
          "max-iterations", "maxIterations",
          "max-nodes", "maxNodes",
          "max-depth", "maxDepth",
          "max-state-bytes", "maxStateBytes",
          "max-history-entries", "maxHistoryEntries",
          "max-history-bytes", "maxHistoryBytes",
          "max-output-bytes", "maxOutputBytes");

  private static final Map<String, String> GRAPH_REF_KEYS =
      Map.of(
          "graph-id", "graphId",
          "graph-version", "graphVersion",
          "schema-version", "schemaVersion",
          "definition-hash", "definitionHash",
          "handler-version", "handlerVersion");

  private static final Map<String, String> BINDING_FROM_VALUES =
      Map.of("local-output", "localOutput", "local-result", "localResult");

  private static final Map<String, String> PATCH_ROOT_KEYS =
      Map.of("patch-version", "patchVersion");

  private static final Map<String, String> PATCH_OP_VALUES =
      Map.of(
          "add-node", "addNode",
          "replace-node", "replaceNode",
          "remove-node", "removeNode",
          "add-edge", "addEdge",
          "remove-edge", "removeEdge",
          "update-bindings", "updateBindings",
          "replace-region", "replaceRegion");

  private static final Map<String, String> ADJUSTMENT_KEYS =
      Map.of(
          "depends-on", "dependsOn",
          "input-bindings", "inputBindings",
          "output-mapping", "outputMapping",
          "input-schema", "inputSchema",
          "output-schema", "outputSchema");

  private static final Map<String, String> JSON_SCHEMA_KEYS =
      Map.of(
          "additional-properties", "additionalProperties",
          "min-length", "minLength",
          "max-length", "maxLength",
          "min-items", "minItems",
          "max-items", "maxItems",
          "exclusive-minimum", "exclusiveMinimum",
          "exclusive-maximum", "exclusiveMaximum",
          "unique-items", "uniqueItems",
          "min-properties", "minProperties",
          "max-properties", "maxProperties");

  private static final Set<String> JSON_SCHEMA_LIST_KEYS = Set.of("required", "enum", "allOf", "anyOf", "oneOf");

  private final Mode mode;
  private final EngineSecurityPolicy policy;

  private SchemeGraphCodec(Mode mode, EngineSecurityPolicy policy) {
    this.mode = Objects.requireNonNull(mode, "mode");
    this.policy = policy;
  }

  /** L0 DATA_ONLY codec: pure S-Expression parsing with zero code evaluation. */
  public static SchemeGraphCodec dataOnly() {
    return DATA_ONLY;
  }

  /** L1 RESTRICTED_PURE codec: computable Scheme DSL evaluated under restricted pure policy. */
  public static SchemeGraphCodec restrictedPure() {
    return RESTRICTED_PURE;
  }

  /** Custom L1/L2 codec using an explicit {@link EngineSecurityPolicy}. */
  public static SchemeGraphCodec withPolicy(EngineSecurityPolicy policy) {
    Objects.requireNonNull(policy, "policy");
    if (policy.mode() == EngineSecurityPolicy.Mode.DATA_ONLY) {
      return DATA_ONLY;
    }
    return new SchemeGraphCodec(Mode.RESTRICTED_DSL, policy);
  }

  public Mode mode() {
    return mode;
  }

  public EngineSecurityPolicy securityPolicy() {
    return mode == Mode.DATA_ONLY ? EngineSecurityPolicy.dataOnly() : policy;
  }

  @Override
  public String formatName() {
    return "scheme";
  }

  @Override
  public Values decodeGraphValues(String source, GraphCompilerLimits limits) {
    Value datum = evaluateSource("graph.sexp", source, limits);
    Map<String, Object> converted = decodeGraphObject(datum, "", 0, limits);
    return Values.copyOf(converted);
  }

  @Override
  public Values decodeEnvelopeValues(String source, GraphCompilerLimits limits) {
    Value datum = evaluateSource("document.sexp", source, limits);
    Map<String, Value> raw = readAlist(datum, "", TOP_GRAPH_KEYS, limits);
    if (raw.containsKey("documentVersion")) {
      Map<String, Object> env = new LinkedHashMap<>();
      for (Map.Entry<String, Value> entry : raw.entrySet()) {
        String key = entry.getKey();
        if ("graph".equals(key)) {
          env.put("graph", decodeGraphObject(entry.getValue(), "/graph", 1, limits));
        } else {
          env.put(key, decodeScalarOrGeneric(entry.getValue(), "/" + key, 1, limits));
        }
      }
      return Values.copyOf(env);
    }
    return Values.copyOf(decodeGraphObject(datum, "", 0, limits));
  }

  @Override
  public Values decodePatchValues(String source, GraphCompilerLimits limits) {
    Value datum = evaluateSource("patch.sexp", source, limits);
    return Values.copyOf(decodePatchObject(datum, "", 0, limits));
  }

  /** Evaluates a Scheme graph/document/patch source into a raw Scheme {@link Value} datum. */
  public Value evaluateSource(String name, String source, GraphCompilerLimits limits) {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(limits, "limits");
    if (source.length() > limits.maxDocumentBytes()
        || source.getBytes(StandardCharsets.UTF_8).length > limits.maxDocumentBytes()) {
      throw limit("", "Scheme document exceeds UTF-8 byte limit");
    }
    try {
      if (mode == Mode.DATA_ONLY) {
        return Reader.readDatum(name, source, EngineSecurityPolicy.dataOnly().resourceLimits());
      }
      Engine.Result res = Engine.evaluateRestricted(name, source, policy);
      return res.value;
    } catch (GraphDefinitionException err) {
      throw err;
    } catch (RuntimeException err) {
      String msg = err.getMessage() == null ? err.toString() : err.getMessage();
      if (msg.toLowerCase().contains("limit") || msg.toLowerCase().contains("depth")) {
        throw limit("", "Scheme parser or evaluation limit exceeded: " + msg);
      }
      throw invalid("", "Invalid Scheme graph document: " + msg);
    }
  }

  /** Convenience helper: decode a {@link GraphDocument} directly from Scheme text. */
  public GraphDocument parseDocument(String source) {
    return decodeDocument(source, GraphCompilerLimits.defaults());
  }

  /** Convenience helper: decode a {@link GraphPatch} directly from Scheme text. */
  public GraphPatch parsePatch(String source) {
    return decodePatch(source, GraphCompilerLimits.defaults());
  }

  // ==================== Graph Object Decoding ====================

  private Map<String, Object> decodeGraphObject(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, TOP_GRAPH_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String key = entry.getKey();
      String childPath = path + "/" + key;
      Value v = entry.getValue();
      switch (key) {
        case "nodes" -> out.put(key, decodeNodeList(v, childPath, depth + 1, limits));
        case "evolutionRegions" -> out.put(key, decodeRegionList(v, childPath, depth + 1, limits));
        case "inputSchema" -> out.put(key, decodeJsonSchema(v, childPath, depth + 1, limits));
        case "outputMapping" -> out.put(key, decodeBindingsMap(v, childPath, depth + 1, limits));
        case "graphRef" -> out.put(key, decodeGraphRef(v, childPath, depth + 1, limits));
        default -> out.put(key, decodeScalarOrGeneric(v, childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private List<Object> decodeRegionList(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    List<Value> items = readList(value, path);
    List<Object> out = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
      String itemPath = path + "/" + i;
      Map<String, Value> raw = readAlist(items.get(i), itemPath, REGION_KEYS, limits);
      Map<String, Object> region = new LinkedHashMap<>();
      for (Map.Entry<String, Value> e : raw.entrySet()) {
        String k = e.getKey();
        if ("members".equals(k)) {
          region.put(k, decodeStringOrScalarList(e.getValue(), itemPath + "/members", depth + 2, limits));
        } else {
          region.put(k, decodeScalarOrGeneric(e.getValue(), itemPath + "/" + k, depth + 2, limits));
        }
      }
      out.add(region);
    }
    return out;
  }

  private List<Object> decodeNodeList(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    List<Value> items = readList(value, path);
    List<Object> out = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
      out.add(decodeNodeObject(items.get(i), path + "/" + i, depth + 1, limits));
    }
    return out;
  }

  private Map<String, Object> decodeNodeObject(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, NODE_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String key = entry.getKey();
      String childPath = path + "/" + key;
      Value v = entry.getValue();
      switch (key) {
        case "dependsOn" -> out.put(key, decodeStringOrScalarList(v, childPath, depth + 1, limits));
        case "tasks" -> out.put(key, decodeTaskList(v, childPath, depth + 1, limits));
        case "inputBindings", "outputMapping" ->
            out.put(key, decodeBindingsMap(v, childPath, depth + 1, limits));
        case "inputSchema", "outputSchema" ->
            out.put(key, decodeJsonSchema(v, childPath, depth + 1, limits));
        case "executionPolicy" -> out.put(key, decodePolicy(v, childPath, depth + 1, limits));
        case "controls" -> out.put(key, decodeControls(v, childPath, depth + 1, limits));
        case "fanOuts" -> out.put(key, decodeFanOuts(v, childPath, depth + 1, limits));
        case "loops" -> out.put(key, decodeLoops(v, childPath, depth + 1, limits));
        default -> out.put(key, decodeScalarOrGeneric(v, childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private List<Object> decodeTaskList(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    List<Value> items = readList(value, path);
    List<Object> out = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
      out.add(decodeTaskObject(items.get(i), path + "/" + i, depth + 1, limits));
    }
    return out;
  }

  /**
   * Decodes a task entry, supporting BOTH standard versioned tasks
   * ({@code ((type . "...") (version . "...") (config . ...))}) AND Lisp inline code-as-data sugar
   * ({@code ((scheme-ast (define (run ctx) ...)))} or {@code ((scheme "(define (run ctx) ...)"))}
   * desugared into versioned {@code scheme.eval} v{@code 1}).
   */
  private Map<String, Object> decodeTaskObject(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);

    // Inline Scheme AST or inline Scheme source sugar -> versioned scheme.eval v1
    if (raw.containsKey("scheme-ast") || raw.containsKey("scheme")) {
      boolean hasAst = raw.containsKey("scheme-ast");
      boolean hasSrc = raw.containsKey("scheme");
      if (hasAst && hasSrc) {
        throw invalid(path, "Task cannot specify both scheme-ast and scheme");
      }
      for (String k : raw.keySet()) {
        if (!Set.of("scheme-ast", "scheme", "name", "version").contains(k)) {
          throw invalid(path + "/" + k, "Unknown fields on inline Scheme task");
        }
      }
      String source =
          hasAst
              ? renderAstForms(raw.get("scheme-ast"), path + "/scheme-ast")
              : requireString(raw.get("scheme"), path + "/scheme");
      String version =
          raw.containsKey("version")
              ? requireString(raw.get("version"), path + "/version")
              : SchemeTaskRegistry.SCHEME_EVAL_VERSION;
      Map<String, Object> cfg = new LinkedHashMap<>();
      cfg.put("source", source);
      if (raw.containsKey("name")) {
        cfg.put("name", requireString(raw.get("name"), path + "/name"));
      }
      Map<String, Object> desugared = new LinkedHashMap<>();
      desugared.put("type", SchemeTaskRegistry.SCHEME_EVAL_TYPE);
      desugared.put("version", version);
      desugared.put("config", cfg);
      return desugared;
    }

    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String key = entry.getKey();
      String childPath = path + "/" + key;
      if ("config".equals(key)) {
        out.put("config", decodeMapPreservingKeys(entry.getValue(), childPath, depth + 1, limits));
      } else {
        out.put(key, decodeScalarOrGeneric(entry.getValue(), childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodeBindingsMap(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String targetKey = entry.getKey();
      String itemPath = path + "/" + targetKey;
      Map<String, Value> itemRaw = readAlist(entry.getValue(), itemPath, Map.of(), limits);
      Map<String, Object> item = new LinkedHashMap<>();
      for (Map.Entry<String, Value> field : itemRaw.entrySet()) {
        String fk = field.getKey();
        Value fv = field.getValue();
        if ("from".equals(fk)) {
          Object decoded = decodeScalarOrGeneric(fv, itemPath + "/from", depth + 2, limits);
          if (decoded instanceof String s) {
            item.put("from", BINDING_FROM_VALUES.getOrDefault(s, s));
          } else {
            item.put("from", decoded);
          }
        } else if ("key".equals(fk) && isNullSymbol(fv)) {
          // Omit null key slot so Values (which disallows null entries) represents default slot cleanly
        } else {
          item.put(fk, decodeScalarOrGeneric(fv, itemPath + "/" + fk, depth + 2, limits));
        }
      }
      out.put(targetKey, item);
    }
    return out;
  }

  private Map<String, Object> decodePolicy(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, POLICY_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      if ("retry".equals(k)) {
        out.put(k, decodeRetry(entry.getValue(), childPath, depth + 1, limits));
      } else {
        out.put(k, decodeScalarOrGeneric(entry.getValue(), childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodeRetry(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, RETRY_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      if ("retryOn".equals(k)) {
        out.put(k, decodeStringOrScalarList(entry.getValue(), childPath, depth + 1, limits));
      } else {
        out.put(k, decodeScalarOrGeneric(entry.getValue(), childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodeControls(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, CONTROLS_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      if ("ports".equals(k)) {
        out.put(k, decodeMapPreservingKeys(entry.getValue(), childPath, depth + 1, limits));
      } else if ("handledFailureInputs".equals(k)) {
        out.put(k, decodeStringOrScalarList(entry.getValue(), childPath, depth + 1, limits));
      } else {
        out.put(k, decodeScalarOrGeneric(entry.getValue(), childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodeFanOuts(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String name = entry.getKey();
      String itemPath = path + "/" + name;
      Map<String, Value> itemRaw = readAlist(entry.getValue(), itemPath, FAN_OUT_ITEM_KEYS, limits);
      Map<String, Object> item = new LinkedHashMap<>();
      for (Map.Entry<String, Value> f : itemRaw.entrySet()) {
        String fk = f.getKey();
        if ("graphRef".equals(fk)) {
          item.put(fk, decodeGraphRef(f.getValue(), itemPath + "/graphRef", depth + 2, limits));
        } else if ("limits".equals(fk)) {
          item.put(fk, decodeSimpleMappedObject(f.getValue(), itemPath + "/limits", FAN_OUT_LIMIT_KEYS, depth + 2, limits));
        } else {
          item.put(fk, decodeScalarOrGeneric(f.getValue(), itemPath + "/" + fk, depth + 2, limits));
        }
      }
      out.put(name, item);
    }
    return out;
  }

  private Map<String, Object> decodeLoops(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String name = entry.getKey();
      String itemPath = path + "/" + name;
      Map<String, Value> itemRaw = readAlist(entry.getValue(), itemPath, LOOP_ITEM_KEYS, limits);
      Map<String, Object> item = new LinkedHashMap<>();
      for (Map.Entry<String, Value> f : itemRaw.entrySet()) {
        String fk = f.getKey();
        if ("graphRef".equals(fk)) {
          item.put(fk, decodeGraphRef(f.getValue(), itemPath + "/graphRef", depth + 2, limits));
        } else if ("limits".equals(fk)) {
          item.put(fk, decodeSimpleMappedObject(f.getValue(), itemPath + "/limits", LOOP_LIMIT_KEYS, depth + 2, limits));
        } else {
          item.put(fk, decodeScalarOrGeneric(f.getValue(), itemPath + "/" + fk, depth + 2, limits));
        }
      }
      out.put(name, item);
    }
    return out;
  }

  private Map<String, Object> decodeGraphRef(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    return decodeSimpleMappedObject(value, path, GRAPH_REF_KEYS, depth, limits);
  }

  private Map<String, Object> decodeJsonSchema(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, JSON_SCHEMA_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      Value v = entry.getValue();
      if ("properties".equals(k)) {
        Map<String, Value> props = readAlist(v, childPath, Map.of(), limits);
        Map<String, Object> decodedProps = new LinkedHashMap<>();
        for (Map.Entry<String, Value> p : props.entrySet()) {
          decodedProps.put(
              p.getKey(),
              decodeJsonSchema(p.getValue(), childPath + "/" + p.getKey(), depth + 2, limits));
        }
        out.put("properties", decodedProps);
      } else if ("items".equals(k)) {
        out.put("items", decodeJsonSchema(v, childPath, depth + 1, limits));
      } else if (JSON_SCHEMA_LIST_KEYS.contains(k)) {
        if (Set.of("allOf", "anyOf", "oneOf").contains(k)) {
          List<Value> subs = readList(v, childPath);
          List<Object> decodedSubs = new ArrayList<>(subs.size());
          for (int i = 0; i < subs.size(); i++) {
            decodedSubs.add(decodeJsonSchema(subs.get(i), childPath + "/" + i, depth + 2, limits));
          }
          out.put(k, decodedSubs);
        } else {
          out.put(k, decodeStringOrScalarList(v, childPath, depth + 1, limits));
        }
      } else {
        out.put(k, decodeScalarOrGeneric(v, childPath, depth + 1, limits));
      }
    }
    return out;
  }

  // ==================== Patch Decoding ====================

  private Map<String, Object> decodePatchObject(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, PATCH_ROOT_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      if ("operations".equals(k)) {
        List<Value> ops = readList(entry.getValue(), childPath);
        List<Object> decodedOps = new ArrayList<>(ops.size());
        for (int i = 0; i < ops.size(); i++) {
          decodedOps.add(decodePatchOperation(ops.get(i), childPath + "/" + i, depth + 2, limits));
        }
        out.put("operations", decodedOps);
      } else {
        out.put(k, decodeScalarOrGeneric(entry.getValue(), childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodePatchOperation(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      Value v = entry.getValue();
      switch (k) {
        case "op" -> {
          Object decoded = decodeScalarOrGeneric(v, childPath, depth + 1, limits);
          if (decoded instanceof String s) {
            out.put("op", PATCH_OP_VALUES.getOrDefault(s, s));
          } else {
            out.put("op", decoded);
          }
        }
        case "node" -> out.put("node", decodeNodeObject(v, childPath, depth + 1, limits));
        case "nodes" -> out.put("nodes", decodeNodeList(v, childPath, depth + 1, limits));
        case "remove" -> out.put("remove", decodeStringOrScalarList(v, childPath, depth + 1, limits));
        case "bindings" -> out.put("bindings", decodeAdjustment(v, childPath, depth + 1, limits));
        case "reconnect" -> {
          Map<String, Value> recRaw = readAlist(v, childPath, Map.of(), limits);
          Map<String, Object> rec = new LinkedHashMap<>();
          for (Map.Entry<String, Value> re : recRaw.entrySet()) {
            rec.put(
                re.getKey(),
                decodeAdjustment(re.getValue(), childPath + "/" + re.getKey(), depth + 2, limits));
          }
          out.put("reconnect", rec);
        }
        default -> out.put(k, decodeScalarOrGeneric(v, childPath, depth + 1, limits));
      }
    }
    return out;
  }

  private Map<String, Object> decodeAdjustment(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, ADJUSTMENT_KEYS, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> entry : raw.entrySet()) {
      String k = entry.getKey();
      String childPath = path + "/" + k;
      Value v = entry.getValue();
      switch (k) {
        case "dependsOn" -> out.put(k, decodeStringOrScalarList(v, childPath, depth + 1, limits));
        case "inputBindings", "outputMapping" ->
            out.put(k, decodeBindingsMap(v, childPath, depth + 1, limits));
        case "inputSchema", "outputSchema" ->
            out.put(k, decodeJsonSchema(v, childPath, depth + 1, limits));
        default -> out.put(k, decodeScalarOrGeneric(v, childPath, depth + 1, limits));
      }
    }
    return out;
  }

  // ==================== Low-level Scheme Value Decoders ====================

  private Map<String, Object> decodeSimpleMappedObject(
      Value value, String path, Map<String, String> keyMap, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, keyMap, limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> e : raw.entrySet()) {
      out.put(e.getKey(), decodeScalarOrGeneric(e.getValue(), path + "/" + e.getKey(), depth + 1, limits));
    }
    return out;
  }

  private Map<String, Object> decodeMapPreservingKeys(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    Map<String, Value> raw = readAlist(value, path, Map.of(), limits);
    Map<String, Object> out = new LinkedHashMap<>();
    for (Map.Entry<String, Value> e : raw.entrySet()) {
      out.put(e.getKey(), decodeScalarOrGeneric(e.getValue(), path + "/" + e.getKey(), depth + 1, limits));
    }
    return out;
  }

  private List<Object> decodeStringOrScalarList(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    List<Value> items = readList(value, path);
    List<Object> out = new ArrayList<>(items.size());
    for (int i = 0; i < items.size(); i++) {
      out.add(decodeScalarOrGeneric(items.get(i), path + "/" + i, depth + 1, limits));
    }
    return out;
  }

  private Object decodeScalarOrGeneric(
      Value value, String path, int depth, GraphCompilerLimits limits) {
    checkDepth(depth, path, limits);
    if (value == null || value == Value.UNSPECIFIED || isNullSymbol(value)) {
      throw invalid(path, "Config and document values must not be null");
    }
    if (value instanceof Value.Bool b) return b.value;
    if (value instanceof Value.Str s) {
      String txt = s.text();
      if (txt.length() > limits.maxStringLength()) throw limit(path, "String length limit exceeded");
      return txt;
    }
    if (value instanceof Value.Sym sym) {
      if (sym.name.length() > limits.maxStringLength()) throw limit(path, "Identifier length limit exceeded");
      return sym.name;
    }
    if (value instanceof Value.Int num) {
      BigInteger bi = num.value;
      if (bi.toString().length() > limits.maxNumberLength()) {
        throw limit(path, "Number length limit exceeded");
      }
      if (bi.compareTo(MIN_INT) >= 0 && bi.compareTo(MAX_INT) <= 0) {
        return bi.intValue();
      }
      if (bi.compareTo(MIN_LONG) >= 0 && bi.compareTo(MAX_LONG) <= 0) {
        return bi.longValue();
      }
      return bi;
    }
    if (value instanceof Value.Real r) {
      if (!Double.isFinite(r.value)) {
        throw invalid(path, "Floating value is outside the finite Double range");
      }
      return r.value;
    }
    if (value instanceof Value.Rat rat) {
      double d = rat.numerator.doubleValue() / rat.denominator.doubleValue();
      if (!Double.isFinite(d)) {
        throw invalid(path, "Rational value is outside the finite Double range");
      }
      return d;
    }
    if (value instanceof Value.Vec vec) {
      List<Object> list = new ArrayList<>(vec.length());
      for (int i = 0; i < vec.length(); i++) {
        list.add(decodeScalarOrGeneric(vec.ref(i), path + "/" + i, depth + 1, limits));
      }
      return list;
    }
    if (value == Value.NIL) {
      return List.of();
    }
    if (value instanceof Value.Pair) {
      if (isStrictAlist(value)) {
        return decodeMapPreservingKeys(value, path, depth, limits);
      }
      List<Value> items = readList(value, path);
      List<Object> list = new ArrayList<>(items.size());
      for (int i = 0; i < items.size(); i++) {
        list.add(decodeScalarOrGeneric(items.get(i), path + "/" + i, depth + 1, limits));
      }
      return list;
    }
    throw invalid(path, "Unsupported Scheme datum type in graph document: " + value.getClass().getSimpleName());
  }

  private Map<String, Value> readAlist(
      Value value, String path, Map<String, String> keyMap, GraphCompilerLimits limits) {
    if (value == Value.NIL) {
      return Map.of();
    }
    if (!(value instanceof Value.Pair)) {
      throw invalid(path, "Expected a Scheme alist object");
    }
    Map<String, Value> map = new LinkedHashMap<>();
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) {
        throw invalid(path, "Expected alist key-value pair");
      }
      String rawKey = extractKey(entry.car(), path, limits);
      String canonicalKey = keyMap.getOrDefault(rawKey, rawKey);
      if (map.containsKey(canonicalKey)) {
        throw invalid(path + "/" + canonicalKey, "Duplicate key in Scheme object: " + canonicalKey);
      }
      map.put(canonicalKey, entry.cdr());
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw invalid(path, "Improper alist tail");
    }
    return map;
  }

  private List<Value> readList(Value value, String path) {
    if (value == Value.NIL) {
      return List.of();
    }
    if (value instanceof Value.Vec vec) {
      List<Value> items = new ArrayList<>(vec.length());
      for (int i = 0; i < vec.length(); i++) items.add(vec.ref(i));
      return items;
    }
    if (!(value instanceof Value.Pair)) {
      throw invalid(path, "Expected a Scheme list or vector");
    }
    List<Value> items = new ArrayList<>();
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      items.add(pair.car());
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw invalid(path, "Expected a proper Scheme list");
    }
    return items;
  }

  private static boolean isStrictAlist(Value value) {
    if (!(value instanceof Value.Pair)) return false;
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) return false;
      Value k = entry.car();
      if (!(k instanceof Value.Sym || k instanceof Value.Str)) return false;
      cursor = pair.cdr();
    }
    return cursor == Value.NIL;
  }

  private static String extractKey(Value keyVal, String path, GraphCompilerLimits limits) {
    String key;
    if (keyVal instanceof Value.Sym sym) {
      key = sym.name;
    } else if (keyVal instanceof Value.Str str) {
      key = str.text();
    } else {
      throw invalid(path, "Expected symbol or string alist key");
    }
    if (key.length() > limits.maxStringLength()) {
      throw limit(path, "Document property limit exceeded");
    }
    return key;
  }

  private static String requireString(Value val, String path) {
    if (val instanceof Value.Str str) return str.text();
    if (val instanceof Value.Sym sym) return sym.name;
    if (val instanceof Value.Pair pair && pair.cdr() == Value.NIL) {
      return requireString(pair.car(), path);
    }
    throw invalid(path, "Expected string value");
  }

  private static String renderAstForms(Value astForms, String path) {
    if (!(astForms instanceof Value.Pair)) {
      throw invalid(path, "scheme-ast expects a non-empty list of top-level Scheme forms");
    }
    StringBuilder sb = new StringBuilder();
    Value cursor = astForms;
    while (cursor instanceof Value.Pair pair) {
      sb.append(Printer.render(pair.car(), false)).append('\n');
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw invalid(path, "scheme-ast must be a proper list of forms");
    }
    return sb.toString();
  }

  private static boolean isNullSymbol(Value value) {
    return value instanceof Value.Sym sym && "null".equals(sym.name);
  }

  private static void checkDepth(int depth, String path, GraphCompilerLimits limits) {
    if (depth >= limits.maxDepth()) {
      throw limit(path, "Document nesting depth limit exceeded");
    }
  }

  private static GraphDefinitionException invalid(String path, String msg) {
    return GraphDefinitionException.invalidDocument(path, msg);
  }

  private static GraphDefinitionException limit(String path, String msg) {
    return GraphDefinitionException.limitExceeded(path, msg);
  }
}
