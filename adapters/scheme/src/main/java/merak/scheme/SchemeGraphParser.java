package merak.scheme;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import merak.graph.ActorAgentGraph;
import merak.graph.GraphCompilerLimits;
import merak.graph.GraphDocument;
import merak.graph.GraphDocumentCompiler;
import merak.graph.GraphPatch;
import merak.graph.GraphRegistry;
import merak.graph.TaskRegistry;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Value;

/**
 * Full-featured Scheme graph parser symmetric with {@link merak.graph.JsonGraphParser}.
 *
 * <p>Delegates 100% of graph validation, schema checking, versioned {@link TaskRegistry} binding,
 * {@code executionPolicy}, {@code controls}, {@code fanOuts}, {@code loops},
 * {@code evolutionRegions}, and {@code graphRef} compilation to the shared format-neutral
 * {@link GraphDocumentCompiler} via {@link SchemeGraphCodec} — zero duplicated compiler logic.
 */
public final class SchemeGraphParser {
  private final GraphDocumentCompiler compiler;
  private final SchemeGraphCodec dslCodec;

  public SchemeGraphParser(TaskRegistry registry) {
    this(registry, GraphCompilerLimits.defaults(), null, EngineSecurityPolicy.restrictedPure());
  }

  public SchemeGraphParser(TaskRegistry registry, GraphCompilerLimits limits) {
    this(registry, limits, null, EngineSecurityPolicy.restrictedPure());
  }

  public SchemeGraphParser(
      TaskRegistry registry, GraphCompilerLimits limits, GraphRegistry graphRegistry) {
    this(registry, limits, graphRegistry, EngineSecurityPolicy.restrictedPure());
  }

  public SchemeGraphParser(
      TaskRegistry registry,
      GraphCompilerLimits limits,
      GraphRegistry graphRegistry,
      EngineSecurityPolicy dslPolicy) {
    this.compiler = new GraphDocumentCompiler(registry, limits, graphRegistry);
    this.dslCodec = SchemeGraphCodec.withPolicy(Objects.requireNonNull(dslPolicy, "dslPolicy"));
  }

  public GraphCompilerLimits limits() {
    return compiler.limits();
  }

  /** L0 DATA_ONLY: parses a pure S-Expression {@code .sexp} graph with zero code evaluation. */
  public ActorAgentGraph parseDatum(String sexp) {
    return compiler.compile(sexp, SchemeGraphCodec.dataOnly());
  }

  public ActorAgentGraph parseDatum(Path file) throws IOException {
    return parseDatum(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** L1 RESTRICTED_PURE: evaluates a computable Scheme {@code .ss} DSL and compiles the resulting graph. */
  public ActorAgentGraph parseDsl(String schemeSource) {
    return compiler.compile(schemeSource, dslCodec);
  }

  public ActorAgentGraph parseDsl(Path file) throws IOException {
    return parseDsl(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** L0 DATA_ONLY: parses a frozen {@link GraphDocument} (bare graph or versioned envelope). */
  public GraphDocument parseDocumentDatum(String sexp) {
    return GraphDocument.parse(sexp, SchemeGraphCodec.dataOnly(), compiler.limits());
  }

  public GraphDocument parseDocumentDatum(Path file) throws IOException {
    return parseDocumentDatum(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** L1 RESTRICTED_PURE: evaluates a Scheme DSL into a frozen {@link GraphDocument} for EvolveGraph/durability. */
  public GraphDocument parseDocumentDsl(String schemeSource) {
    return GraphDocument.parse(schemeSource, dslCodec, compiler.limits());
  }

  public GraphDocument parseDocumentDsl(Path file) throws IOException {
    return parseDocumentDsl(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** L0 DATA_ONLY: parses a frozen {@link GraphPatch} from pure S-Expression text. */
  public GraphPatch parsePatchDatum(String sexp) {
    return GraphPatch.parse(sexp, SchemeGraphCodec.dataOnly(), compiler.limits());
  }

  public GraphPatch parsePatchDatum(Path file) throws IOException {
    return parsePatchDatum(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** L1 RESTRICTED_PURE: evaluates a computable Scheme DSL into a frozen {@link GraphPatch}. */
  public GraphPatch parsePatchDsl(String schemeSource) {
    return GraphPatch.parse(schemeSource, dslCodec, compiler.limits());
  }

  public GraphPatch parsePatchDsl(Path file) throws IOException {
    return parsePatchDsl(Files.readString(file, StandardCharsets.UTF_8));
  }

  /** Evaluates a Scheme DSL into an auditable canonical S-Expression snapshot + SHA-256 digest. */
  public SchemeGraphConfigLoader.CanonicalSnapshot snapshot(String name, String schemeSource) {
    Value evaluated = dslCodec.evaluateSource(name, schemeSource, compiler.limits());
    String rendered = Printer.render(evaluated, false);
    return new SchemeGraphConfigLoader.CanonicalSnapshot(rendered, sha256Hex(rendered));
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
