package merak.scheme;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import merak.api.MerakJobResult;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Source;
import parrot.lang.scheme.Value;

class SchemeGraphConfigLoaderTest {

  @Test
  void merakDatumLibraryRoundTripsDatumsWithoutEval() {
    EngineSecurityPolicy l2 = EngineSecurityPolicy.capabilitySandbox(Set.of(List.of("merak", "datum")));
    try (Engine engine = new Engine(l2, List.of(MerakDatumLibrary.SHARED))) {
      Engine.Result res = engine.evaluate(
          "datum-test.ss",
          "(import (rnrs base) (rnrs lists) (rnrs bytevectors) (merak datum))"
              + "(let* ((raw \"((amount . 1/10) (bytes . #vu8(1 2 3)) ; comment\\n (ok . #t))\")"
              + "       (d (string->datum raw))"
              + "       (s (datum->string d))"
              + "       (d2 (string->datum s)))"
              + "  (list (equal? d d2) (cdr (assq 'amount d2)) (bytevector-length (cdr (assq 'bytes d2)))))");
      List<?> out = (List<?>) SchemeValueCodec.toJava(res.value);
      assertEquals(Boolean.TRUE, out.get(0));
      assertEquals(0.1, (Double) out.get(1), 1e-12);
      assertEquals(3L, out.get(2));

      // Rejects non-string argument to string->datum
      assertThrows(
          RuntimeException.class,
          () -> engine.evaluate("bad.ss", "(import (rnrs base) (merak datum)) (string->datum 42)"));
    }
  }

  @Test
  void loadDatumBuildsAndRunsStaticSexpGraphWithJavaAndSchemeNodes(@TempDir Path dir) throws Exception {
    Path fileNode = dir.resolve("enrich.ss");
    Files.writeString(
        fileNode,
        "(import (rnrs))\n"
            + "(define (execute-node ctx input)\n"
            + "  (let ((base (cdr (assq 'base input))))\n"
            + "    (list (cons 'enriched (+ base 10)))))\n",
        StandardCharsets.UTF_8);

    Path configFile = dir.resolve("static-dag.sexp");
    Files.writeString(
        configFile,
        ";; Static L0 DATA_ONLY DAG config\n"
            + "((name . \"l0-static-dag\")\n"
            + " (nodes . (\n"
            + "   ((id . \"fetch\") (type . \"java-node\") (ref . \"seed-java\"))\n"
            + "   ((id . \"enrich\") (type . \"scheme-file\") (path . \"" + fileNode.toAbsolutePath() + "\"))\n"
            + "   ((id . \"finish\") (type . \"scheme\")\n"
            + "    (source . \"(import (rnrs)) (define (execute-node ctx in) (list (cons 'final (* 2 (cdr (assq 'enriched in))))))\"))))\n"
            + " (edges . (\n"
            + "   ((from . \"fetch\") (to . \"enrich\"))\n"
            + "   ((from . \"enrich\") (to . \"finish\")))))\n",
        StandardCharsets.UTF_8);

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.registerJavaNode("seed-java", () -> (Task) (MerakTaskContext ctx) -> ctx.setOutput("base", 15L));
      ActorAgentGraph graph = SchemeGraphConfigLoader.loadDatum(configFile, holder);
      assertTrue(holder.findGraph("l0-static-dag").isPresent());

      MerakJobResult result = holder.runGraph("l0-static-dag", graph, Map.of(), java.time.Duration.ofSeconds(10))
          .toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertTrue(result.isSucceed());
      assertEquals(50L, result.outputs().get("finish").get("final").orElseThrow());
    }
  }

  @Test
  void evalConfigSupportsMacroGeneratedMultiRegionFanOutFanInAndInlineSchemeAst(@TempDir Path dir)
      throws Exception {
    String dsl =
        "(import (rnrs base) (rnrs lists))\n"
            + "(define regions '(\"us\" \"eu\" \"ap\"))\n"
            + "(define (make-region-node r)\n"
            + "  `((id . ,(string-append \"score-\" r))\n"
            + "    (type . \"scheme-ast\")\n"
            + "    (ast . ((import (rnrs))\n"
            + "            (define (execute-node ctx in)\n"
            + "              (list (cons (string->symbol ,(string-append \"v-\" r))\n"
            + "                          (+ 10 (cdr (assq 'base in))))))))))\n"
            + "(define fan-in-node\n"
            + "  '((id . \"merge\")\n"
            + "    (type . \"scheme-ast\")\n"
            + "    (ast . ((import (rnrs))\n"
            + "            (define (execute-node ctx in)\n"
            + "              (list (cons 'total\n"
            + "                          (+ (cdr (assq 'v-us in))\n"
            + "                             (cdr (assq 'v-eu in))\n"
            + "                             (cdr (assq 'v-ap in))))))))))\n"
            + "`((name . \"multi-region-dag\")\n"
            + "  (nodes . ,(append (map make-region-node regions) (list fan-in-node)))\n"
            + "  (edges . ,(map (lambda (r) `((from . ,(string-append \"score-\" r)) (to . \"merge\"))) regions)))\n";

    Path dslFile = dir.resolve("multi-region.ss");
    Files.writeString(dslFile, dsl, StandardCharsets.UTF_8);

    // Deterministic canonical snapshot + SHA-256
    SchemeGraphConfigLoader.CanonicalSnapshot snap1 =
        SchemeGraphConfigLoader.snapshot("multi-region.ss", dsl, EngineSecurityPolicy.restrictedPure());
    SchemeGraphConfigLoader.CanonicalSnapshot snap2 =
        SchemeGraphConfigLoader.snapshot("multi-region.ss", dsl, null);
    assertEquals(snap1.canonicalSexp(), snap2.canonicalSexp());
    assertEquals(snap1.sha256(), snap2.sha256());
    assertEquals(64, snap1.sha256().length());

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      ActorAgentGraph graph = SchemeGraphConfigLoader.evalConfig(dslFile, EngineSecurityPolicy.restrictedPure(), holder);
      MerakJobResult res = holder.runGraph("multi-region-dag", graph, Map.of("base", 5L), java.time.Duration.ofSeconds(10))
          .toCompletableFuture().get(10, TimeUnit.SECONDS);
      assertTrue(res.isSucceed());
      assertEquals(45L, res.outputs().get("merge").get("total").orElseThrow());
    }
  }

  @Test
  void evalConfigEnforcesL1SecurityAndValidatesMalformedSpecs() {
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      // L1 blocks file I/O library
      Source.Error fileErr = assertThrows(
          Source.Error.class,
          () -> SchemeGraphConfigLoader.evalConfig(
              "evil.ss", "(import (rnrs files)) '()", EngineSecurityPolicy.restrictedPure(), holder));
      assertEquals("security:library-denied", fileErr.code);

      // L1 strips set! at Layer 2 binding filter
      Source.Error setErr = assertThrows(
          Source.Error.class,
          () -> SchemeGraphConfigLoader.evalConfig(
              "mut.ss", "(import (rnrs base)) (let ((x 1)) (set! x 2) x)", EngineSecurityPolicy.restrictedPure(), holder));
      assertEquals("compile", setErr.code);

      // L1-EXPR blocks macro-smuggled CLOSURE opcode at Layer 3 BytecodeVerifier
      Source.Error opErr = assertThrows(
          Source.Error.class,
          () -> SchemeGraphConfigLoader.evalConfig(
              "closure.ss",
              "(import (rnrs base)) (define-syntax f (syntax-rules () ((_ x) (lambda (y) (+ x y))))) (f 1)",
              EngineSecurityPolicy.restrictedExpr(),
              holder));
      assertEquals("security:opcode-denied", opErr.code);

      // Malformed specs / unknown node types / bad scheme-ast
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.renderAstForms(new Value.Int(1)));
      assertThrows(
          IllegalArgumentException.class,
          () -> SchemeGraphConfigLoader.renderAstForms(new Value.Pair(new Value.Int(1), new Value.Int(2), false)));
      assertThrows(
          IllegalArgumentException.class,
          () -> SchemeGraphConfigLoader.loadDatum("bad.sexp", "((name . \"g\") (nodes . ()))", holder));
      assertThrows(
          IllegalArgumentException.class,
          () -> SchemeGraphConfigLoader.loadDatum(
              "bad-type.sexp", "((name . \"g\") (nodes . (((id . \"n1\") (type . \"unknown\")))))", holder));
      assertThrows(
          IllegalArgumentException.class,
          () -> SchemeGraphConfigLoader.loadDatum(
              "bad-java.sexp", "((name . \"g\") (nodes . (((id . \"n1\") (type . \"java-node\") (ref . \"missing\")))))", holder));
      assertThrows(
          IllegalArgumentException.class,
          () -> SchemeGraphConfigLoader.loadDatum(
              "bad-file.sexp", "((name . \"g\") (nodes . (((id . \"n1\") (type . \"scheme-file\") (path . \"/no/such/file.ss\")))))", holder));
    }
  }
}
