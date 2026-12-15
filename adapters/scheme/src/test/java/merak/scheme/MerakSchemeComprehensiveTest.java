package merak.scheme;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.Source;
import parrot.lang.scheme.Value;

class MerakSchemeComprehensiveTest {

  @Test
  void valueCodecCoversAllTypesAndDepthGuards() {
    assertEquals(SchemeValueCodec.NULL_SYMBOL, SchemeValueCodec.toScheme(null));
    assertNull(SchemeValueCodec.toJava(null));
    assertNull(SchemeValueCodec.toJava(Value.UNSPECIFIED));
    assertNull(SchemeValueCodec.toJava(SchemeValueCodec.NULL_SYMBOL));
    assertEquals(Boolean.FALSE, SchemeValueCodec.toJava(SchemeValueCodec.toScheme(false)));
    assertEquals(7L, SchemeValueCodec.toJava(SchemeValueCodec.toScheme(7)));
    assertEquals(99L, SchemeValueCodec.toJava(SchemeValueCodec.toScheme(99L)));

    BigInteger big = BigInteger.ONE.shiftLeft(90);
    assertEquals(big, SchemeValueCodec.toJava(SchemeValueCodec.toScheme(big)));
    assertEquals(2.5, (Double) SchemeValueCodec.toJava(SchemeValueCodec.toScheme(2.5)), 1e-9);
    assertEquals(0.25, (Double) SchemeValueCodec.toJava(Value.rational(BigInteger.ONE, BigInteger.valueOf(4))), 1e-9);

    byte[] bin = new byte[] {10, 20, 30};
    assertArrayEquals(bin, (byte[]) SchemeValueCodec.toJava(SchemeValueCodec.toScheme(bin)));

    // Values & JSON-style vector conversion
    Value jsonStyle = SchemeValueCodec.toSchemeJsonStyle(Map.of("arr", List.of(1, 2)));
    assertTrue(SchemeValueCodec.schemeToJson(jsonStyle).contains("[1,2]"));
    Values vals = SchemeValueCodec.toValues(SchemeValueCodec.toScheme(Map.of("a", 1, "b", "ok")));
    assertEquals(1L, vals.get("a").orElseThrow());

    // Improper pair & empty map
    Value improper = new Value.Pair(new Value.Int(3), new Value.Int(4), false);
    assertEquals(List.of(3L, 4L), SchemeValueCodec.toJava(improper));
    assertTrue(SchemeValueCodec.toMap(Value.NIL).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> SchemeValueCodec.toMap(new Value.Int(1)));
    assertThrows(IllegalArgumentException.class, () -> SchemeValueCodec.asKey(new Value.Int(1)));
    assertThrows(IllegalArgumentException.class, () -> SchemeValueCodec.jsonToScheme("{bad"));

    // Depth limits > 64
    Object deep = "x";
    for (int i = 0; i < 70; i++) deep = List.of(deep);
    Object finalDeep = deep;
    assertThrows(IllegalArgumentException.class, () -> SchemeValueCodec.toScheme(finalDeep));

    String deepJson = "[".repeat(70) + "1" + "]".repeat(70);
    assertThrows(IllegalArgumentException.class, () -> SchemeValueCodec.jsonToScheme(deepJson));
  }

  @Test
  void executionPoolEnforcesDepthGuardBudgetAndMissingProcedure() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemeExecutionPool(0, 8, ResourceLimits.DEFAULT, List.of()));
    assertThrows(
        IllegalArgumentException.class,
        () -> new SchemeExecutionPool(1000, 0, ResourceLimits.DEFAULT, List.of()));

    try (SchemeExecutionPool pool = new SchemeExecutionPool(5_000L, 2, ResourceLimits.DEFAULT, List.of())) {
      assertEquals(2, pool.maxDepth());

      // Depth > maxDepth rejected cleanly
      var tooDeep = pool.invokeAsync("d.ss", "(import (rnrs)) (define (f) 1)", "f", List.of(), 3);
      assertTrue(tooDeep.isCompletedExceptionally());

      // Instruction budget exhaustion on infinite loop
      assertThrows(
          RuntimeException.class,
          () -> pool.invoke(
              "loop.ss", "(import (rnrs)) (define (f) (let loop () (loop)))", "f", List.of(), 1, Duration.ofSeconds(2)));

      // Missing / non-procedure binding
      assertThrows(
          RuntimeException.class,
          () -> pool.invoke("bad.ss", "(import (rnrs)) (define f 42)", "f", List.of(), 1, Duration.ofSeconds(2)));

      // Compiled cache hit on repeated calls
      String okSrc = "(import (rnrs)) (define (add1 x) (+ x 1))";
      assertEquals(11L, SchemeValueCodec.toJava(
          pool.invoke("add1.ss", okSrc, "add1", List.of(new Value.Int(10)), 1, Duration.ofSeconds(2))));
      assertEquals(21L, SchemeValueCodec.toJava(
          pool.invoke("add1.ss", okSrc, "add1", List.of(new Value.Int(20)), 1, Duration.ofSeconds(2))));
    }
  }

  @Test
  void diamondDagSchemeFileNodeErrorPropagationAndBoundaries(@TempDir Path tempDir) throws Exception {
    Path fileNode = tempDir.resolve("file-node.ss");
    Files.writeString(
        fileNode,
        "(import (rnrs))\n"
            + "(define (execute-node ctx inputs)\n"
            + "  (let* ((preds (cdr (assoc 'predecessors inputs)))\n"
            + "         (b (cdr (assoc 'b (cdr (assoc 'left preds)))))\n"
            + "         (c (cdr (assoc 'c (cdr (assoc 'right preds))))))\n"
            + "    `((sum . ,(+ b c)))))\n",
        StandardCharsets.UTF_8);

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.allowScriptDirectory(tempDir);
      NativeLibrary merakLib = MerakSchemeLibrary.create(holder);
      String program = ""
          + "(import (rnrs) (merak))\n"
          + "(let* ((b (merak-graph-builder \"diamond\"))\n"
          + "       (b (merak-add-node b \"root\" '((type . scheme) (source . \"(import (rnrs)) (define (execute-node c i) `((x . ,(cdr (assoc 'seed i)))))\"))))\n"
          + "       (b (merak-add-node b \"left\" \"(import (rnrs)) (define (execute-node c i) `((b . ,(* 2 (cdr (assoc 'x i))))))\"))\n"
          + "       (b (merak-add-node b \"right\" \"(import (rnrs)) (define (execute-node c i) `((c . ,(+ 3 (cdr (assoc 'x i))))))\"))\n"
          + "       (b (merak-add-node b \"join\" `((type . scheme-file) (path . \"" + fileNode.toString().replace("\\", "\\\\") + "\"))))\n"
          + "       (b (merak-add-edge b \"root\" \"left\"))\n"
          + "       (b (merak-add-edge b \"root\" \"right\"))\n"
          + "       (b (merak-add-edge b \"left\" \"join\"))\n"
          + "       (b (merak-add-edge b \"right\" \"join\"))\n"
          + "       (g (merak-build-graph b))\n"
          + "       (res (merak-graph-run g '((seed . 10)) 5000)))\n"
          + "  (list (cdr (assoc 'succeed res))\n"
          + "        (cdr (assoc 'sum (cdr (assoc 'join (cdr (assoc 'outputs res))))))\n"
          + "        (merak-graph-lookup \"missing\")\n"
          + "        (merak-agent-lookup \"missing\")))\n";

      try (Engine eng = new Engine(text -> {}, Map.of(), List.of(merakLib, MerakJsonLibrary.SHARED), ResourceLimits.DEFAULT)) {
        Engine.Result r = eng.evaluate("diamond.ss", program);
        assertEquals("(#t 33 #f #f)", Engine.write(r.value));

        // Boundary rejections
        assertThrows(Source.Error.class, () -> eng.evaluate("e1.ss", "(import (rnrs) (merak json)) (json->scheme 123)"));
        assertThrows(Source.Error.class, () -> eng.evaluate("e2.ss",
            "(import (rnrs) (merak)) (merak-add-node (merak-graph-builder \"x\") \"n\" '((type . unknown)))"));
        assertThrows(Source.Error.class, () -> eng.evaluate("e3.ss",
            "(import (rnrs) (merak)) (merak-add-node (merak-graph-builder \"x\") \"n\" '((type . java-node) (ref . \"nope\")))"));
        assertThrows(Source.Error.class, () -> eng.evaluate("e4.ss",
            "(import (rnrs) (merak)) (merak-add-node (merak-graph-builder \"x\") \"n\" '((type . scheme-file) (path . \"/no/such/file.ss\")))"));
        assertThrows(Source.Error.class, () -> eng.evaluate("e5.ss",
            "(import (rnrs) (merak)) (merak-graph-run (merak-graph-lookup \"diamond\") '() 0)"));
      }

      // Failing Scheme node marks MerakJobResult as FAILED
      ActorAgentGraph failGraph = ActorAgentGraph.builder()
          .node("boom", List.of(), () -> new SchemeTask(
              "boom.ss",
              "(import (rnrs)) (define (execute-node c i) (error 'boom \"intentional-failure\"))",
              holder.schemePool()))
          .build();
      MerakJobResult failRes = holder.runGraph("fail-g", failGraph, Map.of(), Duration.ofSeconds(5))
          .toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertFalse(failRes.isSucceed());
      assertEquals(MerakJobResult.Status.FAILED, failRes.status());
    }
  }

  @Test
  void launcherExecutesPureSchemeMerakScript(@TempDir Path tempDir) throws Exception {
    Path script = tempDir.resolve("merak-cli.ss");
    Files.writeString(
        script,
        "(import (rnrs) (merak) (merak json))\n"
            + "(define g (merak-build-graph\n"
            + "  (merak-add-node (merak-graph-builder \"cli-g\") \"n1\"\n"
            + "    \"(import (rnrs)) (define (execute-node c i) '((ok . #t)))\")))\n"
            + "(display (scheme->json (merak-graph-run g '() 5000)))\n",
        StandardCharsets.UTF_8);
    MerakSchemeLauncher.main(new String[] {script.toString()});
  }
}
