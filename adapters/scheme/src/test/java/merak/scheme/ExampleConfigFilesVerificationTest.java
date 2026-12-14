package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;

/**
 * Loads and executes the actual on-disk example files in {@code merak/examples/scheme-config/}
 * ({@code static-dag.sexp}, {@code multi-region-dsl.ss}, {@code remote-eval-request.sexp}) to
 * guarantee zero example/code drift.
 */
class ExampleConfigFilesVerificationTest {

  private static Path schemeConfigDir() {
    Path p = Path.of("../../examples/scheme-config").toAbsolutePath().normalize();
    if (!Files.isDirectory(p)) {
      p = Path.of("examples/scheme-config").toAbsolutePath().normalize();
    }
    assertTrue(Files.isDirectory(p), "examples/scheme-config must exist at " + p);
    return p;
  }

  @Test
  void loadsAndExecutesAllSchemeConfigExampleFilesFromDisk() throws Exception {
    Path dir = schemeConfigDir();
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      holder.registerJavaNode("order-loader", () -> ctx -> ctx.setOutput("amount", 1500L));

      // 1) L0 static-dag.sexp
      ActorAgentGraph staticDag =
          SchemeGraphConfigLoader.loadDatum(dir.resolve("static-dag.sexp"), holder);
      var r1 = holder.runGraph("static-dag", staticDag, Map.of("amount", 1500L), Duration.ofSeconds(10))
          .toCompletableFuture().join();
      assertTrue(r1.isSucceed(), () -> "static-dag failed: " + r1.cause());

      // 2) L1 multi-region-dsl.ss + deterministic snapshot
      String dslSrc = Files.readString(dir.resolve("multi-region-dsl.ss"), StandardCharsets.UTF_8);
      var s1 = SchemeGraphConfigLoader.snapshot("multi-region-dsl.ss", dslSrc, EngineSecurityPolicy.restrictedPure());
      var s2 = SchemeGraphConfigLoader.snapshot("multi-region-dsl.ss", dslSrc, EngineSecurityPolicy.restrictedPure());
      assertEquals(s1.sha256(), s2.sha256());

      ActorAgentGraph multiRegion =
          SchemeGraphConfigLoader.evalConfig(
              dir.resolve("multi-region-dsl.ss"), EngineSecurityPolicy.restrictedPure(), holder);
      var r2 = holder.runGraph("multi-region", multiRegion, Map.of("base", 10L), Duration.ofSeconds(10))
          .toCompletableFuture().join();
      assertTrue(r2.isSucceed(), () -> "multi-region failed: " + r2.cause());
      assertEquals(60L, ((Number) r2.outputs().get("merge-regions").get("total").orElseThrow()).longValue());

      // 3) remote-eval-request.sexp parses cleanly under L0 DATA_ONLY!
      String evalReqText = Files.readString(dir.resolve("remote-eval-request.sexp"), StandardCharsets.UTF_8);
      Value datum = Reader.readDatum("remote-eval-request.sexp", evalReqText, EngineSecurityPolicy.dataOnly().resourceLimits());
      Map<String, Object> parsed = SchemeValueCodec.toMap(datum);
      assertNotNull(parsed.get("profile"));
      assertNotNull(parsed.get("entry"));
    }
  }
}
