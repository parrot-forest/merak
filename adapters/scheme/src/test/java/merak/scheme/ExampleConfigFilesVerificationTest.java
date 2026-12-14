package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import merak.MerakEngine;
import merak.api.GraphEvolutionMode;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.ConfigurationSchema;
import merak.graph.GraphDocument;
import merak.graph.GraphEvolutionPolicy;
import merak.graph.GraphPatch;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.graph.TaskRegistry;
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

      // 4) Full schemaVersion=1 Scheme examples backed by shared GraphDocumentCompiler!
      TaskRegistry reg = new TaskRegistry();
      SchemeTaskRegistry.registerSchemeEval(reg, holder.schemePool());
      reg.registerVersion(
          new TaskDescriptor(
              new TaskReference("order.validate", "1"),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.PURE,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              TaskDescriptor.StopContract.NONE),
          cfg -> ctx -> {
            int amt = ctx.boundInputs().require("amount", Integer.class);
            int min = cfg.require("minAmount", Integer.class);
            int max = cfg.require("maxAmount", Integer.class);
            if (amt < min || amt > max) throw new IllegalArgumentException("Out of range");
            ctx.setOutput("validatedAmount", amt);
          });
      reg.registerVersion(
          new TaskDescriptor(
              new TaskReference("order.audit", "1"),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.PURE,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              TaskDescriptor.StopContract.NONE),
          cfg -> ctx -> {
            ctx.setOutput("channel", cfg.require("channel", String.class));
            ctx.setResult("auditedChannel", cfg.require("channel", String.class));
          });
      reg.registerVersion(
          new TaskDescriptor(
              new TaskReference("region.quote", "1"),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.PURE,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              TaskDescriptor.StopContract.NONE),
          cfg -> ctx -> {
            String region = cfg.require("region", String.class);
            int base = cfg.require("basePrice", Integer.class);
            int offset = switch (region) {
              case "us-east" -> 10;
              case "eu-west" -> 20;
              default -> 30;
            };
            ctx.setOutput("price", base + offset);
          });

      SchemeGraphParser fullParser = new SchemeGraphParser(reg);

      // 4a) L0 full-graph-document.sexp
      GraphDocument fullDoc = fullParser.parseDocumentDatum(dir.resolve("full-graph-document.sexp"));
      ActorAgentGraph fullGraph = fullDoc.compile(reg);
      try (MerakEngine engine = MerakEngine.createAndStart()) {
        var res =
            engine
                .submit(
                    MerakJob.of("full-sexp", fullGraph)
                        .withParameters(Values.copyOf(Map.of("amount", 200, "currency", "USD"))))
                .await();
        assertTrue(res.isSucceed(), () -> "full-graph-document.sexp failed: " + res.cause());
        assertEquals(215L, ((Number) res.result().require("finalAmount", Number.class)).longValue());
        assertEquals("USD", res.result().require("currency", String.class));

        // 4b) L1 programmable-pipeline-dsl.ss
        GraphDocument dslDoc = fullParser.parseDocumentDsl(dir.resolve("programmable-pipeline-dsl.ss"));
        ActorAgentGraph dslGraph = dslDoc.compile(reg);
        var dslRes = engine.submit(MerakJob.of("dsl-full", dslGraph)).await();
        assertTrue(dslRes.isSucceed(), () -> "programmable-pipeline-dsl.ss failed: " + dslRes.cause());
        // (100+10) + (100+20) + (100+30) = 360
        assertEquals(360L, ((Number) dslRes.result().require("totalPrice", Number.class)).longValue());

        // 4c) L0 runtime-patch.sexp applied cleanly onto fullGraph!
        GraphPatch patch = fullParser.parsePatchDatum(dir.resolve("runtime-patch.sexp"));
        GraphEvolutionPolicy evoPolicy =
            GraphEvolutionPolicy.builder(reg, "h1")
                .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                .allowTask(new TaskReference("order.validate", "1"))
                .allowTask(SchemeTaskRegistry.SCHEME_EVAL_REF)
                .allowTask(new TaskReference("order.audit", "1"))
                .build();
        var patched = evoPolicy.compilePatch(patch, fullGraph, false);
        assertTrue(patched.graph().nodes().containsKey("audit"));
        var patchedRes =
            engine
                .submit(
                    MerakJob.of("patched-sexp", patched.graph())
                        .withParameters(Values.copyOf(Map.of("amount", 200, "currency", "USD"))))
                .await();
        assertTrue(patchedRes.isSucceed(), () -> "runtime-patch.sexp failed: " + patchedRes.cause());
        assertEquals("compliance", patchedRes.outputs().get("audit").require("channel", String.class));
      }
    }
  }
}
