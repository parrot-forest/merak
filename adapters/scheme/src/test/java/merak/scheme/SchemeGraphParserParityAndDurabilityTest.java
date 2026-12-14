package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.ExtensionRegistry;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.EngineSecurityPolicy;

/**
 * Comprehensive verification proving that JSON ({@link JsonGraphParser}) and Scheme
 * ({@link SchemeGraphParser} / {@link SchemeGraphCodec}) share the exact same format-neutral
 * {@link GraphDocumentCompiler} core with 100% feature parity:
 *
 * <ul>
 *   <li>Bit-for-bit identical {@link GraphDocument#contentHash()} and {@link GraphPlan#definitionHash}
 *       between JSON, L0 Scheme {@code .sexp}, and L1 Scheme {@code .ss} DSL across every Merak
 *       graph construct ({@code schemaVersion}, {@code inputSchema}, {@code outputMapping},
 *       {@code evolutionRegions}, {@code dependsOn}, multi-task {@code tasks}, {@code inputBindings},
 *       {@code outputSchema}, {@code executionPolicy}/{@code retry}, {@code controls}/{@code ports}/
 *       {@code join}/{@code handledFailureInputs}, {@code fanOuts}, {@code loops}, {@code graphRef});
 *   <li>Bit-for-bit identical {@link GraphPatch#contentHash()} and live {@link GraphEvolutionPolicy}
 *       patch compilation across JSON &amp; Scheme;
 *   <li>Inline {@code scheme-ast} desugaring into versioned {@code scheme.eval} v{@code 1} with
 *       real {@link JdbcRunStore} durable suspend and second-engine resume;
 *   <li>Identical enforcement of {@link GraphCompilerLimits}, duplicate-key rejection, unknown-field
 *       rejection, non-finite float rejection, user-key preservation, and L0/L1 security policies.
 * </ul>
 */
class SchemeGraphParserParityAndDurabilityTest {

  private static TaskRegistry buildFullTaskRegistry(SchemeExecutionPool pool) {
    TaskRegistry reg = new TaskRegistry();
    reg.registerVersion(
        new TaskDescriptor(
            new TaskReference("math.scale", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE),
        cfg ->
            ctx -> {
              int factor = cfg.require("factor", Integer.class);
              String tag = cfg.get("custom-tag", String.class).orElse("default");
              int in = ctx.boundInputs().require("x", Integer.class);
              ctx.setOutput("scaled", in * factor);
              ctx.setOutput("tag", tag);
            });
    reg.registerVersion(
        new TaskDescriptor(
            new TaskReference("math.add", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE),
        cfg ->
            ctx -> {
              int delta = cfg.require("delta", Integer.class);
              int base = ctx.snapshotOutput().require("scaled", Integer.class);
              ctx.setOutput("scaled", base + delta);
            });
    reg.registerVersion(
        new TaskDescriptor(
            new TaskReference("sub.echo", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE),
        cfg ->
            ctx -> {
              int v = ctx.parameters().get("v", Integer.class).orElse(1);
              ctx.setOutput("out", v + 1);
              ctx.setResult("out", v + 1);
            });
    reg.registerVersion(
        new TaskDescriptor(
            new TaskReference("node.audit", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE),
        cfg ->
            ctx -> {
              String channel = cfg.require("channel", String.class);
              ctx.setOutput("audited", channel);
              ctx.setResult("audited", channel);
            });
    if (pool != null) {
      SchemeTaskRegistry.registerSchemeEval(reg, pool);
    }
    return reg;
  }

  private static PublishedGraph publishSubgraph(TaskRegistry reg, GraphRegistry graphs) {
    ActorAgentGraph sub =
        ActorAgentGraph.builder()
            .node("sub", List.of(), reg.bind(new TaskReference("sub.echo", "1"), Values.empty()))
            .build();
    return graphs.publish("sub-template", "1", "h1", sub, null);
  }

  @Test
  void jsonAndSchemeL0AndSchemeL1ProduceIdenticalContentHashAndExecutionAcrossAllGraphFeatures()
      throws Exception {
    TaskRegistry reg = buildFullTaskRegistry(null);
    GraphRegistry graphs = new GraphRegistry();
    PublishedGraph subPub = publishSubgraph(reg, graphs);
    GraphReference subRef = subPub.reference();

    String jsonGraph =
        """
        {
          "schemaVersion": 1,
          "inputSchema": {
            "type": "object",
            "properties": {
              "raw-input": { "type": "integer" }
            },
            "required": ["raw-input"],
            "additionalProperties": false
          },
          "outputMapping": {
            "final-value": { "from": "output", "node": "step1", "key": "out-val" },
            "customTag": { "from": "output", "node": "step1", "key": "tag" }
          },
          "nodes": [
            {
              "id": "step1",
              "dependsOn": [],
              "inputBindings": {
                "x": { "from": "parameter", "key": "raw-input", "required": true }
              },
              "outputMapping": {
                "out-val": { "from": "localOutput", "key": "scaled" },
                "tag": { "from": "localOutput", "key": "tag" }
              },
              "inputSchema": {
                "type": "object",
                "properties": { "x": { "type": "integer" } },
                "required": ["x"]
              },
              "outputSchema": {
                "type": "object",
                "properties": {
                  "out-val": { "type": "integer" },
                  "tag": { "type": "string" }
                },
                "required": ["out-val", "tag"]
              },
              "tasks": [
                {
                  "type": "math.scale",
                  "version": "1",
                  "config": { "factor": 3, "custom-tag": "kebab-preserved" }
                },
                {
                  "type": "math.add",
                  "version": "1",
                  "config": { "delta": 7 }
                }
              ],
              "executionPolicy": {
                "attemptTimeoutMillis": 4000,
                "queueTimeoutMillis": 2000,
                "retry": {
                  "maxAttempts": 3,
                  "initialBackoffMillis": 5,
                  "maxBackoffMillis": 50,
                  "multiplier": 2.0,
                  "jitter": 0.1,
                  "maxElapsedMillis": 1000,
                  "retryOn": ["TRANSIENT", "TIMEOUT"]
                }
              },
              "controls": {
                "join": "ALL_SUCCESS",
                "ports": {},
                "handledFailureInputs": []
              },
              "fanOuts": {
                "batch-fanout": {
                  "graphRef": {
                    "graphId": "%s",
                    "graphVersion": "%s",
                    "schemaVersion": %d,
                    "definitionHash": "%s",
                    "handlerVersion": "%s"
                  },
                  "limits": {
                    "maxChildren": 8,
                    "maxNodes": 32,
                    "maxDepth": 2,
                    "maxConcurrency": 4,
                    "maxInputBytes": 8192,
                    "maxOutputBytes": 8192
                  },
                  "failurePolicy": "FAIL_FAST"
                }
              },
              "loops": {
                "retry-loop": {
                  "graphRef": {
                    "graphId": "%s",
                    "graphVersion": "%s",
                    "schemaVersion": %d,
                    "definitionHash": "%s",
                    "handlerVersion": "%s"
                  },
                  "limits": {
                    "maxIterations": 4,
                    "maxNodes": 16,
                    "maxDepth": 2,
                    "maxStateBytes": 4096,
                    "maxHistoryEntries": 8,
                    "maxHistoryBytes": 4096,
                    "maxOutputBytes": 4096
                  }
                }
              }
            },
            {
              "id": "step2",
              "dependsOn": ["step1"],
              "tasks": [
                { "type": "node.audit", "version": "1", "config": { "channel": "region-member" } }
              ]
            }
          ]
        }
        """
            .formatted(
                subRef.graphId(),
                subRef.graphVersion(),
                subRef.schemaVersion(),
                subRef.definitionHash(),
                subRef.handlerVersion(),
                subRef.graphId(),
                subRef.graphVersion(),
                subRef.schemaVersion(),
                subRef.definitionHash(),
                subRef.handlerVersion());

    String schemeL0 =
        """
        ((schema-version . 1)
         (input-schema . ((type . "object")
                          (properties . ((raw-input . ((type . "integer")))))
                          (required . ("raw-input"))
                          (additional-properties . #f)))
         (output-mapping . ((final-value . ((from . "output") (node . "step1") (key . "out-val")))
                            (customTag . ((from . "output") (node . "step1") (key . "tag")))))
         (nodes . (((id . "step1")
                    (depends-on . ())
                    (input-bindings . ((x . ((from . "parameter") (key . "raw-input") (required . #t)))))
                    (output-mapping . ((out-val . ((from . "local-output") (key . "scaled")))
                                       (tag . ((from . "local-output") (key . "tag")))))
                    (input-schema . ((type . "object")
                                     (properties . ((x . ((type . "integer")))))
                                     (required . ("x"))))
                    (output-schema . ((type . "object")
                                      (properties . ((out-val . ((type . "integer")))
                                                     (tag . ((type . "string")))))
                                      (required . ("out-val" "tag"))))
                    (tasks . (((type . "math.scale")
                               (version . "1")
                               (config . ((factor . 3) (custom-tag . "kebab-preserved"))))
                              ((type . "math.add")
                               (version . "1")
                               (config . ((delta . 7))))))
                    (execution-policy . ((attempt-timeout-millis . 4000)
                                         (queue-timeout-millis . 2000)
                                         (retry . ((max-attempts . 3)
                                                   (initial-backoff-millis . 5)
                                                   (max-backoff-millis . 50)
                                                   (multiplier . 2.0)
                                                   (jitter . 0.1)
                                                   (max-elapsed-millis . 1000)
                                                   (retry-on . ("TRANSIENT" "TIMEOUT"))))))
                    (controls . ((join . "ALL_SUCCESS")
                                 (ports . ())
                                 (handled-failure-inputs . ())))
                    (fan-outs . ((batch-fanout . ((graph-ref . ((graph-id . "%s")
                                                                (graph-version . "%s")
                                                                (schema-version . %d)
                                                                (definition-hash . "%s")
                                                                (handler-version . "%s")))
                                                  (limits . ((max-children . 8)
                                                             (max-nodes . 32)
                                                             (max-depth . 2)
                                                             (max-concurrency . 4)
                                                             (max-input-bytes . 8192)
                                                             (max-output-bytes . 8192)))
                                                  (failure-policy . "FAIL_FAST")))))
                    (loops . ((retry-loop . ((graph-ref . ((graph-id . "%s")
                                                           (graph-version . "%s")
                                                           (schema-version . %d)
                                                           (definition-hash . "%s")
                                                           (handler-version . "%s")))
                                             (limits . ((max-iterations . 4)
                                                        (max-nodes . 16)
                                                        (max-depth . 2)
                                                        (max-state-bytes . 4096)
                                                        (max-history-entries . 8)
                                                        (max-history-bytes . 4096)
                                                        (max-output-bytes . 4096))))))))
                    ((id . "step2")
                     (depends-on . ("step1"))
                     (tasks . (((type . "node.audit")
                                (version . "1")
                                (config . ((channel . "region-member"))))))))))
        """
            .formatted(
                subRef.graphId(),
                subRef.graphVersion(),
                subRef.schemaVersion(),
                subRef.definitionHash(),
                subRef.handlerVersion(),
                subRef.graphId(),
                subRef.graphVersion(),
                subRef.schemaVersion(),
                subRef.definitionHash(),
                subRef.handlerVersion());

    String schemeL1 =
        """
        (let ((sub-ref '((graph-id . "%s")
                         (graph-version . "%s")
                         (schema-version . %d)
                         (definition-hash . "%s")
                         (handler-version . "%s")))
              (factor (+ 1 2))
              (delta (+ 3 4)))
          `((schema-version . 1)
            (input-schema . ((type . "object")
                             (properties . ((raw-input . ((type . "integer")))))
                             (required . ("raw-input"))
                             (additional-properties . #f)))
            (output-mapping . ((final-value . ((from . "output") (node . "step1") (key . "out-val")))
                               (customTag . ((from . "output") (node . "step1") (key . "tag")))))
            (nodes . (((id . "step1")
                       (depends-on . ())
                       (input-bindings . ((x . ((from . "parameter") (key . "raw-input") (required . #t)))))
                       (output-mapping . ((out-val . ((from . "local-output") (key . "scaled")))
                                          (tag . ((from . "local-output") (key . "tag")))))
                       (input-schema . ((type . "object")
                                        (properties . ((x . ((type . "integer")))))
                                        (required . ("x"))))
                       (output-schema . ((type . "object")
                                         (properties . ((out-val . ((type . "integer")))
                                                        (tag . ((type . "string")))))
                                         (required . ("out-val" "tag"))))
                       (tasks . (((type . "math.scale")
                                  (version . "1")
                                  (config . ((factor . ,factor) (custom-tag . "kebab-preserved"))))
                                 ((type . "math.add")
                                  (version . "1")
                                  (config . ((delta . ,delta))))))
                       (execution-policy . ((attempt-timeout-millis . 4000)
                                            (queue-timeout-millis . 2000)
                                            (retry . ((max-attempts . 3)
                                                      (initial-backoff-millis . 5)
                                                      (max-backoff-millis . 50)
                                                      (multiplier . 2.0)
                                                      (jitter . 0.1)
                                                      (max-elapsed-millis . 1000)
                                                      (retry-on . ("TRANSIENT" "TIMEOUT"))))))
                       (controls . ((join . "ALL_SUCCESS")
                                    (ports . ())
                                    (handled-failure-inputs . ())))
                       (fan-outs . ((batch-fanout . ((graph-ref . ,sub-ref)
                                                     (limits . ((max-children . 8)
                                                                (max-nodes . 32)
                                                                (max-depth . 2)
                                                                (max-concurrency . 4)
                                                                (max-input-bytes . 8192)
                                                                (max-output-bytes . 8192)))
                                                     (failure-policy . "FAIL_FAST")))))
                       (loops . ((retry-loop . ((graph-ref . ,sub-ref)
                                                (limits . ((max-iterations . 4)
                                                           (max-nodes . 16)
                                                           (max-depth . 2)
                                                           (max-state-bytes . 4096)
                                                           (max-history-entries . 8)
                                                           (max-history-bytes . 4096)
                                                           (max-output-bytes . 4096))))))))
                       ((id . "step2")
                        (depends-on . ("step1"))
                        (tasks . (((type . "node.audit")
                                   (version . "1")
                                   (config . ((channel . "region-member")))))))))))
        """
            .formatted(
                subRef.graphId(),
                subRef.graphVersion(),
                subRef.schemaVersion(),
                subRef.definitionHash(),
                subRef.handlerVersion());

    // 1) Decode via format-neutral GraphDocumentCodec SPI -> bit-for-bit identical contentHash!
    GraphDocument jsonDoc =
        GraphDocument.of(JsonGraphParser.codec().decodeGraphValues(jsonGraph, GraphCompilerLimits.defaults()));
    GraphDocument schemeL0Doc = GraphDocument.parse(schemeL0, SchemeGraphCodec.dataOnly());
    GraphDocument schemeL1Doc = GraphDocument.parse(schemeL1, SchemeGraphCodec.restrictedPure());

    assertEquals(
        jsonDoc.contentHash(),
        schemeL0Doc.contentHash(),
        "JSON and Scheme L0 .sexp must produce bit-for-bit identical GraphDocument contentHash!");
    assertEquals(
        jsonDoc.contentHash(),
        schemeL1Doc.contentHash(),
        "JSON and Scheme L1 .ss DSL must produce bit-for-bit identical GraphDocument contentHash!");

    // 2) Compile via the single shared GraphDocumentCompiler & verify identical definitionHash!
    GraphDocumentCompiler sharedCompiler =
        new GraphDocumentCompiler(reg, GraphCompilerLimits.defaults(), graphs);
    ActorAgentGraph gJson = sharedCompiler.compile(jsonGraph, JsonGraphParser.codec());
    ActorAgentGraph gL0 = sharedCompiler.compile(schemeL0, SchemeGraphCodec.dataOnly());
    ActorAgentGraph gL1 = sharedCompiler.compile(schemeL1, SchemeGraphCodec.restrictedPure());

    assertEquals(gJson.plan().definitionHash("h1"), gL0.plan().definitionHash("h1"));
    assertEquals(gJson.plan().definitionHash("h1"), gL1.plan().definitionHash("h1"));

    // Also verify SchemeGraphParser delegates to the exact same compiler
    SchemeGraphParser schemeParser =
        new SchemeGraphParser(reg, GraphCompilerLimits.defaults(), graphs);
    assertEquals(
        gJson.plan().definitionHash("h1"),
        schemeParser.parseDatum(schemeL0).plan().definitionHash("h1"));
    assertEquals(
        gJson.plan().definitionHash("h1"),
        schemeParser.parseDsl(schemeL1).plan().definitionHash("h1"));

    // 3) Execute all 3 graphs in MerakEngine and verify identical projected output!
    try (MerakEngine engine = MerakEngine.createAndStart()) {
      for (ActorAgentGraph g : List.of(gJson, gL0, gL1)) {
        var res = engine.submit(MerakJob.of("parity", g).withParameters(Values.of("raw-input", 10))).await();
        assertTrue(res.isSucceed(), () -> "Graph failed: " + res.cause());
        assertEquals(37, res.result().require("final-value", Integer.class));
        assertEquals("kebab-preserved", res.result().require("customTag", String.class));
      }
    }
  }

  @Test
  void jsonAndSchemeGraphPatchProduceIdenticalHashAndCompileLivePatch() throws Exception {
    TaskRegistry reg = buildFullTaskRegistry(null);
    SchemeGraphParser parser = new SchemeGraphParser(reg);

    ActorAgentGraph base =
        parser.parseDatum(
            """
            ((schema-version . 1)
             (nodes . (((id . "n1")
                        (depends-on . ())
                        (input-bindings . ((x . ((from . "parameter") (key . "x")))))
                        (tasks . (((type . "math.scale") (version . "1") (config . ((factor . 2))))))))))
            """);

    String jsonPatch =
        """
        {
          "patchVersion": 1,
          "operations": [
            {
              "op": "addNode",
              "node": {
                "id": "n2",
                "dependsOn": ["n1"],
                "tasks": [
                  { "type": "node.audit", "version": "1", "config": { "channel": "risk" } }
                ]
              }
            }
          ]
        }
        """;

    String schemePatch =
        """
        ((patch-version . 1)
         (operations . (((op . "add-node")
                         (node . ((id . "n2")
                                  (depends-on . ("n1"))
                                  (tasks . (((type . "node.audit")
                                             (version . "1")
                                             (config . ((channel . "risk"))))))))))))
        """;

    GraphPatch pJson = GraphPatch.parse(jsonPatch);
    GraphPatch pScheme = GraphPatch.parse(schemePatch, SchemeGraphCodec.dataOnly());
    assertEquals(
        pJson.contentHash(),
        pScheme.contentHash(),
        "JSON and Scheme GraphPatch must have bit-for-bit identical contentHash!");

    GraphEvolutionPolicy policy =
        GraphEvolutionPolicy.builder(reg, "h1")
            .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
            .allowTask(new TaskReference("math.scale", "1"))
            .allowTask(new TaskReference("node.audit", "1"))
            .build();
    GraphEvolutionPolicy.CompiledPatch compiled = policy.compilePatch(pScheme, base, false);
    assertTrue(compiled.graph().nodes().containsKey("n2"));

    try (MerakEngine engine = MerakEngine.createAndStart()) {
      var res = engine.submit(MerakJob.of("patched", compiled.graph()).withParameters(Values.of("x", 9))).await();
      assertTrue(res.isSucceed(), () -> "Patched graph failed: " + res.cause());
      assertEquals("risk", res.result().require("audited", String.class));
    }
  }

  @Test
  void schemeGraphDocumentWithInlineSchemeAstSurvivesDurableJdbcSuspendAndSecondEngineResume(
      @TempDir Path dir) throws Exception {
    CountDownLatch slowStarted = new CountDownLatch(1);
    AtomicInteger slowCalls = new AtomicInteger(0);
    CompletableFuture<TaskOutcome> slowGate = new CompletableFuture<>();

    try (SchemeExecutionPool pool = new SchemeExecutionPool()) {
      TaskRegistry reg = buildFullTaskRegistry(pool);
      reg.registerVersion(
          new TaskDescriptor(
              new TaskReference("durable.gate", "1"),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.PURE,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              TaskDescriptor.StopContract.NONE),
          cfg ->
              (AsyncTask)
                  ctx -> {
                    if (slowCalls.incrementAndGet() == 1) {
                      slowStarted.countDown();
                      return slowGate;
                    }
                    int scaled = ctx.boundInputs().require("scaled", Number.class).intValue();
                    return CompletableFuture.completedStage(
                        TaskOutcome.result(Values.of("finalSum", scaled + 100)));
                  });

      String durableSchemeGraph =
          """
          ((schema-version . 1)
           (nodes . (((id . "calc-scheme")
                      (depends-on . ())
                      (input-bindings . ((n . ((from . "parameter") (key . "n")))))
                      (tasks . (((scheme-ast
                                   (define (execute-node ctx inputs)
                                     (let ((n (cdr (assq 'n inputs))))
                                       `((scaled . ,(* n 4))))))))))
                     ((id . "durable-step")
                      (depends-on . ("calc-scheme"))
                      (input-bindings . ((scaled . ((from . "output")
                                                    (node . "calc-scheme")
                                                    (key . "scaled")))))
                      (tasks . (((type . "durable.gate") (version . "1"))))
                      (execution-policy . ((attempt-timeout-millis . 10000)
                                           (retry . ((max-attempts . 3)
                                                     (initial-backoff-millis . 0)
                                                     (max-backoff-millis . 0)
                                                     (retry-on . ("TRANSIENT"))))))))))
          """;

      // Compile Scheme GraphDocument containing inline scheme-ast -> versioned scheme.eval v1!
      GraphDocument doc = GraphDocument.parse(durableSchemeGraph, SchemeGraphCodec.dataOnly());
      ActorAgentGraph graph = doc.compile(reg);
      GraphRegistry graphs = new GraphRegistry();
      PublishedGraph published = graphs.publish("scheme-durable-flow", "1", "h1", graph, null);

      JdbcDataSource ds = new JdbcDataSource();
      ds.setURL("jdbc:h2:file:" + dir.resolve("scheme-durable-db") + ";WRITE_DELAY=0");

      try (JdbcRunStore store = new JdbcRunStore(ds)) {
        UUID runId;
        try (MerakEngine e1 =
            MerakEngine.createAndStart(
                MerakConfigurator.builder()
                    .workerThreads(2)
                    .extensions(new ExtensionRegistry())
                    .durability(DurabilityOptions.using(store, graphs))
                    .build())) {
          var handle =
              e1.submitDurable(MerakJob.published("scheme-job", published).withParameters(Values.of("n", 7)))
                  .toCompletableFuture()
                  .get(10, TimeUnit.SECONDS);
          runId = handle.id();
          assertTrue(slowStarted.await(10, TimeUnit.SECONDS));
          e1.suspend(runId).toCompletableFuture().get(10, TimeUnit.SECONDS);
        }

        // Second completely fresh engine resumes persisted Scheme graph cleanly!
        try (MerakEngine e2 =
            MerakEngine.createAndStart(
                MerakConfigurator.builder()
                    .workerThreads(2)
                    .extensions(new ExtensionRegistry())
                    .durability(DurabilityOptions.using(store, graphs))
                    .build())) {
          var resumed = e2.resume(runId).toCompletableFuture().get(10, TimeUnit.SECONDS).await();
          assertTrue(resumed.isSucceed(), () -> "Durable Scheme resume failed: " + resumed.cause());
          assertEquals(128, resumed.result().require("finalSum", Integer.class));
        }
      }
    }
  }

  @Test
  void evolutionRegionsAndInheritEvolutionAchieveBitForBitJsonAndSchemeParity() {
    TaskRegistry reg = buildFullTaskRegistry(null);
    String jsonEvo =
        """
        {
          "schemaVersion": 1,
          "evolutionRegions": [
            {
              "name": "reg-a",
              "controller": "step1",
              "members": ["step2"],
              "ttlMillis": 5000
            }
          ],
          "nodes": [
            {
              "id": "step1",
              "dependsOn": [],
              "inheritEvolution": true,
              "tasks": [
                { "type": "sub.echo", "version": "1" }
              ]
            },
            {
              "id": "step2",
              "dependsOn": ["step1"],
              "tasks": [
                { "type": "node.audit", "version": "1", "config": { "channel": "evo" } }
              ]
            }
          ]
        }
        """;

    String schemeEvo =
        """
        ((schema-version . 1)
         (evolution-regions . (((name . "reg-a")
                                (controller . "step1")
                                (members . ("step2"))
                                (ttl-millis . 5000))))
         (nodes . (((id . "step1")
                    (depends-on . ())
                    (inherit-evolution . #t)
                    (tasks . (((type . "sub.echo") (version . "1")))))
                   ((id . "step2")
                    (depends-on . ("step1"))
                    (tasks . (((type . "node.audit")
                               (version . "1")
                               (config . ((channel . "evo"))))))))))
        """;

    GraphDocument dJson =
        GraphDocument.of(JsonGraphParser.codec().decodeGraphValues(jsonEvo, GraphCompilerLimits.defaults()));
    GraphDocument dScheme = GraphDocument.parse(schemeEvo, SchemeGraphCodec.dataOnly());
    assertEquals(dJson.contentHash(), dScheme.contentHash());

    GraphEvolutionPolicy policy =
        GraphEvolutionPolicy.builder(reg, "h1")
            .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH, GraphEvolutionMode.PATCH_SCOPE))
            .allowNestedEvolution(true)
            .allowTask(new TaskReference("sub.echo", "1"))
            .allowTask(new TaskReference("node.audit", "1"))
            .build();
    var cJson = policy.compile(dJson, GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
    var cScheme = policy.compile(dScheme, GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
    assertEquals(cJson.manifest().definitionHash(), cScheme.manifest().definitionHash());
    assertTrue(cScheme.graph().plan().evolutionRegions().containsKey("reg-a"));
  }

  @Test
  void sharedLimitsDuplicateKeysSecurityAndNonFiniteNumbersEnforcedStrictly() {
    TaskRegistry reg = buildFullTaskRegistry(null);
    SchemeGraphParser parser = new SchemeGraphParser(reg);

    // 1) Duplicate keys rejected
    assertThrows(
        GraphDefinitionException.class,
        () ->
            parser.parseDatum(
                """
                ((schema-version . 1)
                 (schemaVersion . 1)
                 (nodes . ()))
                """));

    // 2) Unknown top-level field rejected by shared GraphDocumentCompiler
    assertThrows(
        GraphDefinitionException.class,
        () ->
            parser.parseDatum(
                """
                ((schema-version . 1)
                 (bogus-field . 123)
                 (nodes . ()))
                """));

    // 3) Non-finite floats rejected
    assertThrows(
        GraphDefinitionException.class,
        () ->
            parser.parseDatum(
                """
                ((schema-version . 1)
                 (nodes . (((id . "a")
                            (tasks . (((type . "math.scale")
                                       (version . "1")
                                       (config . ((factor . 1) (bad . +inf.0))))))))))
                """));

    // 4) GraphCompilerLimits.maxNodes enforced identically on Scheme
    SchemeGraphParser tinyParser =
        new SchemeGraphParser(
            reg, GraphCompilerLimits.defaults().toBuilder().maxNodes(1).build());
    assertThrows(
        GraphDefinitionException.class,
        () ->
            tinyParser.parseDatum(
                """
                ((schema-version . 1)
                 (nodes . (((id . "n1") (tasks . (((type . "sub.echo") (version . "1")))))
                           ((id . "n2") (tasks . (((type . "sub.echo") (version . "1"))))))))
                """));

    // 5) L0 DATA_ONLY never evaluates Scheme expressions
    assertThrows(
        GraphDefinitionException.class,
        () ->
            parser.parseDatum(
                """
                (let ((x 1))
                  `((schema-version . ,x) (nodes . ())))
                """));

    // 6) L1 RESTRICTED_PURE blocks file I/O & infinite loops
    assertThrows(
        GraphDefinitionException.class,
        () ->
            parser.parseDsl(
                """
                (import (rnrs files))
                (file-exists? "/etc/passwd")
                """));
    assertThrows(
        GraphDefinitionException.class,
        () ->
            new SchemeGraphParser(
                    reg,
                    GraphCompilerLimits.defaults(),
                    null,
                    EngineSecurityPolicy.restrictedPure())
                .parseDsl("(let loop () (loop))"));
  }
}
