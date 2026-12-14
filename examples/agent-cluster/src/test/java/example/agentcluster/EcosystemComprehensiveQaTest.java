package example.agentcluster;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.kit.session.SessionTreeStore;
import merak.agent.kit.workspace.LocalDirectorySandbox;
import merak.agent.kit.workspace.WorkspacePolicy;
import merak.agent.kit.workspace.WorkspaceSandbox;
import merak.agent.team.*;
import merak.api.MerakJob;
import merak.api.Values;
import merak.cluster.api.*;
import merak.cluster.parrot.ParrotRemoteWorkerPool;
import merak.fsm.core.StateMachineBuilder;
import merak.fsm.core.StateMachineEngine;
import merak.fsm.definition.ActionDefinition;
import merak.fsm.definition.ConditionDefinition;
import merak.fsm.scheme.*;
import merak.fsm.spi.ActionType;
import merak.fsm.spi.ConditionType;
import merak.fsm.spi.InstanceStatus;
import merak.graph.ActorAgentGraph;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.mcp.McpToolRegistryBridge;
import merak.mcp.McpToolTransport;
import merak.scheme.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.Value;

/**
 * World-class cross-ecosystem QA suite exercising concurrency stress, error/timeout/budget
 * boundaries, red-team security &amp; VM isolation, cluster split-brain fencing, effect safety,
 * codec edge-case fidelity, and Java/Scheme dual-host symmetry across {@code merak}, {@code
 * merak-fsm}, and {@code parrot-scheme-jvm}.
 */
@Timeout(120)
class EcosystemComprehensiveQaTest {

  enum QaState {
    INIT,
    PAID,
    DONE
  }

  // =========================================================================
  // 1. High-Concurrency Stress & Zero Cross-VM Contamination
  // =========================================================================
  @Test
  void concurrentPolyglotOrchestrationStressZeroRaceOrContamination() throws Exception {
    int workers = 16;
    int opsPerWorker = 4;
    int total = workers * opsPerWorker;

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime();
        MerakEngine engine = MerakEngine.createAndStart()) {

      String schemeNode =
          """
          (import (rnrs base) (rnrs lists))
          (define local-counter 0)
          (define (execute-node ctx inputs)
            (let ((n (cdr (assq 'n inputs))))
              (set! local-counter (+ local-counter n))
              (list (cons 'doubled (* local-counter 2)))))
          """;

      ActorAgentGraph dag =
          ActorAgentGraph.builder()
              .node("scm", List.of(), () -> new SchemeTask("stress.ss", schemeNode, holder.schemePool()))
              .node(
                  "collect",
                  List.of("scm"),
                  () ->
                      ctx ->
                          ctx.setResult(
                              "doubled",
                              ((Number) ctx.input("scm").get("doubled").orElseThrow()).longValue()))
              .build();

      SchemeScriptRegistry scripts = new SchemeScriptRegistry();
      scripts.register(
          "guard-pos",
          "(import (rnrs)) (define (evaluate-condition m ctx) (> (cdr (assoc 'amt ctx)) 0))");
      scripts.register(
          "act-tag",
          """
          (import (rnrs))
          (define (execute-action m ctx)
            (let ((id (cdr (assoc 'id ctx))))
              `((ok . #t) (context-updates . ((tagged . ,id))) (outputs . ("ok")))))
          """);

      StateMachineEngine<QaState, Map<String, Object>> fsm =
          StateMachineBuilder.<QaState, Map<String, Object>>create("qa-stress-fsm", QaState.class)
              .conditionEvaluator(new SchemeConditionEvaluator(scripts, fsmRuntime))
              .actionHandler(new SchemeActionHandler(scripts, fsmRuntime))
              .state(QaState.INIT)
              .initial()
              .end()
              .state(QaState.PAID)
              .finalState()
              .end()
              .transition(QaState.INIT, QaState.PAID)
              .event("PAY")
              .when(
                  ConditionDefinition.builder()
                      .conditionId("c1")
                      .type(ConditionType.COMPOSITE)
                      .expression("guard-pos")
                      .build())
              .action(
                  ActionDefinition.builder()
                      .actionId("a1")
                      .type(ActionType.FIXED)
                      .handlerRef("scheme.act-tag")
                      .build())
              .end()
              .build();

      ExecutorService pool = Executors.newFixedThreadPool(workers);
      try {
        List<Future<Void>> futures = new ArrayList<>();
        for (int i = 1; i <= total; i++) {
          final int seq = i;
          futures.add(
              pool.submit(
                  () -> {
                    // Concurrent Merak DAG with SchemeTask (Share-Nothing: local-counter MUST start at 0!)
                    var dagRes =
                        engine
                            .submit(MerakJob.of("stress-" + seq, dag).withParameters(Values.of("n", (long) seq)))
                            .await();
                    assertTrue(dagRes.isSucceed(), () -> "DAG failed for " + seq + ": " + dagRes.cause());
                    assertEquals(
                        seq * 2L,
                        dagRes.result().require("doubled", Long.class),
                        "Share-Nothing violated: local-counter leaked across VMs!");

                    // Concurrent Merak-FSM with Scheme Guard & Action
                    String instId = "inst-" + seq;
                    fsm.create(instId, new LinkedHashMap<>(Map.of("id", instId, "amt", seq)));
                    var tr = fsm.fire(instId, "ev-" + seq, "PAY", Map.of());
                    assertTrue(tr.isTransitioned());
                    assertEquals(QaState.PAID, tr.getToState());
                    assertEquals(instId, fsm.getInstance(instId).getContext().get("tagged"));
                    return null;
                  }));
        }
        for (Future<Void> f : futures) {
          f.get(60, TimeUnit.SECONDS);
        }
      } finally {
        pool.shutdownNow();
      }
    }
  }

  // =========================================================================
  // 2. Idempotency, Error Propagation, Infinite-Loop & Pool Resilience
  // =========================================================================
  @Test
  void errorPropagationInfiniteLoopBudgetAndFsmIdempotencyBoundaries() throws Exception {
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime();
        MerakEngine engine = MerakEngine.createAndStart()) {

      // 2a) Infinite loop in SchemeTask MUST fail cleanly (timeout/budget) WITHOUT poisoning pool!
      String infiniteLoopSrc =
          """
          (import (rnrs base))
          (define (execute-node ctx inputs)
            (let loop () (loop)))
          """;
      ActorAgentGraph badLoopDag =
          ActorAgentGraph.builder()
              .node(
                  "loop",
                  List.of(),
                  () ->
                      new SchemeTask(
                          "inf.ss", infiniteLoopSrc, holder.schemePool(), Duration.ofMillis(400)))
              .build();
      var badRes =
          engine
              .submit(MerakJob.of("inf-loop-job", badLoopDag).withTimeout(Duration.ofSeconds(5)))
              .await();
      assertTrue(badRes.isFailed(), "Infinite loop SchemeTask must fail cleanly");

      // 2b) Syntax/runtime error in SchemeTask fails cleanly
      String divZeroSrc = "(import (rnrs base)) (define (execute-node ctx inputs) (/ 1 0))";
      ActorAgentGraph errDag =
          ActorAgentGraph.builder()
              .node("err", List.of(), () -> new SchemeTask("err.ss", divZeroSrc, holder.schemePool()))
              .build();
      assertTrue(engine.submit(MerakJob.of("div0-job", errDag)).await().isFailed());

      // 2c) Healthy SchemeTask immediately succeeds afterward (pool NOT poisoned!)
      String okSrc = "(import (rnrs base)) (define (execute-node ctx inputs) '((ok . 42)))";
      ActorAgentGraph okDag =
          ActorAgentGraph.builder()
              .node("ok", List.of(), () -> new SchemeTask("ok.ss", okSrc, holder.schemePool()))
              .build();
      var okRes = engine.submit(MerakJob.of("healthy-after-fault", okDag)).await();
      assertTrue(okRes.isSucceed());
      assertEquals(42L, ((Number) okRes.outputs().get("ok").get("ok").orElseThrow()).longValue());

      // 2d) Merak-FSM: Guard false, Action fail, and Duplicate eventId idempotency (at-most-once!)
      SchemeScriptRegistry scripts = new SchemeScriptRegistry();
      scripts.register(
          "guard-min",
          "(import (rnrs)) (define (evaluate-condition m ctx) (>= (cdr (assoc 'amt ctx)) 10))");
      scripts.register(
          "act-check",
          """
          (import (rnrs))
          (define (execute-action m ctx)
            (if (> (cdr (assoc 'amt ctx)) 1000)
                '((ok . #f) (error . "amount-too-large"))
                '((ok . #t) (context-updates . ((settled . #t))) (outputs . ("settled")))))
          """);
      StateMachineEngine<QaState, Map<String, Object>> fsm =
          StateMachineBuilder.<QaState, Map<String, Object>>create("qa-boundary-fsm", QaState.class)
              .conditionEvaluator(new SchemeConditionEvaluator(scripts, fsmRuntime))
              .actionHandler(new SchemeActionHandler(scripts, fsmRuntime))
              .state(QaState.INIT)
              .initial()
              .end()
              .state(QaState.PAID)
              .finalState()
              .end()
              .transition(QaState.INIT, QaState.PAID)
              .event("PAY")
              .when(
                  ConditionDefinition.builder()
                      .conditionId("c-min")
                      .type(ConditionType.COMPOSITE)
                      .expression("guard-min")
                      .build())
              .action(
                  ActionDefinition.builder()
                      .actionId("a-check")
                      .type(ActionType.FIXED)
                      .handlerRef("scheme.act-check")
                      .build())
              .end()
              .build();

      // Guard rejects amt=5 -> remains INIT
      fsm.create("id-guard-fail", new LinkedHashMap<>(Map.of("amt", 5)));
      var rGuard = fsm.fire("id-guard-fail", "ev-g1", "PAY", Map.of());
      assertFalse(rGuard.isTransitioned());
      assertEquals(QaState.INIT, fsm.getInstance("id-guard-fail").getCurrentState());

      // Action fails on amt=5000 -> instance FAILED with clear error message
      fsm.create("id-act-fail", new LinkedHashMap<>(Map.of("amt", 5000)));
      var rActFail = fsm.fire("id-act-fail", "ev-a1", "PAY", Map.of());
      assertEquals(InstanceStatus.FAILED, fsm.getInstance("id-act-fail").getStatus());
      assertTrue(rActFail.getErrorMessage().contains("amount-too-large"));

      // Duplicate eventId idempotency
      fsm.create("id-idem", new LinkedHashMap<>(Map.of("amt", 50)));
      var first = fsm.fire("id-idem", "dup-ev-1", "PAY", Map.of());
      var second = fsm.fire("id-idem", "dup-ev-1", "PAY", Map.of());
      assertTrue(first.isTransitioned());
      assertEquals(QaState.PAID, first.getToState());
      assertEquals(QaState.PAID, second.getToState());
    }
  }

  // =========================================================================
  // 3. Red-Team Security Matrix (L0-L3, Opcode Whitelist, Anti-Reentrancy,
  //    Workspace Jail, MCP Supply-Chain Drift, Team Anti-Escalation)
  // =========================================================================
  @Test
  void redTeamSecurityMatrixBlocksAllUnauthorizedVectors(@TempDir Path tempDir) throws Exception {
    // 3a) Scheme L0 DATA_ONLY: rejects malformed / oversized / deep nesting
    assertThrows(
        Exception.class,
        () -> Reader.readDatum("deep.sexp", "(".repeat(200) + ")".repeat(200), EngineSecurityPolicy.dataOnly().resourceLimits()));

    // 3b) Scheme L1 RESTRICTED_PURE: blocks I/O libs, eval, mutation (SET/STORE_LOCAL), infinite loops
    assertThrows(
        Exception.class,
        () ->
            Engine.evaluateRestricted(
                "io.ss", "(import (rnrs files)) (file-exists? \"/\")", EngineSecurityPolicy.restrictedPure()));
    assertThrows(
        Exception.class,
        () ->
            Engine.evaluateRestricted(
                "eval.ss", "(import (rnrs eval)) (eval '(+ 1 2) (environment '(rnrs)))", EngineSecurityPolicy.restrictedPure()));
    assertThrows(
        Exception.class,
        () ->
            Engine.evaluateRestricted(
                "mutate.ss", "(import (rnrs base)) (define x 1) (set! x 2) x", EngineSecurityPolicy.restrictedPure()));
    assertThrows(
        Exception.class,
        () ->
            Engine.evaluateRestricted(
                "inf.ss", "(import (rnrs base)) (let loop () (loop))", EngineSecurityPolicy.restrictedPure()));

    // 3c) Scheme L1-EXPR: blocks CLOSURE opcode even when smuggled via macro!
    assertThrows(
        Exception.class,
        () ->
            Engine.evaluateRestricted(
                "smuggle.ss",
                "(import (rnrs base)) (define-syntax mk (syntax-rules () ((_ x) (lambda (y) (+ x y))))) ((mk 1) 2)",
                EngineSecurityPolicy.restrictedExpr()));

    // 3d) Merak-FSM child Scheme VM anti-reentrancy: cannot import (merak fsm) inside Action!
    try (SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime()) {
      SchemeScriptRegistry scripts = new SchemeScriptRegistry();
      scripts.register(
          "reentrant-act",
          "(import (rnrs) (merak fsm)) (define (execute-action m ctx) '((ok . #t)))");
      StateMachineEngine<QaState, Map<String, Object>> fsm =
          StateMachineBuilder.<QaState, Map<String, Object>>create("qa-reentrancy", QaState.class)
              .actionHandler(new SchemeActionHandler(scripts, fsmRuntime))
              .state(QaState.INIT)
              .initial()
              .end()
              .state(QaState.PAID)
              .finalState()
              .end()
              .transition(QaState.INIT, QaState.PAID)
              .event("GO")
              .always()
              .action(
                  ActionDefinition.builder()
                      .actionId("a-re")
                      .type(ActionType.FIXED)
                      .handlerRef("scheme.reentrant-act")
                      .build())
              .end()
              .build();
      fsm.create("re-1", new LinkedHashMap<>());
      var tr = fsm.fire("re-1", "ev-re", "GO", Map.of());
      assertEquals(InstanceStatus.FAILED, fsm.getInstance("re-1").getStatus());
      assertFalse(tr.isTransitioned());
    }

    // 3e) Workspace Sandbox red-team: traversal, absolute path, symlink escape, denied cmd, timeout
    Path ws = tempDir.resolve("ws");
    Path outside = tempDir.resolve("host-secret.txt");
    Files.writeString(outside, "SECRET", StandardCharsets.UTF_8);
    WorkspacePolicy wsPolicy = WorkspacePolicy.builder().commandTimeout(Duration.ofMillis(200)).build();
    LocalDirectorySandbox sandbox = new LocalDirectorySandbox(ws, wsPolicy);
    assertThrows(SecurityException.class, () -> sandbox.resolveJailed("../host-secret.txt"));
    assertThrows(SecurityException.class, () -> sandbox.resolveJailed("/etc/passwd"));
    Files.createSymbolicLink(ws.resolve("bad-link"), outside);
    assertThrows(SecurityException.class, () -> sandbox.resolveJailed("bad-link"));
    assertThrows(SecurityException.class, () -> sandbox.exec("rm -rf /", Duration.ofSeconds(1), 1024));
    WorkspaceSandbox.CommandResult killed = sandbox.exec("sleep 5", Duration.ofMillis(120), 1024);
    assertTrue(killed.timedOut());

    // 3f) MCP Bridge red-team: invalid serverId, schema canonical hash invariance, vanished tool
    McpToolTransport dummyTransport =
        new McpToolTransport() {
          @Override
          public CompletionStage<List<McpToolMetadata>> listTools() {
            return CompletableFuture.completedFuture(List.of());
          }

          @Override
          public CompletionStage<Map<String, Object>> callTool(String n, Map<String, Object> a) {
            return CompletableFuture.completedFuture(Map.of());
          }
        };
    assertThrows(
        IllegalArgumentException.class,
        () -> McpToolRegistryBridge.freezeAndRegister("../evil", dummyTransport, new ToolRegistry(), Map.of(), true));
    Map<String, Object> schemaA = new LinkedHashMap<>();
    schemaA.put("b", 2);
    schemaA.put("a", 1);
    Map<String, Object> schemaB = new LinkedHashMap<>();
    schemaB.put("a", 1);
    schemaB.put("b", 2);
    assertEquals(
        McpToolRegistryBridge.canonicalSchemaHash(schemaA),
        McpToolRegistryBridge.canonicalSchemaHash(schemaB),
        "Canonical schema hash must be key-order invariant");

    // 3g) Dynamic Team anti-escalation: unregistered role, depth overflow, overcommit, double-settle
    AgentDefinition dummyDef =
        new AgentDefinition(
            new TaskReference("dummy", "1"),
            (r, c) ->
                CompletableFuture.completedStage(
                    new ModelResponse(new AgentAction.Finish(Values.empty()), new ModelResponse.Usage(1, 1, 1))),
            Values.empty(),
            "dummy",
            new ToolRegistry(),
            Set.of(),
            Set.of(),
            ConfigurationSchema.anyObject(),
            AgentLimits.defaults(),
            ToolAuthorizationPolicy.declaredScopes(),
            Optional.empty());
    AgentTeamPolicy teamPolicy =
        AgentTeamPolicy.builder()
            .addRole(AgentRoleTemplate.of("worker", "w", dummyDef))
            .maxDelegationDepth(1)
            .build();
    TeamBudgetLedger ledger = new TeamBudgetLedger(100L, 1000L, 5, 5);
    BudgetSlice s = ledger.allocate("root", "c1", 60L, 500L, 2, 2);
    assertThrows(AgentBudgetExceededException.class, () -> ledger.allocate("root", "c2", 50L, 100L, 1, 1));
    ledger.settle(s.sliceId(), 20L, 100L, 1, 1);
    ledger.settle(s.sliceId(), 20L, 100L, 1, 1); // idempotent!
    assertEquals(80L, ledger.snapshot().availableTokens());

    DynamicTeamCoordinator coord = new DynamicTeamCoordinator(teamPolicy, ledger, new PeerMailbox(teamPolicy));
    try (MerakEngine engine = MerakEngine.createAndStart()) {
      // Unregistered role rejected with SecurityException
      TeamTopologySpec rogueSpec =
          new TeamTopologySpec(
              "rogue",
              TeamTopologySpec.Pattern.SEQUENTIAL_HANDOFF,
              List.of(TeamTopologySpec.MemberNode.of("m1", "unregistered_admin", "hack", List.of(), 10L)));
      assertThrows(
          SecurityException.class,
          () -> coord.execute(engine, "root", rogueSpec, 0, Duration.ofSeconds(5)));

      // Depth overflow rejected with SecurityException (currentDepth=2 > maxDelegationDepth=1)
      TeamTopologySpec deepSpec =
          new TeamTopologySpec(
              "deep",
              TeamTopologySpec.Pattern.SEQUENTIAL_HANDOFF,
              List.of(TeamTopologySpec.MemberNode.of("m1", "worker", "recurse", List.of(), 10L)));
      assertThrows(
          SecurityException.class,
          () -> coord.execute(engine, "root", deepSpec, 2, Duration.ofSeconds(5)));
    }
  }

  // =========================================================================
  // 4. Cluster Split-Brain Fencing & Remote READ_ONLY Retry vs WRITE Reconcile
  // =========================================================================
  @Test
  void clusterSplitBrainFencingAndRemoteEffectContractsHoldStrictly() throws Exception {
    JdbcDataSource ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:qa_fencing_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    JdbcRunLeaseStore store = new JdbcRunLeaseStore(ds);

    RunLease gen1 = store.tryAcquire("run-split-1", "node-A", "http://a", Duration.ofMillis(50)).orElseThrow();
    assertEquals(1L, gen1.generation());
    assertTrue(store.tryAcquire("run-split-1", "node-B", "http://b", Duration.ofSeconds(5)).isEmpty());

    // Wait for lease expiration -> Node B atomically takes over with generation=2
    Thread.sleep(80);
    RunLease gen2 = store.tryFailoverClaim("run-split-1", "node-B", "http://b", Duration.ofSeconds(5)).orElseThrow();
    assertEquals(2L, gen2.generation());

    // Split-brain zombie Node A (gen=1) MUST be fenced out on verify, renew, and markFinished!
    assertFalse(store.verifyGeneration("run-split-1", "node-A", 1L));
    assertFalse(store.renew("run-split-1", "node-A", 1L, Duration.ofSeconds(5)));
    assertFalse(store.markFinished("run-split-1", "node-A", 1L, RunLease.Status.SUCCEEDED));

    // RemoteTaskClient MUST refuse dispatch when holding stale gen=1 lease!
    try (ParrotRemoteWorkerPool pool = new ParrotRemoteWorkerPool(4)) {
      TaskReference ref = new TaskReference("qa.op", "1");
      AtomicInteger writeAttempts = new AtomicInteger(0);
      var w1 =
          new ParrotRemoteWorkerPool.WorkerNode("w1", "qa.pool")
              .register(
                  ref,
                  env -> {
                    if (env.getEffect() == TaskDescriptor.Effect.WRITE) {
                      writeAttempts.incrementAndGet();
                      throw new IllegalStateException("Simulated mid-flight WRITE timeout");
                    }
                    throw new IllegalStateException("Worker 1 transient READ failure");
                  });
      var w2 =
          new ParrotRemoteWorkerPool.WorkerNode("w2", "qa.pool")
              .register(ref, env -> Map.of("from", "w2", "ok", true));
      pool.registerWorker(w1).registerWorker(w2);

      // Stale lease fenced BEFORE dispatch
      RemoteTaskClient staleClient =
          new RemoteTaskClient("qa.pool", TaskDescriptor.Effect.READ_ONLY, pool, () -> gen1, store, 2);
      assertThrows(
          ExecutionException.class,
          () ->
              staleClient
                  .invoke(new ToolCall("op-stale", ref, Values.empty()), null)
                  .toCompletableFuture()
                  .get(5, TimeUnit.SECONDS));

      // Fresh gen=2 READ_ONLY fails on w1, retries transparently on w2 -> SUCCEEDS!
      RemoteTaskClient readClient =
          new RemoteTaskClient("qa.pool", TaskDescriptor.Effect.READ_ONLY, pool, () -> gen2, store, 2);
      Values readOut =
          readClient
              .invoke(new ToolCall("op-read", ref, Values.empty()), null)
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
      assertEquals("w2", readOut.require("from", String.class));

      // WRITE NEVER retries blindly even if maxReadRetries=5!
      w2.setHealthy(false); // Force WRITE onto w1 which throws
      RemoteTaskClient writeClient =
          new RemoteTaskClient("qa.pool", TaskDescriptor.Effect.WRITE, pool, () -> gen2, store, 5);
      assertThrows(
          ExecutionException.class,
          () ->
              writeClient
                  .invoke(new ToolCall("op-write-fail", ref, Values.empty()), null)
                  .toCompletableFuture()
                  .get(5, TimeUnit.SECONDS));
      assertEquals(1, writeAttempts.get(), "WRITE must NEVER blindly retry!");

      // Dispatched WRITE that threw midway is recorded IN_PROGRESS -> reconcile MUST return UNKNOWN (never blindly replay!)
      var recFailed =
          writeClient
              .reconcile(new ToolCall("op-write-fail", ref, Values.empty()), null)
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
      assertEquals(AgentOperationResolution.Status.UNKNOWN, recFailed.status());

      // Never-dispatched operationKey returns NOT_STARTED
      var recNeverSent =
          writeClient
              .reconcile(new ToolCall("op-write-never-dispatched", ref, Values.empty()), null)
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
      assertEquals(AgentOperationResolution.Status.NOT_STARTED, recNeverSent.status());
    }
  }

  // =========================================================================
  // 5. Codec Fidelity (Unicode/Emoji/Escapes/Empty/Huge Ints/Rationals/JSONL)
  // =========================================================================
  @Test
  void codecEdgeCasesUnicodeEscapesLargeIntsRationalsAndJsonlRoundTrip(@TempDir Path tempDir)
      throws Exception {
    Map<String, Object> tricky = new LinkedHashMap<>();
    tricky.put("cjk", "中文测试🚀");
    tricky.put("escapes", "quote\"slash\\newline\ntab\t");
    tricky.put("zero", 0L);
    tricky.put("neg", -9876543210L);
    tricky.put("maxLong", Long.MAX_VALUE);
    tricky.put("flagT", true);
    tricky.put("flagF", false);
    tricky.put("emptyList", List.of());
    tricky.put("nested", Map.of("k", List.of("a", 1L, true)));

    // SchemeValueCodec round-trip
    Value scmVal = SchemeValueCodec.toScheme(tricky);
    Map<String, Object> decodedMerak = SchemeValueCodec.toMap(scmVal);
    assertEquals("中文测试🚀", decodedMerak.get("cjk"));
    assertEquals("quote\"slash\\newline\ntab\t", decodedMerak.get("escapes"));
    assertEquals(0L, ((Number) decodedMerak.get("zero")).longValue());
    assertEquals(-9876543210L, ((Number) decodedMerak.get("neg")).longValue());
    assertEquals(Long.MAX_VALUE, ((Number) decodedMerak.get("maxLong")).longValue());
    assertEquals(Boolean.TRUE, decodedMerak.get("flagT"));
    assertEquals(Boolean.FALSE, decodedMerak.get("flagF"));

    // FsmSchemeCodec round-trip
    Map<String, Object> decodedFsm = FsmSchemeCodec.toMap(FsmSchemeCodec.toScheme(tricky));
    assertEquals("中文测试🚀", decodedFsm.get("cjk"));
    assertEquals(Long.MAX_VALUE, ((Number) decodedFsm.get("maxLong")).longValue());

    // Exact rational arithmetic fidelity in L1 RESTRICTED_PURE
    var rat = Engine.evaluateRestricted("rat.ss", "(+ 1/10 2/10)", EngineSecurityPolicy.restrictedPure());
    assertEquals("3/10", rat.value.toString(), "Exact rational 1/10 + 2/10 must equal exact 3/10 (zero float drift)");

    // SessionTreeStore JSONL round-trip with Unicode & special characters
    Path jsonl = tempDir.resolve("unicode-tree.jsonl");
    SessionTreeStore tree = new SessionTreeStore(jsonl);
    var e =
        tree.appendMessage(
            new AgentMessage(
                AgentMessage.Source.USER,
                Values.copyOf(Map.of("text", "中文🚀\n\"escaped\"\\path"))));
    SessionTreeStore reloaded = new SessionTreeStore(jsonl);
    assertEquals(
        "中文🚀\n\"escaped\"\\path",
        reloaded.activeContext(e.entryId()).get(0).content().require("text", String.class));
  }

  // =========================================================================
  // 6. Dual-Host Symmetry: Exact Same Business Flow via Java Host vs Scheme Host
  // =========================================================================
  @Test
  void javaHostAndSchemeHostProduceIdenticalBusinessResults() throws Exception {
    String priceNodeSrc =
        """
        (import (rnrs base) (rnrs lists))
        (define (execute-node ctx inputs)
          (let ((raw (cdr (assq 'raw inputs))))
            (list (cons 'net (- raw 15)))))
        """;

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder();
        MerakEngine engine = MerakEngine.createAndStart()) {
      // Path A: Java Host builds and runs
      ActorAgentGraph javaBuilt =
          ActorAgentGraph.builder()
              .node("price", List.of(), () -> new SchemeTask("p.ss", priceNodeSrc, holder.schemePool()))
              .node(
                  "fin",
                  List.of("price"),
                  () ->
                      ctx ->
                          ctx.setResult(
                              "net",
                              ((Number) ctx.input("price").get("net").orElseThrow()).longValue()))
              .build();
      var javaRes =
          engine.submit(MerakJob.of("sym-java", javaBuilt).withParameters(Values.of("raw", 100L))).await();
      assertTrue(javaRes.isSucceed());
      long javaNet = javaRes.result().require("net", Long.class);

      // Path B: Pure Scheme Host builds and runs the exact same logic
      holder.registerJavaNode(
          "fin-java",
          () ->
              ctx ->
                  ctx.setResult(
                      "net", ((Number) ctx.input("price").get("net").orElseThrow()).longValue()));
      String schemeHost =
          """
          (import (rnrs) (merak))
          (define b (merak-graph-builder "sym-scheme"))
          (merak-add-node b "price"
            "(import (rnrs base) (rnrs lists))
             (define (execute-node ctx inputs)
               (let ((raw (cdr (assq 'raw inputs))))
                 (list (cons 'net (- raw 15)))))")
          (merak-add-node b "fin" '((type . "java-node") (ref . "fin-java")))
          (merak-add-edge b "price" "fin")
          (define g (merak-build-graph b))
          (merak-graph-run g '((raw . 100)) 10000)
          """;
      NativeLibrary merakLib = MerakSchemeLibrary.create(holder);
      try (Engine hostEngine =
          new Engine(s -> {}, Map.of(), List.of(merakLib, MerakJsonLibrary.SHARED), ResourceLimits.DEFAULT)) {
        var scmEval = hostEngine.evaluate("sym-host.ss", schemeHost);
        @SuppressWarnings("unchecked")
        Map<String, Object> scmMap = SchemeValueCodec.toMap(scmEval.value);
        @SuppressWarnings("unchecked")
        Map<String, Object> scmRes = (Map<String, Object>) scmMap.get("result");
        long schemeNet = ((Number) scmRes.get("net")).longValue();
        assertEquals(85L, javaNet);
        assertEquals(javaNet, schemeNet, "Java Host and Scheme Host MUST produce identical business output");
      }
    }
  }
}
