package example.agentcluster;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import merak.ExtensionRegistry;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.agent.*;
import merak.agent.kit.hooks.AgentHook;
import merak.agent.kit.hooks.HookedAgentAdapters;
import merak.agent.kit.session.SessionTreeStore;
import merak.agent.kit.skills.SkillRegistry;
import merak.agent.team.*;
import merak.api.MerakJob;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.cluster.api.*;
import merak.fsm.core.StateMachineBuilder;
import merak.fsm.core.StateMachineEngine;
import merak.fsm.definition.ActionDefinition;
import merak.fsm.definition.ConditionDefinition;
import merak.fsm.scheme.*;
import merak.fsm.spi.ActionType;
import merak.fsm.spi.ConditionType;
import merak.graph.*;
import merak.scheme.*;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * World-class P1 &amp; P2 verification suite covering:
 *
 * <ul>
 *   <li><b>P1.3a</b>: Real HTTP ModelClient protocol error matrix (429, 500, truncated JSON, read
 *       timeout, and valid multi-turn tool execution);
 *   <li><b>P1.3b</b>: Extra boundary &amp; edge-case unit/stress tests (SessionTree corrupt JSONL,
 *       SkillRegistry malformed frontmatter/escape, AgentHook ordering &amp; exception isolation,
 *       16-thread PeerMailbox stress, RemoteTaskClient IN_PROGRESS reconciliation);
 *   <li><b>P2.1</b>: 2,000-cycle sustained endurance/soak test asserting zero errors, bounded live
 *       thread count, and bounded post-GC heap usage;
 *   <li><b>P2.2</b>: Real PostgreSQL 17 JDBC verification (when {@code -Dmerak.pg.url=...} is
 *       provided) testing {@link JdbcRunStore}, {@link JdbcRunLeaseStore} 16-thread race &amp;
 *       fencing, and {@link JdbcOperationLedger} persistence!
 * </ul>
 */
@Timeout(180)
class WorldClassBoundaryPgAndSoakTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  enum SoakState {
    OPEN,
    CLOSED
  }

  // =========================================================================
  // P1.3a: Real HTTP Model Server Protocol Error & Multi-Turn Boundary Matrix
  // =========================================================================
  @Test
  void realHttpModelClientBoundaryMatrixHandles429And500AndMalformedJsonAndTimeout() throws Exception {
    AtomicReference<String> mode = new AtomicReference<>("429");
    AtomicInteger multiTurnStep = new AtomicInteger(0);

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    ExecutorService httpPool = Executors.newCachedThreadPool();
    server.setExecutor(httpPool);
    server.createContext(
        "/v1/complete",
        ex -> {
          String cur = mode.get();
          switch (cur) {
            case "429" -> {
              byte[] body = "{\"error\":\"rate_limited\"}".getBytes(StandardCharsets.UTF_8);
              ex.sendResponseHeaders(429, body.length);
              ex.getResponseBody().write(body);
              ex.close();
            }
            case "500" -> {
              byte[] body = "upstream crash".getBytes(StandardCharsets.UTF_8);
              ex.sendResponseHeaders(500, body.length);
              ex.getResponseBody().write(body);
              ex.close();
            }
            case "truncated" -> {
              byte[] body = "{\"action\":\"finish\",\"output\":{".getBytes(StandardCharsets.UTF_8);
              ex.sendResponseHeaders(200, body.length);
              ex.getResponseBody().write(body);
              ex.close();
            }
            case "slow" -> {
              try {
                Thread.sleep(2000);
              } catch (InterruptedException ignored) {
              }
              byte[] body = "{\"action\":\"finish\"}".getBytes(StandardCharsets.UTF_8);
              ex.sendResponseHeaders(200, body.length);
              ex.getResponseBody().write(body);
              ex.close();
            }
            default -> {
              int step = multiTurnStep.incrementAndGet();
              String json =
                  step == 1
                      ? "{\"action\":\"call_tool\",\"tool\":\"math.add\",\"version\":\"1\",\"args\":{\"a\":17,\"b\":25}}"
                      : "{\"action\":\"finish\",\"answer\":42}";
              byte[] body = json.getBytes(StandardCharsets.UTF_8);
              ex.getResponseHeaders().add("Content-Type", "application/json");
              ex.sendResponseHeaders(200, body.length);
              ex.getResponseBody().write(body);
              ex.close();
            }
          }
        });
    server.start();

    try {
      URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1/complete");
      HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

      ModelClient realHttpModel =
          (req, ctx) -> {
            HttpRequest hr =
                HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofMillis(400))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"goal\":\"" + req.goal() + "\"}"))
                    .build();
            return http.sendAsync(hr, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                .thenApply(
                    resp -> {
                      if (resp.statusCode() == 429) {
                        throw new IllegalStateException("HTTP_429_RATE_LIMIT");
                      }
                      if (resp.statusCode() >= 500) {
                        throw new IllegalStateException("HTTP_500_SERVER_ERROR");
                      }
                      try {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> m = MAPPER.readValue(resp.body(), LinkedHashMap.class);
                        if ("call_tool".equals(m.get("action"))) {
                          @SuppressWarnings("unchecked")
                          Map<String, Object> args = (Map<String, Object>) m.get("args");
                          return new ModelResponse(
                              new AgentAction.CallTools(
                                  List.of(
                                      new ToolCall(
                                          "tc-1",
                                          new TaskReference(
                                              String.valueOf(m.get("tool")),
                                              String.valueOf(m.get("version"))),
                                          Values.copyOf(args)))),
                              new ModelResponse.Usage(10, 5, 15));
                        }
                        return new ModelResponse(
                            new AgentAction.Finish(Values.of("answer", ((Number) m.get("answer")).intValue())),
                            new ModelResponse.Usage(10, 5, 15));
                      } catch (Exception parseErr) {
                        throw new CompletionException("MALFORMED_MODEL_JSON", parseErr);
                      }
                    });
          };

      TaskReference addRef = new TaskReference("math.add", "1");
      ToolRegistry tools = new ToolRegistry();
      tools.register(
          new ToolDescriptor(
              addRef,
              ConfigurationSchema.anyObject(),
              ConfigurationSchema.anyObject(),
              TaskDescriptor.Effect.READ_ONLY,
              TaskDescriptor.Recovery.REPLAY_SAFE,
              Duration.ofSeconds(5),
              "math",
              2,
              0L,
              Set.of("math.read"),
              false,
              CancellationCapability.REQUEST_ONLY),
          (call, ctx) -> {
            int a = ((Number) call.arguments().get("a").orElse(0)).intValue();
            int b = ((Number) call.arguments().get("b").orElse(0)).intValue();
            return CompletableFuture.completedStage(Values.of("sum", a + b));
          });

      AgentDefinition def =
          new AgentDefinition(
              new TaskReference("real-http-model", "1"),
              realHttpModel,
              Values.empty(),
              "HTTP model test",
              tools,
              Set.of(addRef),
              Set.of("math.read"),
              ConfigurationSchema.anyObject(),
              AgentLimits.defaults(),
              ToolAuthorizationPolicy.declaredScopes(),
              Optional.empty());

      try (MerakEngine engine = MerakEngine.createAndStart()) {
        // 429, 500, truncated JSON, and slow timeout MUST all fail cleanly
        for (String errMode : List.of("429", "500", "truncated", "slow")) {
          mode.set(errMode);
          var res = engine.submit(AgentJobs.job("http-" + errMode, def, AgentInput.goal("test"))).await();
          assertTrue(res.isFailed(), "Expected failure for HTTP mode: " + errMode);
        }

        // Valid multi-turn HTTP model + tool execution MUST succeed!
        mode.set("ok");
        var okRes = engine.submit(AgentJobs.job("http-ok", def, AgentInput.goal("add 17 25"))).await();
        assertTrue(okRes.isSucceed(), () -> String.valueOf(okRes.cause()));
        assertEquals(42, AgentResult.from(okRes.result()).output().require("answer", Integer.class));
        assertEquals(2, multiTurnStep.get());
      }
    } finally {
      server.stop(0);
      httpPool.shutdownNow();
    }
  }

  // =========================================================================
  // P1.3b: Deep Gap Unit & Concurrency Boundary Tests
  // =========================================================================
  @Test
  void agentKitHooksSkillsSessionTreePeerMailboxAndInProgressReconcileBoundaries(@TempDir Path dir)
      throws Exception {
    // 1) SessionTreeStore: corrupt non-tail JSONL lines must be rejected deterministically
    //    (while a torn final tail line from a crash is recovered cleanly).
    Path corruptFile = dir.resolve("corrupt.jsonl");
    Files.writeString(
        corruptFile,
        "{NOT-JSON-LINE\n{\"id\":\"e2\",\"parentId\":null,\"kind\":\"MESSAGE\",\"role\":\"USER\",\"content\":\"ok\",\"createdAt\":1}\n",
        StandardCharsets.UTF_8);
    assertThrows(Exception.class, () -> new SessionTreeStore(corruptFile));

    // 2) SkillRegistry: malformed/missing frontmatter & unknown skill load rejected cleanly
    Path badSkillDir = dir.resolve("skills/bad-skill");
    Files.createDirectories(badSkillDir);
    Files.writeString(badSkillDir.resolve("SKILL.md"), "No frontmatter at all\n", StandardCharsets.UTF_8);
    SkillRegistry skills = new SkillRegistry().scanDirectory(dir.resolve("skills"));
    ToolRegistry skillTools = new ToolRegistry();
    skills.registerLoadTool(skillTools);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            skillTools
                .resolve(SkillRegistry.SKILL_LOAD)
                .client()
                .invoke(new ToolCall("s-bad", SkillRegistry.SKILL_LOAD, Values.of("name", "../etc/passwd")), null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS));

    // 3) AgentHook: short-circuit DENY prevents subsequent hooks & tool invocation, and hook exception fails safely
    List<String> order = new ArrayList<>();
    AgentHook h1 =
        new AgentHook() {
          @Override
          public HookOutcome beforeTool(ToolCall call, AgentCallContext ctx) {
            order.add("h1");
            return "deny".equals(call.arguments().get("mode").orElse(""))
                ? HookOutcome.deny("h1-denied")
                : HookOutcome.allow();
          }
        };
    AgentHook h2 =
        new AgentHook() {
          @Override
          public HookOutcome beforeTool(ToolCall call, AgentCallContext ctx) {
            order.add("h2");
            if ("throw".equals(call.arguments().get("mode").orElse(""))) {
              throw new IllegalStateException("hook-boom");
            }
            return HookOutcome.allow();
          }
        };
    AtomicInteger toolInvoked = new AtomicInteger(0);
    ToolClient wrapped =
        HookedAgentAdapters.wrapTool(
            (call, ctx) -> {
              toolInvoked.incrementAndGet();
              return CompletableFuture.completedStage(Values.of("ok", true));
            },
            List.of(h1, h2));

    assertThrows(
        ExecutionException.class,
        () ->
            wrapped
                .invoke(new ToolCall("t1", new TaskReference("x", "1"), Values.of("mode", "deny")), null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS));
    assertEquals(List.of("h1"), order, "h2 must NOT run after h1 denies!");
    assertEquals(0, toolInvoked.get());

    assertThrows(
        IllegalStateException.class,
        () ->
            wrapped
                .invoke(new ToolCall("t2", new TaskReference("x", "1"), Values.of("mode", "throw")), null)
                .toCompletableFuture()
                .get(3, TimeUnit.SECONDS));
    assertEquals(0, toolInvoked.get(), "Tool must NOT execute when hook throws!");

    // 4) PeerMailbox 16-thread concurrent send/poll stress -> zero lost messages or sequence collisions!
    AgentDefinition dummy =
        new AgentDefinition(
            new TaskReference("mb-dummy", "1"),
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
    AgentTeamPolicy mbPolicy =
        AgentTeamPolicy.builder()
            .addRole(AgentRoleTemplate.of("sender", "s", dummy))
            .addRole(AgentRoleTemplate.of("receiver", "r", dummy))
            .allowPeerRoute("sender", "receiver")
            .maxPeerMessages(500)
            .maxPeerMessageBytes(1024)
            .build();
    PeerMailbox mailbox = new PeerMailbox(mbPolicy);
    ExecutorService pool = Executors.newFixedThreadPool(16);
    try {
      Set<Long> seqs = ConcurrentHashMap.newKeySet();
      List<Future<Void>> futs = new ArrayList<>();
      for (int i = 0; i < 160; i++) {
        final int idx = i;
        futs.add(
            pool.submit(
                () -> {
                  var msg = mailbox.send("sender", "receiver", "ping", Values.of("idx", idx));
                  assertTrue(seqs.add(msg.sequence()), "Duplicate PeerMailbox sequence: " + msg.sequence());
                  return null;
                }));
      }
      for (var f : futs) f.get(10, TimeUnit.SECONDS);
      assertEquals(160, seqs.size());
      assertEquals(160, mailbox.poll("receiver").size());
      assertEquals(0, mailbox.poll("receiver").size());
    } finally {
      pool.shutdownNow();
    }

    // 5) RemoteTaskClient reconcile maps IN_PROGRESS -> AgentOperationResolution.Status.UNKNOWN
    RemoteTaskTransport inProgTransport =
        new RemoteTaskTransport() {
          @Override
          public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope e) {
            return CompletableFuture.failedStage(new IllegalStateException("timeout"));
          }

          @Override
          public CompletionStage<RemoteTaskResult> reconcile(String wp, String opKey) {
            return CompletableFuture.completedStage(
                new RemoteTaskResult(opKey, RemoteTaskResult.Status.IN_PROGRESS, "w1", Map.of(), ""));
          }
        };
    RemoteTaskClient rc =
        new RemoteTaskClient("p", TaskDescriptor.Effect.WRITE, inProgTransport, null, null, 0);
    var rec =
        rc.reconcile(new ToolCall("op-ip", new TaskReference("t", "1"), Values.empty()), null)
            .toCompletableFuture()
            .get(3, TimeUnit.SECONDS);
    assertEquals(AgentOperationResolution.Status.UNKNOWN, rec.status());
  }

  // =========================================================================
  // P2.1: 2,000-Cycle Sustained Soak / Endurance Test (Thread & Heap Guard)
  // =========================================================================
  @Test
  void sustained2000CycleSoakTestShowsZeroErrorsAndBoundedThreadsAndHeap() throws Exception {
    int cycles = Integer.getInteger("merak.soak.cycles", 2000);
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder();
        SchemeFsmRuntime fsmRuntime = new SchemeFsmRuntime();
        MerakEngine engine = MerakEngine.createAndStart()) {

      String schemeNode =
          "(import (rnrs base) (rnrs lists)) (define (execute-node ctx in) (list (cons 'v (+ (cdr (assq 'x in)) 1))))";
      ActorAgentGraph dag =
          ActorAgentGraph.builder()
              .node("s", List.of(), () -> new SchemeTask("soak.ss", schemeNode, holder.schemePool()))
              .node(
                  "r",
                  List.of("s"),
                  () ->
                      ctx ->
                          ctx.setResult("v", ((Number) ctx.input("s").get("v").orElseThrow()).longValue()))
              .build();

      SchemeScriptRegistry scripts = new SchemeScriptRegistry();
      scripts.register("g", "(import (rnrs)) (define (evaluate-condition m ctx) #t)");
      scripts.register(
          "a", "(import (rnrs)) (define (execute-action m ctx) '((ok . #t) (outputs . (\"ok\"))))");
      StateMachineEngine<SoakState, Map<String, Object>> fsm =
          StateMachineBuilder.<SoakState, Map<String, Object>>create("soak-fsm", SoakState.class)
              .conditionEvaluator(new SchemeConditionEvaluator(scripts, fsmRuntime))
              .actionHandler(new SchemeActionHandler(scripts, fsmRuntime))
              .state(SoakState.OPEN)
              .initial()
              .end()
              .state(SoakState.CLOSED)
              .finalState()
              .end()
              .transition(SoakState.OPEN, SoakState.CLOSED)
              .event("CLOSE")
              .when(
                  ConditionDefinition.builder()
                      .conditionId("c")
                      .type(ConditionType.COMPOSITE)
                      .expression("g")
                      .build())
              .action(
                  ActionDefinition.builder()
                      .actionId("a")
                      .type(ActionType.FIXED)
                      .handlerRef("scheme.a")
                      .build())
              .end()
              .build();

      // Warmup 50 DAG + FSM cycles so lazy executor/runtime pools settle before baseline sampling
      for (int i = 0; i < 50; i++) {
        assertTrue(engine.submit(MerakJob.of("w-" + i, dag).withParameters(Values.of("x", (long) i))).await().isSucceed());
        if (i < 16) {
          String wid = "wfsm-" + i;
          fsm.create(wid, new LinkedHashMap<>());
          assertTrue(fsm.fire(wid, "wev-" + i, "CLOSE", Map.of()).isTransitioned());
        }
      }
      System.gc();
      Thread.sleep(100);
      int baselineThreads = ManagementFactory.getThreadMXBean().getThreadCount();
      long baselineHeapMb =
          (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

      for (int i = 0; i < cycles; i++) {
        final int cycle = i;
        var res =
            engine.submit(MerakJob.of("soak-" + i, dag).withParameters(Values.of("x", (long) i))).await();
        assertTrue(res.isSucceed(), () -> "Soak DAG failed at cycle " + cycle + ": " + res.cause());
        assertEquals(i + 1L, res.result().require("v", Long.class));

        if (i % 4 == 0) {
          String id = "fsm-" + i;
          fsm.create(id, new LinkedHashMap<>());
          var tr = fsm.fire(id, "ev-" + i, "CLOSE", Map.of());
          assertTrue(tr.isTransitioned());
        }
      }

      System.gc();
      Thread.sleep(150);
      int finalThreads = ManagementFactory.getThreadMXBean().getThreadCount();
      long finalHeapMb =
          (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);
      System.out.println(
          "  [Soak " + cycles + " cycles] threads: " + baselineThreads + " -> " + finalThreads
              + " | heapMB: " + baselineHeapMb + " -> " + finalHeapMb);

      assertTrue(
          finalThreads - baselineThreads <= 24,
          "Suspected thread leak: baseline=" + baselineThreads + ", final=" + finalThreads);
      assertTrue(
          finalHeapMb - baselineHeapMb <= 256,
          "Suspected heap leak: baselineMB=" + baselineHeapMb + ", finalMB=" + finalHeapMb);
    }
  }

  // =========================================================================
  // P2.2: REAL PostgreSQL 17 JDBC Verification (JdbcRunStore + LeaseStore + OperationLedger)
  // =========================================================================
  @Test
  void realPostgreSql17VerifiesRunStoreLeaseContentionFencingAndOperationLedger() throws Exception {
    String pgHost = System.getProperty("merak.pg.host");
    Assumptions.assumeTrue(
        pgHost != null && !pgHost.isBlank(),
        "Skipping real PostgreSQL 17 test (pass -Dmerak.pg.host=... -Dmerak.pg.port=... to enable)");

    int pgPort = Integer.getInteger("merak.pg.port", 5432);
    String pgDb = System.getProperty("merak.pg.db", "merak_qa");
    String pgUser = System.getProperty("merak.pg.user", "postgres");
    String pgPass = System.getProperty("merak.pg.pass", "postgres");

    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setServerNames(new String[] {pgHost});
    ds.setPortNumbers(new int[] {pgPort});
    ds.setDatabaseName(pgDb);
    ds.setUser(pgUser);
    ds.setPassword(pgPass);

    // 1) JdbcRunLeaseStore: 16-thread concurrent acquire contention -> strictly 1 winner on real PG17!
    JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
    String contestedRun = "pg17-race-" + UUID.randomUUID();
    ExecutorService racePool = Executors.newFixedThreadPool(16);
    AtomicInteger winners = new AtomicInteger(0);
    try {
      CountDownLatch startGate = new CountDownLatch(1);
      List<Future<Optional<RunLease>>> futs = new ArrayList<>();
      for (int i = 0; i < 16; i++) {
        final String node = "pg-node-" + i;
        futs.add(
            racePool.submit(
                () -> {
                  startGate.await();
                  return leaseStore.tryAcquire(contestedRun, node, "http://" + node, Duration.ofMillis(120));
                }));
      }
      startGate.countDown();
      RunLease winnerLease = null;
      for (var f : futs) {
        var opt = f.get(10, TimeUnit.SECONDS);
        if (opt.isPresent()) {
          winners.incrementAndGet();
          winnerLease = opt.get();
        }
      }
      assertEquals(1, winners.get(), "Exactly 1 node must win concurrent PostgreSQL lease acquire!");
      assertNotNull(winnerLease);

      // Failover fencing on real PG17
      Thread.sleep(160);
      RunLease gen2 =
          leaseStore.tryFailoverClaim(contestedRun, "pg-failover", "http://failover", Duration.ofSeconds(5))
              .orElseThrow();
      assertEquals(2L, gen2.generation());
      assertFalse(leaseStore.verifyGeneration(contestedRun, winnerLease.ownerNodeId(), 1L));
      assertTrue(leaseStore.verifyGeneration(contestedRun, "pg-failover", 2L));
      assertTrue(leaseStore.expireForRetry(contestedRun, "pg-failover", 2L));
      // Wave 2 hardening: expireForRetry immediately bumps generation (2 -> 3) to fence gen-2 zombies,
      // and the subsequent tryFailoverClaim advances generation again (3 -> 4).
      assertFalse(leaseStore.verifyGeneration(contestedRun, "pg-failover", 2L));
      RunLease genNext =
          leaseStore.tryFailoverClaim(contestedRun, "pg-retry-node", "http://retry", Duration.ofSeconds(5))
              .orElseThrow();
      assertEquals(4L, genNext.generation());
      assertTrue(leaseStore.markFinished(contestedRun, "pg-retry-node", genNext.generation(), RunLease.Status.SUCCEEDED));
    } finally {
      racePool.shutdownNow();
    }

    // 2) JdbcOperationLedger on real PG17
    JdbcOperationLedger opLedger = new JdbcOperationLedger(ds);
    String opKey = "pg17-op-" + UUID.randomUUID();
    opLedger.recordInProgress(opKey, "pg-w1");
    assertEquals(RemoteTaskResult.Status.IN_PROGRESS, opLedger.find(opKey).orElseThrow().getStatus());
    opLedger.recordCompleted(opKey, "pg-w1", Map.of("tx", "PG-TX-1", "amount", 777));
    var persisted = opLedger.find(opKey).orElseThrow();
    assertEquals(RemoteTaskResult.Status.COMPLETED, persisted.getStatus());
    assertEquals("PG-TX-1", persisted.getOutput().get("tx"));

    // 3) JdbcRunStore durable suspend + second-engine resume on real PG17!
    TaskDescriptor step1 =
        new TaskDescriptor(
            new TaskReference("pg.step1", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    TaskDescriptor step2 =
        new TaskDescriptor(
            new TaskReference("pg.step2", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    CountDownLatch step2Started = new CountDownLatch(1);
    AtomicInteger step2Calls = new AtomicInteger(0);
    CompletableFuture<TaskOutcome> step2Gate = new CompletableFuture<>();
    TaskRegistry reg =
        new TaskRegistry()
            .registerVersion(step1, cfg -> ctx -> ctx.setOutput("v", 100))
            .registerVersion(
                step2,
                cfg ->
                    (merak.api.AsyncTask)
                        ctx -> {
                          if (step2Calls.incrementAndGet() == 1) {
                            step2Started.countDown();
                            return step2Gate;
                          }
                          int v = ctx.input("s1").require("v", Integer.class);
                          return CompletableFuture.completedStage(
                              TaskOutcome.result(Values.of("total", v + 23)));
                        });
    NodeExecutionPolicy retryStep2 =
        new NodeExecutionPolicy(
            Duration.ofSeconds(15),
            Duration.ZERO,
            new RetryPolicy(
                3,
                Duration.ZERO,
                Duration.ZERO,
                1,
                0,
                Duration.ZERO,
                Set.of(RetryPolicy.FailureKind.TRANSIENT)),
            null);
    ActorAgentGraph graph =
        ActorAgentGraph.builder()
            .node("s1", List.of(), reg.bind(step1.reference(), Values.empty()))
            .policyNode("s2", List.of("s1"), retryStep2, reg.bind(step2.reference(), Values.empty()))
            .build();
    GraphRegistry graphs = new GraphRegistry();
    PublishedGraph pub = graphs.publish("pg17-durable", "1", "h1", graph, null);

    try (JdbcRunStore runStore = new JdbcRunStore(ds)) {
      UUID runId;
      try (MerakEngine e1 =
          MerakEngine.createAndStart(
              MerakConfigurator.builder()
                  .workerThreads(2)
                  .extensions(new ExtensionRegistry())
                  .durability(DurabilityOptions.using(runStore, graphs))
                  .build())) {
        var h = e1.submitDurable(MerakJob.published("pg17-job", pub)).toCompletableFuture().get(10, TimeUnit.SECONDS);
        runId = h.id();
        assertTrue(step2Started.await(10, TimeUnit.SECONDS));
        e1.suspend(runId).toCompletableFuture().get(10, TimeUnit.SECONDS);
      }
      try (MerakEngine e2 =
          MerakEngine.createAndStart(
              MerakConfigurator.builder()
                  .workerThreads(2)
                  .extensions(new ExtensionRegistry())
                  .durability(DurabilityOptions.using(runStore, graphs))
                  .build())) {
        var resumed = e2.resume(runId).toCompletableFuture().get(10, TimeUnit.SECONDS).await();
        assertTrue(resumed.isSucceed(), () -> "PG17 resume failed: " + resumed.cause());
        assertEquals(123, resumed.result().require("total", Integer.class));
      }
    }
    System.out.println("  [PG17 Real JDBC] Lease race/fencing + OperationLedger + JdbcRunStore suspend/resume ALL PASSED!");
  }
}
