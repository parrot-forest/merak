package example.agentcluster;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.ExtensionRegistry;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;

/**
 * Demo 1 (Phase 1):
 *
 * <ul>
 *   <li>Part A: Durable Named Multi-Agent Sessions ({@link AgentSessionOptions#durable}) surviving
 *       real JDBC {@code suspend} + second-engine {@code resume} takeover without re-executing
 *       completed agents.
 *   <li>Part B: Cross-round {@link AgentSessionOptions#resume} reopening a {@code FINISHED} named
 *       session with inherited conversation memory, incremented {@code epoch}, and cumulative
 *       token/cost accounting.
 * </ul>
 */
public final class DurableNamedSessionDemo {

  public static void main(String[] args) throws Exception {
    run();
  }

  private static AgentDefinition roleDefinition(String name, ModelClient client) {
    return new AgentDefinition(
        new TaskReference(name, "1"),
        client,
        Values.empty(),
        "system-rules-" + name,
        new ToolRegistry(),
        Set.of(),
        Set.of(),
        ConfigurationSchema.anyObject(),
        AgentLimits.defaults(),
        ToolAuthorizationPolicy.declaredScopes(),
        Optional.empty());
  }

  private static FanOutDefinition childFanOut(
      AgentDefinition definition, AgentSessionOptions options, String fanOutName) {
    return new FanOutDefinition(
        fanOutName,
        AgentJobs.graph(definition, options)
            .withOutputMapping(
                Map.of(
                    "agent",
                    ValueBinding.required(ValueReference.result("agent.result", "agent")))),
        new FanOutLimits(1, 2, 12, 1, 65536, 65536),
        FanOutDefinition.FailurePolicy.FAIL_FAST,
        FanOutDefinition.ResultMode.SINGLE_CHILD);
  }

  private static TaskBinding launchTask(String id, FanOutDefinition child, String goal) {
    TaskDescriptor desc =
        new TaskDescriptor(
            new TaskReference("demo.launch." + id, "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    return new TaskRegistry()
        .registerVersion(
            desc,
            cfg ->
                ctx ->
                    ctx.requestFanOut(
                        new FanOutRequest(
                            child.name(),
                            List.of(
                                new FanOutItem(
                                    "agent",
                                    Values.of(
                                        "agentInput",
                                        AgentInput.goal(goal).toValues().asMap()))))))
        .bind(desc.reference(), Values.empty());
  }

  private static TaskBinding mergeTask(String id, String firstNode, String secondNode) {
    TaskDescriptor desc =
        new TaskDescriptor(
            new TaskReference("demo.merge." + id, "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    return new TaskRegistry()
        .registerVersion(
            desc,
            cfg ->
                ctx -> {
                  ctx.setResult(
                      "first",
                      AgentResult.from(ctx.input(firstNode))
                          .output()
                          .require("text", String.class));
                  ctx.setResult(
                      "second",
                      AgentResult.from(ctx.input(secondNode))
                          .output()
                          .require("text", String.class));
                })
        .bind(desc.reference(), Values.empty());
  }

  public static void run() throws Exception {
    System.out.println("\n=== [Demo 1] Durable Named Multi-Agent Sessions & RESUME ===");

    // ---------------------------------------------------------------------
    // Part A: Durable Multi-Agent Team JDBC Suspend & Engine-2 Takeover
    // ---------------------------------------------------------------------
    Path tempDir = Files.createTempDirectory("merak-demo1-");
    JdbcDataSource ds = new JdbcDataSource();
    ds.setURL(
        "jdbc:h2:file:" + tempDir.resolve("durable-named-db") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");

    AtomicInteger plannerCalls = new AtomicInteger(0);
    AtomicInteger writerCalls = new AtomicInteger(0);
    CountDownLatch writerStarted = new CountDownLatch(1);
    CompletableFuture<ModelResponse> writerGate = new CompletableFuture<>();
    Map<String, ModelResponse> reconciled = new ConcurrentHashMap<>();

    ReconcilingModelClient plannerClient =
        new ReconcilingModelClient() {
          @Override
          public TaskReference recoveryReference() {
            return new TaskReference("demo.planner.reconcile", "1");
          }

          @Override
          public CompletionStage<ModelResponse> complete(ModelRequest req, AgentCallContext ctx) {
            plannerCalls.incrementAndGet();
            var resp =
                new ModelResponse(
                    new AgentAction.Finish(Values.of("text", "outline-v1")),
                    new ModelResponse.Usage(4, 2, 10));
            reconciled.put(ctx.operationKey(), resp);
            return CompletableFuture.completedStage(resp);
          }

          @Override
          public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
              ModelRequest req, AgentCallContext ctx) {
            var existing = reconciled.get(ctx.operationKey());
            return CompletableFuture.completedStage(
                existing != null
                    ? AgentOperationResolution.completed(existing)
                    : AgentOperationResolution.notStarted());
          }
        };

    ReconcilingModelClient writerClient =
        new ReconcilingModelClient() {
          @Override
          public TaskReference recoveryReference() {
            return new TaskReference("demo.writer.reconcile", "1");
          }

          @Override
          public CompletionStage<ModelResponse> complete(ModelRequest req, AgentCallContext ctx) {
            if (writerCalls.incrementAndGet() == 1) {
              writerStarted.countDown();
              return writerGate; // Simulate in-flight call interrupted by process suspend/crash
            }
            var resp =
                new ModelResponse(
                    new AgentAction.Finish(Values.of("text", "draft-after-engine2-takeover")),
                    new ModelResponse.Usage(6, 5, 20));
            reconciled.put(ctx.operationKey(), resp);
            return CompletableFuture.completedStage(resp);
          }

          @Override
          public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
              ModelRequest req, AgentCallContext ctx) {
            var existing = reconciled.get(ctx.operationKey());
            return CompletableFuture.completedStage(
                existing != null
                    ? AgentOperationResolution.completed(existing)
                    : AgentOperationResolution.notStarted());
          }
        };

    FanOutDefinition plannerChild =
        childFanOut(roleDefinition("planner-model", plannerClient), AgentSessionOptions.durable("planner"), "planner");
    FanOutDefinition writerChild =
        childFanOut(roleDefinition("writer-model", writerClient), AgentSessionOptions.durable("writer"), "writer");

    ActorAgentGraph durableTeamGraph =
        ActorAgentGraph.builder()
            .fanOutNode("plan", List.of(), plannerChild, launchTask("plan", plannerChild, "design outline"))
            .fanOutNode("write", List.of("plan"), writerChild, launchTask("write", writerChild, "write chapter"))
            .node("done", List.of("plan", "write"), mergeTask("done", "plan", "write"))
            .build();

    GraphRegistry graphs = new GraphRegistry();
    PublishedGraph published = graphs.publish("durable-team", "1", "h1", durableTeamGraph, null);

    try (JdbcRunStore store = new JdbcRunStore(ds)) {
      UUID runId;
      try (MerakEngine engine1 =
          MerakEngine.createAndStart(
              MerakConfigurator.builder()
                  .workerThreads(2)
                  .extensions(new ExtensionRegistry())
                  .durability(DurabilityOptions.using(store, graphs))
                  .build())) {
        var handle =
            engine1.submitDurable(MerakJob.published("team-job", published)).toCompletableFuture().get(10, TimeUnit.SECONDS);
        runId = handle.id();
        if (!writerStarted.await(10, TimeUnit.SECONDS)) {
          throw new AssertionError("Writer did not start");
        }
        engine1.suspend(runId).toCompletableFuture().get(10, TimeUnit.SECONDS);
      }

      // Engine 2 takes over from JDBC!
      try (MerakEngine engine2 =
          MerakEngine.createAndStart(
              MerakConfigurator.builder()
                  .workerThreads(2)
                  .extensions(new ExtensionRegistry())
                  .durability(DurabilityOptions.using(store, graphs))
                  .build())) {
        var resumed = engine2.resume(runId).toCompletableFuture().get(10, TimeUnit.SECONDS);
        var result = resumed.await();
        if (!result.isSucceed()) {
          throw new IllegalStateException("Engine-2 takeover failed", result.cause());
        }
        System.out.println(
            "  [Part A Takeover] plan="
                + result.result().require("first", String.class)
                + ", write="
                + result.result().require("second", String.class)
                + ", plannerCalls="
                + plannerCalls.get()
                + " (NOT re-executed!)");
        if (plannerCalls.get() != 1) {
          throw new AssertionError("Planner should not be re-executed after takeover");
        }
      }
    }

    // ---------------------------------------------------------------------
    // Part B: Cross-Round RESUME Reopening FINISHED Named Session w/ Memory
    // ---------------------------------------------------------------------
    AtomicInteger authorCalls = new AtomicInteger(0);
    CompletableFuture<Boolean> sawPriorDraft = new CompletableFuture<>();
    AgentDefinition authorDef =
        roleDefinition(
            "author",
            (req, ctx) -> {
              if (authorCalls.incrementAndGet() == 1) {
                return CompletableFuture.completedStage(
                    new ModelResponse(
                        new AgentAction.Finish(Values.of("text", "draft-v1")),
                        new ModelResponse.Usage(3, 2, 10)));
              }
              boolean found =
                  req.context().stream()
                      .anyMatch(
                          m ->
                              m.source() == AgentMessage.Source.ASSISTANT
                                  && "draft-v1".equals(m.content().get("text").orElse(null)));
              sawPriorDraft.complete(found);
              return CompletableFuture.completedStage(
                  new ModelResponse(
                      new AgentAction.Finish(Values.of("text", "draft-v2-with-memory")),
                      new ModelResponse.Usage(4, 3, 15)));
            });

    FanOutDefinition epoch1 = childFanOut(authorDef, AgentSessionOptions.durable("author"), "epoch1");
    FanOutDefinition epoch2 = childFanOut(authorDef, AgentSessionOptions.resume("author"), "epoch2");
    ActorAgentGraph resumeGraph =
        ActorAgentGraph.builder()
            .fanOutNode("draft1", List.of(), epoch1, launchTask("d1", epoch1, "write v1"))
            .fanOutNode("draft2", List.of("draft1"), epoch2, launchTask("d2", epoch2, "revise into v2"))
            .node("done", List.of("draft1", "draft2"), mergeTask("m", "draft1", "draft2"))
            .build();

    try (MerakEngine engine = MerakEngine.createAndStart()) {
      var handle = engine.submit(MerakJob.of("resume-session-demo", resumeGraph));
      var res = handle.await();
      if (!res.isSucceed()) {
        throw new IllegalStateException("RESUME demo failed", res.cause());
      }
      var meta = AgentEvent.latestSessionMetadata(handle, "author").orElseThrow();
      System.out.println(
          "  [Part B RESUME]   r1="
              + res.result().require("first", String.class)
              + ", r2="
              + res.result().require("second", String.class)
              + ", inheritedMemory="
              + sawPriorDraft.get(5, TimeUnit.SECONDS)
              + ", epoch="
              + meta.get("epoch").orElseThrow()
              + ", cumulativeTokens="
              + meta.get("cumulativeTokens").orElseThrow());
      if (!sawPriorDraft.get(5, TimeUnit.SECONDS)) {
        throw new AssertionError("Round 2 did not inherit Round 1 draft");
      }
    }
    System.out.println("  [OK] Demo 1 passed.");
  }
}
