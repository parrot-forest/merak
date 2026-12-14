package example.agentcluster;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import merak.agent.ToolCall;
import merak.api.*;
import merak.cluster.akka.AkkaClusterCoordinator;
import merak.cluster.api.*;
import merak.cluster.parrot.ParrotClusterCoordinator;
import merak.cluster.parrot.ParrotRemoteWorkerPool;
import merak.graph.*;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;

/**
 * Demo 4 (Phase 4): Remote & Cluster Modes — Mode A (Parrot Control Plane + Failover + Worker
 * Pool), Mode B (Real 2-Node Akka Typed ClusterSharding + Receptionist), and Mode C (Hybrid
 * Akka + Parrot via RemoteTaskTransport.Composite + WRITE Reconcile Contract).
 */
public final class ClusterDeploymentDemo {

  public static void main(String[] args) throws Exception {
    run();
  }

  private static int freePort() throws Exception {
    try (ServerSocket ss = new ServerSocket(0)) {
      return ss.getLocalPort();
    }
  }

  private static GraphRegistry approvalGraphRegistry() {
    TaskDescriptor waitDesc =
        new TaskDescriptor(
            new TaskReference("demo.cluster.wait", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    TaskDescriptor doneDesc =
        new TaskDescriptor(
            new TaskReference("demo.cluster.done", "1"),
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE);
    TaskRegistry tasks =
        new TaskRegistry()
            .registerVersion(
                waitDesc,
                cfg ->
                    (AsyncTask)
                        ctx ->
                            java.util.concurrent.CompletableFuture.completedStage(
                                TaskOutcome.waiting(
                                    Values.empty(),
                                    Values.empty(),
                                    new WaitRequest(
                                        "manager.approval",
                                        Values.empty(),
                                        ConfigurationSchema.anyObject(),
                                        Duration.ofSeconds(30),
                                        16_384))))
            .registerVersion(
                doneDesc,
                cfg ->
                    ctx -> {
                      WaitResult wr = WaitResult.from(ctx.input("wait"));
                      ctx.setResult("approved", wr.payload().require("approved", Boolean.class));
                      ctx.setResult("approver", wr.payload().require("approver", String.class));
                    });

    NodeExecutionPolicy retryWaitPolicy =
        new NodeExecutionPolicy(
            Duration.ofSeconds(30),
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
            .policyNode(
                "wait",
                List.of(),
                retryWaitPolicy,
                tasks.bind(waitDesc.reference(), Values.empty()))
            .node("done", List.of("wait"), tasks.bind(doneDesc.reference(), Values.empty()))
            .build();
    GraphRegistry registry = new GraphRegistry();
    registry.publish("cluster-approval", "1", "demo", graph, "live");
    return registry;
  }

  public static void run() throws Exception {
    System.out.println("\n=== [Demo 4] Remote & Cluster Modes (Parrot / Akka / Hybrid) ===");

    // --- Mode A: Parrot Multi-Node Control Plane + Crash Failover ---
    JdbcDataSource dsParrot = new JdbcDataSource();
    dsParrot.setURL("jdbc:h2:mem:demo_parrot_cluster_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    JdbcRunStore parrotRunStore = new JdbcRunStore(dsParrot);
    JdbcRunLeaseStore parrotLeases = new JdbcRunLeaseStore(dsParrot);
    GraphRegistry parrotGraphs = approvalGraphRegistry();

    try (ParrotClusterCoordinator nodeA =
            new ParrotClusterCoordinator(
                "parrot-node-a",
                0,
                parrotLeases,
                parrotRunStore,
                parrotGraphs,
                Duration.ofMillis(1200),
                Duration.ofMillis(150));
        ParrotClusterCoordinator nodeB =
            new ParrotClusterCoordinator(
                "parrot-node-b",
                0,
                parrotLeases,
                parrotRunStore,
                parrotGraphs,
                Duration.ofMillis(1200),
                Duration.ofMillis(150))) {
      var submitted =
          nodeA
              .submit("parrot-run-1", "cluster-approval", "1", Map.of())
              .toCompletableFuture()
              .get(10, TimeUnit.SECONDS);
      String persistedId = submitted.runId();
      Thread.sleep(250);

      // Crash Node A -> Node B automatically claims expired lease with generation=2 and resumes!
      nodeA.simulateCrash();
      long deadline = System.currentTimeMillis() + 8000;
      RunLease takenOver = null;
      while (System.currentTimeMillis() < deadline) {
        var l = parrotLeases.find(persistedId).orElseThrow();
        if ("parrot-node-b".equals(l.ownerNodeId()) && l.generation() >= 2L) {
          takenOver = l;
          break;
        }
        Thread.sleep(100);
      }
      if (takenOver == null) throw new AssertionError("Node B did not take over expired lease");
      Thread.sleep(300);

      boolean delivered =
          nodeB
              .routeEvent(
                  persistedId, "manager.approval", Map.of("approved", true, "approver", "alice"))
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
      Thread.sleep(300);
      var finalStatus = nodeB.status(persistedId).toCompletableFuture().get(5, TimeUnit.SECONDS);
      System.out.println(
          "  [Mode A Parrot] Failover owner="
              + takenOver.ownerNodeId()
              + ", gen="
              + takenOver.generation()
              + ", eventDelivered="
              + delivered
              + ", finalStatus="
              + finalStatus.status()
              + ", result="
              + finalStatus.result());
    }

    // --- Mode B & C: Real 2-Node Akka Typed Cluster + Hybrid Composite Transport ---
    Path akkaDir = Files.createTempDirectory("merak-demo4-akka-");
    JdbcDataSource dsAkka = new JdbcDataSource();
    dsAkka.setURL(
        "jdbc:h2:file:" + akkaDir.resolve("akka-cluster-db") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
    JdbcRunStore akkaRunStore = new JdbcRunStore(dsAkka);
    JdbcRunLeaseStore akkaLeases = new JdbcRunLeaseStore(dsAkka);
    GraphRegistry akkaGraphs = approvalGraphRegistry();

    int p1 = freePort();
    int p2 = freePort();
    List<String> seeds = List.of("akka://MerakDemoCluster@127.0.0.1:" + p1);

    try (AkkaClusterCoordinator akkaNode1 =
            new AkkaClusterCoordinator(
                "MerakDemoCluster",
                "akka-1",
                "127.0.0.1",
                p1,
                seeds,
                akkaLeases,
                akkaRunStore,
                akkaGraphs,
                Duration.ofSeconds(10));
        AkkaClusterCoordinator akkaNode2 =
            new AkkaClusterCoordinator(
                "MerakDemoCluster",
                "akka-2",
                "127.0.0.1",
                p2,
                seeds,
                akkaLeases,
                akkaRunStore,
                akkaGraphs,
                Duration.ofSeconds(10));
        ParrotRemoteWorkerPool parrotPool = new ParrotRemoteWorkerPool(4)) {

      // Wait for both real Akka Cluster nodes to reach MemberStatus.up()
      long upDeadline = System.currentTimeMillis() + 20_000;
      while (System.currentTimeMillis() < upDeadline) {
        long upCount = 0;
        for (var m : akkaNode1.cluster().state().getMembers()) {
          if (m.status() == akka.cluster.MemberStatus.up()) upCount++;
        }
        if (upCount == 2) break;
        Thread.sleep(150);
      }

      // Mode B: Submit on Akka Node 1, deliver approval event via Akka Node 2 (ClusterSharding!)
      var akSubmitted =
          akkaNode1
              .submit("akka-run-42", "cluster-approval", "1", Map.of())
              .toCompletableFuture()
              .get(15, TimeUnit.SECONDS);
      boolean akDelivered = false;
      for (int i = 0; i < 20 && !akDelivered; i++) {
        akDelivered =
            akkaNode2
                .routeEvent(
                    "akka-run-42", "manager.approval", Map.of("approved", true, "approver", "bob"))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        if (!akDelivered) Thread.sleep(150);
      }
      RunClusterCoordinator.ClusterRunStatus akFinal = null;
      long doneDeadline = System.currentTimeMillis() + 10_000;
      while (System.currentTimeMillis() < doneDeadline) {
        akFinal = akkaNode1.status("akka-run-42").toCompletableFuture().get(5, TimeUnit.SECONDS);
        if (akFinal.status() == RunLease.Status.SUCCEEDED) break;
        Thread.sleep(100);
      }
      System.out.println(
          "  [Mode B Akka]   Submit owner="
              + akSubmitted.ownerNodeId()
              + ", crossNodeDelivered="
              + akDelivered
              + ", finalStatus="
              + akFinal.status()
              + ", result="
              + akFinal.result());

      // Mode C: Hybrid Composite Transport routing jvm.* -> Akka & python.* -> Parrot!
      TaskReference jvmRef = new TaskReference("jvm.score", "1");
      TaskReference pyRef = new TaskReference("python.embed", "1");
      akkaNode2.spawnWorker(
          "jvm-w2",
          "jvm.compute",
          Map.of(jvmRef, env -> Map.of("score", 98, "executedOn", "akka-cluster-node-2")));
      parrotPool.registerWorker(
          new ParrotRemoteWorkerPool.WorkerNode("py-w1", "python.ai")
              .register(pyRef, env -> Map.of("vectorDim", 1536, "executedOn", "parrot-python-worker")));

      RemoteTaskTransport hybrid =
          new RemoteTaskTransport.Composite(
              Map.of("jvm.", akkaNode1.workerPool(), "python.", parrotPool), parrotPool);

      RemoteTaskClient jvmClient =
          new RemoteTaskClient("jvm.compute", TaskDescriptor.Effect.READ_ONLY, hybrid, null, null, 2);
      RemoteTaskClient pyWriteClient =
          new RemoteTaskClient("python.ai", TaskDescriptor.Effect.WRITE, hybrid, null, null, 2);

      // Wait for Receptionist gossip to propagate jvm-w2 to Node 1
      Values jvmOut = null;
      long gossipDeadline = System.currentTimeMillis() + 15_000;
      while (System.currentTimeMillis() < gossipDeadline) {
        try {
          jvmOut =
              jvmClient
                  .invoke(new ToolCall("op-jvm-1", jvmRef, Values.of("id", 7)), null)
                  .toCompletableFuture()
                  .get(5, TimeUnit.SECONDS);
          break;
        } catch (Exception retryWaitGossip) {
          Thread.sleep(200);
        }
      }
      if (jvmOut == null) throw new AssertionError("Akka Receptionist worker did not propagate");
      Values pyOut =
          pyWriteClient
              .invoke(new ToolCall("op-py-1", pyRef, Values.of("text", "hello")), null)
              .toCompletableFuture()
              .get(10, TimeUnit.SECONDS);
      var reconciled =
          pyWriteClient
              .reconcile(new ToolCall("op-py-1", pyRef, Values.empty()), null)
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
      System.out.println("  [Mode C Hybrid] jvm.compute -> " + jvmOut.asMap());
      System.out.println("  [Mode C Hybrid] python.ai   -> " + pyOut.asMap() + " | reconcile=" + reconciled.status());
    }
    System.out.println("  [OK] Demo 4 passed.");
  }
}
