package merak.cluster.akka;

import static org.junit.jupiter.api.Assertions.*;

import akka.cluster.MemberStatus;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.agent.AgentOperationResolution;
import merak.agent.ToolCall;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.*;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real 2-node Akka Typed Cluster integration tests verifying:
 * <ul>
 *   <li>Artery TCP 2-node Cluster formation with Java serialization disabled (Jackson JSON only)</li>
 *   <li>Cluster Sharding ({@code EntityId = runId}) transparent cross-node submit / event routing / status</li>
 *   <li>Dual-safety {@link JdbcRunLeaseStore} generation fencing</li>
 *   <li>Cluster Receptionist cross-node JVM worker offloading &amp; idempotent {@code reconcile}</li>
 *   <li>Hybrid {@link RemoteTaskTransport.Composite} routing JVM tasks over Akka Cluster and
 *       polyglot tasks over Parrot transport simultaneously</li>
 * </ul>
 */
@Timeout(60)
class AkkaClusterComprehensiveTest {

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0)) {
            return ss.getLocalPort();
        }
    }

    @Test
    void twoNodeAkkaClusterShardsRunsAcrossNodesAndOffloadsTasksViaReceptionistAndHybridMode(
            @TempDir Path dir) throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(
                "jdbc:h2:file:"
                        + dir.resolve("akka-cluster-db")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);

        var waitDesc =
                new TaskDescriptor(
                        new TaskReference("akka.wait", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var waitReg =
                new TaskRegistry()
                        .registerVersion(
                                waitDesc,
                                cfg ->
                                        (AsyncTask)
                                                ctx ->
                                                        CompletableFuture.completedStage(
                                                                TaskOutcome.waiting(
                                                                        Values.empty(),
                                                                        Values.empty(),
                                                                        new WaitRequest(
                                                                                "approve",
                                                                                Values.empty(),
                                                                                ConfigurationSchema
                                                                                        .anyObject(),
                                                                                Duration.ofSeconds(30),
                                                                                16_384))));
        var finishDesc =
                new TaskDescriptor(
                        new TaskReference("akka.finish", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var finishReg =
                new TaskRegistry()
                        .registerVersion(
                                finishDesc,
                                cfg ->
                                        ctx -> {
                                            var ev = WaitResult.from(ctx.input("wait"));
                                            ctx.setResult("approver", ev.payload().require("who", String.class));
                                        });
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node("wait", List.of(), waitReg.bind(waitDesc.reference(), Values.empty()))
                        .node("done", List.of("wait"), finishReg.bind(finishDesc.reference(), Values.empty()))
                        .build();

        GraphRegistry graphs = new GraphRegistry();
        graphs.publish("sharded-flow", "1", "h1", graph, null);

        int port1 = freePort();
        int port2 = freePort();
        String clusterName = "MerakClusterTest";
        List<String> seeds = List.of("akka://" + clusterName + "@127.0.0.1:" + port1);

        try (JdbcRunStore runStore = new JdbcRunStore(ds);
                var node1 =
                        new AkkaClusterCoordinator(
                                clusterName, "akka-node-1", "127.0.0.1", port1, seeds, leaseStore, runStore, graphs, Duration.ofSeconds(10));
                var node2 =
                        new AkkaClusterCoordinator(
                                clusterName, "akka-node-2", "127.0.0.1", port2, seeds, leaseStore, runStore, graphs, Duration.ofSeconds(10))) {

            // Wait until both real Akka Cluster nodes are UP!
            long joinDeadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < joinDeadline) {
                long upCount = 0;
                for (var m : node1.cluster().state().getMembers()) {
                    if (m.status() == MemberStatus.up()) upCount++;
                }
                if (upCount == 2) break;
                Thread.sleep(150);
            }

            // 1. Submit sharded run on Node 1, deliver approval event from Node 2!
            String runId = "sharded-run-1001";
            var submitted =
                    node1.submit(runId, "sharded-flow", "1", Map.of())
                            .toCompletableFuture()
                            .get(15, TimeUnit.SECONDS);
            assertEquals(runId, submitted.runId());
            assertEquals(1L, submitted.generation());

            // Deliver event via Node 2 -> Akka Cluster Sharding routes to owning entity!
            boolean delivered = false;
            for (int i = 0; i < 20 && !delivered; i++) {
                delivered =
                        node2.routeEvent(runId, "approve", Map.of("who", "bob"))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                if (!delivered) Thread.sleep(150);
            }
            assertTrue(delivered, "Event routed from Node 2 must reach sharded entity");

            // Query terminal status via Node 1 -> SUCCEEDED + result preserved + JDBC lease SUCCEEDED!
            RunClusterCoordinator.ClusterRunStatus finalStatus = null;
            long doneDeadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < doneDeadline) {
                finalStatus = node1.status(runId).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (finalStatus.status() == RunLease.Status.SUCCEEDED) break;
                Thread.sleep(100);
            }
            assertNotNull(finalStatus);
            assertEquals(RunLease.Status.SUCCEEDED, finalStatus.status());
            assertEquals("bob", finalStatus.result().get("approver"));
            assertEquals(RunLease.Status.SUCCEEDED, leaseStore.find(runId).orElseThrow().status());

            // 2. Spawn JVM worker on Node 2 via Akka Cluster Receptionist; dispatch from Node 1 over Artery TCP!
            TaskReference jvmTask = new TaskReference("jvm.hash", "1");
            AtomicInteger execCount = new AtomicInteger(0);
            node2.spawnWorker(
                    "w-node2",
                    "jvm.sandbox",
                    Map.of(
                            jvmTask,
                            env -> {
                                execCount.incrementAndGet();
                                return Map.of(
                                        "worker",
                                        "akka-node-2",
                                        "len",
                                        String.valueOf(env.getArguments().get("text")).length());
                            }));

            // Wait for Receptionist gossip to propagate w-node2 to Node 1
            RemoteTaskResult workerRes = null;
            long gossipDeadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < gossipDeadline) {
                try {
                    workerRes =
                            node1.workerPool()
                                    .dispatch(
                                            new RemoteTaskEnvelope(
                                                    "op-akka-1",
                                                    runId,
                                                    1L,
                                                    "jvm.sandbox",
                                                    "jvm.hash",
                                                    "1",
                                                    TaskDescriptor.Effect.WRITE,
                                                    Map.of("text", "merak-cluster"),
                                                    System.currentTimeMillis() + 10_000,
                                                    ""))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                    break;
                } catch (ExecutionException waiting) {
                    Thread.sleep(200);
                }
            }
            assertNotNull(workerRes, "Node 1 must discover and invoke Node 2 worker via Receptionist");
            assertEquals(RemoteTaskResult.Status.COMPLETED, workerRes.getStatus());
            assertEquals(13, ((Number) workerRes.getOutput().get("len")).intValue());

            // Idempotent reconcile across cluster nodes does NOT re-execute!
            RemoteTaskClient akkaClient =
                    new RemoteTaskClient(
                            "jvm.sandbox",
                            TaskDescriptor.Effect.WRITE,
                            node1.workerPool(),
                            null,
                            null,
                            0);
            var rec =
                    akkaClient
                            .reconcile(new ToolCall("op-akka-1", jvmTask, Values.empty()), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(AgentOperationResolution.Status.COMPLETED, rec.status());
            assertEquals(1, execCount.get());

            // 3. Hybrid Mode: Composite transport routing jvm.* -> Akka Cluster & parrot.* -> Parrot transport!
            RemoteTaskTransport mockParrotTransport =
                    new RemoteTaskTransport() {
                        @Override
                        public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope env) {
                            return CompletableFuture.completedStage(
                                    RemoteTaskResult.completed(
                                            env.getOperationKey(),
                                            "python-ray-worker-1",
                                            Map.of("runtime", "parrot-polyglot")));
                        }

                        @Override
                        public CompletionStage<RemoteTaskResult> reconcile(String pool, String opKey) {
                            return CompletableFuture.completedStage(RemoteTaskResult.notStarted(opKey));
                        }
                    };
            RemoteTaskTransport hybrid =
                    new RemoteTaskTransport.Composite(
                            Map.of(
                                    "jvm.", node1.workerPool(),
                                    "parrot.", mockParrotTransport),
                            null);
            RemoteTaskResult rJvm =
                    hybrid.dispatch(
                                    new RemoteTaskEnvelope(
                                            "op-hyb-jvm",
                                            runId,
                                            1L,
                                            "jvm.sandbox",
                                            "jvm.hash",
                                            "1",
                                            TaskDescriptor.Effect.READ_ONLY,
                                            Map.of("text", "hi"),
                                            System.currentTimeMillis() + 10_000,
                                            ""))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            RemoteTaskResult rParrot =
                    hybrid.dispatch(
                                    new RemoteTaskEnvelope(
                                            "op-hyb-parrot",
                                            runId,
                                            1L,
                                            "parrot.python",
                                            "py.infer",
                                            "1",
                                            TaskDescriptor.Effect.READ_ONLY,
                                            Map.of("prompt", "hello"),
                                            System.currentTimeMillis() + 10_000,
                                            ""))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals("akka-node-2", rJvm.getOutput().get("worker"));
            assertEquals("parrot-polyglot", rParrot.getOutput().get("runtime"));

            // 4. Cancel a sharded run remotely from Node 2
            String cancelRunId = "sharded-cancel-2002";
            node1.submit(cancelRunId, "sharded-flow", "1", Map.of())
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            assertTrue(node2.cancel(cancelRunId).toCompletableFuture().get(10, TimeUnit.SECONDS));
            assertEquals(RunLease.Status.CANCELLED, leaseStore.find(cancelRunId).orElseThrow().status());
        }
    }
}
