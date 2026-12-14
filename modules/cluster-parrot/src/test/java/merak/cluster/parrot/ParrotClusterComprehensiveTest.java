package merak.cluster.parrot;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.agent.*;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.*;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Comprehensive multi-node failover, split-brain generation fencing, peer HTTP forwarding, and
 * distributed worker pool reliability tests for {@code merak-cluster-parrot}.
 */
@Timeout(40)
class ParrotClusterComprehensiveTest {

    @Test
    void multiNodeParrotClusterRecoversOwnerCrashAndRoutesEventsAcrossNodes(@TempDir Path dir)
            throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(
                "jdbc:h2:file:"
                        + dir.resolve("cluster-db")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);

        // Durable graph waiting for an external approval event!
        var waitDesc =
                new TaskDescriptor(
                        new TaskReference("cluster.wait-approval", "1"),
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
                                                                                "approval.ok",
                                                                                Values.empty(),
                                                                                ConfigurationSchema.anyObject(),
                                                                                Duration.ofSeconds(30),
                                                                                16_384))));
        var finishDesc =
                new TaskDescriptor(
                        new TaskReference("cluster.finish", "1"),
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
                                            Values ev = ctx.input("wait");
                                            ctx.setResult("approvedBy", ev.get("approvedBy").orElse("unknown"));
                                        });
        NodeExecutionPolicy recoverablePolicy =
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
                                recoverablePolicy,
                                waitReg.bind(waitDesc.reference(), Values.empty()))
                        .node("done", List.of("wait"), finishReg.bind(finishDesc.reference(), Values.empty()))
                        .build();

        GraphRegistry graphs = new GraphRegistry();
        graphs.publish("approval-flow", "1", "h1", graph, null);

        try (JdbcRunStore runStore = new JdbcRunStore(ds);
                var nodeA =
                        new ParrotClusterCoordinator(
                                "node-A", 0, leaseStore, runStore, graphs, Duration.ofMillis(1200), Duration.ofMillis(150));
                var nodeB =
                        new ParrotClusterCoordinator(
                                "node-B", 0, leaseStore, runStore, graphs, Duration.ofMillis(1200), Duration.ofMillis(150));
                var nodeC =
                        new ParrotClusterCoordinator(
                                "node-C", 0, leaseStore, runStore, graphs, Duration.ofMillis(1200), Duration.ofMillis(150))) {

            // 1. Submit on Node A
            var started =
                    nodeA.submit("logical-1", "approval-flow", "1", Map.of())
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            String runId = started.runId();
            assertEquals("node-A", started.ownerNodeId());
            assertEquals(1L, started.generation());

            // 2. Query status from Node C -> transparently forwards to Node A!
            var forwardedStatus = nodeC.status(runId).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals("node-A", forwardedStatus.ownerNodeId());
            assertEquals(RunLease.Status.RUNNING, forwardedStatus.status());

            // 3. Wait deterministically until 'wait' node is parked in EVENT_WAIT, then crash Node A
            long parkDeadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < parkDeadline) {
                var st = nodeA.status(runId).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (st.status() == RunLease.Status.RUNNING) break;
                Thread.sleep(50);
            }
            Thread.sleep(250);
            nodeA.simulateCrash();

            // 4. Wait for Node B or Node C to detect expired lease and atomically claim generation 2!
            RunLease takenOver = null;
            long deadline = System.currentTimeMillis() + 8000;
            while (System.currentTimeMillis() < deadline) {
                var cur = leaseStore.find(runId).orElseThrow();
                if (!"node-A".equals(cur.ownerNodeId()) && cur.generation() >= 2L) {
                    takenOver = cur;
                    break;
                }
                Thread.sleep(100);
            }
            assertNotNull(takenOver, "Surviving cluster node must take over expired lease");
            assertTrue(takenOver.generation() >= 2L);

            // 5. Split-brain fencing check: stale Node A (gen 1) is HARD REJECTED!
            assertFalse(leaseStore.verifyGeneration(runId, "node-A", 1L));
            assertFalse(leaseStore.renew(runId, "node-A", 1L, Duration.ofSeconds(5)));

            // 6. Deliver approval event to Node C -> routed to new authoritative owner -> completes!
            Thread.sleep(300);
            boolean delivered = false;
            for (int i = 0; i < 10 && !delivered; i++) {
                delivered =
                        nodeC.routeEvent(runId, "approval.ok", Map.of("approvedBy", "alice"))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                if (!delivered) Thread.sleep(150);
            }
            assertTrue(
                    delivered,
                    () ->
                            "Event must be delivered to failover owner; status="
                                    + nodeC.status(runId).toCompletableFuture().join()
                                    + ", lease="
                                    + leaseStore.find(runId));

            // 7. Verify terminal SUCCEEDED status
            RunLease finalLease = null;
            long endWait = System.currentTimeMillis() + 8000;
            while (System.currentTimeMillis() < endWait) {
                finalLease = leaseStore.find(runId).orElseThrow();
                if (finalLease.status() == RunLease.Status.SUCCEEDED) break;
                Thread.sleep(100);
            }
            assertNotNull(finalLease);
            assertEquals(RunLease.Status.SUCCEEDED, finalLease.status());

            // 8. Submit a 2nd waiting run on Node B and cancel it remotely from Node C!
            var run2 =
                    nodeB.submit("logical-cancel", "approval-flow", "1", Map.of())
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            assertTrue(nodeC.cancel(run2.runId()).toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(RunLease.Status.CANCELLED, leaseStore.find(run2.runId()).orElseThrow().status());
        }
    }

    @Test
    void remoteWorkerPoolEnforcesReadRetryWriteReconcileAndStaleGenerationFencing(
            @TempDir Path dir) throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:file:" + dir.resolve("fence-db") + ";WRITE_DELAY=0");
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
        RunLease gen1 = leaseStore.tryAcquire("run-x", "node-1", "http://n1", Duration.ofSeconds(5)).orElseThrow();

        TaskReference readRef = new TaskReference("math.square", "1");
        TaskReference writeRef = new TaskReference("ledger.debit", "1");
        AtomicInteger writeExecutions = new AtomicInteger(0);

        try (var pool = new ParrotRemoteWorkerPool(4)) {
            var w1 = new ParrotRemoteWorkerPool.WorkerNode("worker-1", "parrot.compute")
                    .register(readRef, env -> { throw new RuntimeException("simulated worker-1 failure"); })
                    .register(writeRef, env -> {
                        int n = writeExecutions.incrementAndGet();
                        return Map.of("debited", true, "seq", n);
                    });
            var w2 = new ParrotRemoteWorkerPool.WorkerNode("worker-2", "parrot.compute")
                    .register(readRef, env -> {
                        int x = ((Number) env.getArguments().get("x")).intValue();
                        return Map.of("sq", x * x);
                    })
                    .register(writeRef, env -> {
                        int n = writeExecutions.incrementAndGet();
                        return Map.of("debited", true, "seq", n);
                    });
            pool.registerWorker(w1).registerWorker(w2);

            // 1. READ_ONLY task automatically retries across failing worker-1 onto worker-2!
            RemoteTaskClient readClient =
                    new RemoteTaskClient(
                            "parrot.compute",
                            TaskDescriptor.Effect.READ_ONLY,
                            pool,
                            () -> gen1,
                            leaseStore,
                            2);
            Values sq =
                    readClient
                            .invoke(new ToolCall("op-read-1", readRef, Values.of("x", 9)), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(81, ((Number) sq.get("sq").orElseThrow()).intValue());

            // 2. WRITE task executes once, records operationKey, and reconciles cleanly!
            RemoteTaskClient writeClient =
                    new RemoteTaskClient(
                            "parrot.compute",
                            TaskDescriptor.Effect.WRITE,
                            pool,
                            () -> gen1,
                            leaseStore,
                            0);
            ToolCall wCall = new ToolCall("op-write-1", writeRef, Values.of("amount", 100));
            Values wOut = writeClient.invoke(wCall, null).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(Boolean.TRUE, wOut.get("debited").orElseThrow());
            // Reconcile returns COMPLETED with original result without re-executing!
            var reconciled = writeClient.reconcile(wCall, null).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(AgentOperationResolution.Status.COMPLETED, reconciled.status());
            assertEquals(1, writeExecutions.get());

            // 3. Stale generation fencing: advance lease to node-2 gen 2 -> node-1 gen 1 dispatch rejected!
            leaseStore.claimOrAdvanceGeneration("run-x", "node-2", "http://n2", Duration.ofSeconds(5));
            assertThrows(
                    ExecutionException.class,
                    () ->
                            readClient
                                    .invoke(new ToolCall("op-stale", readRef, Values.of("x", 3)), null)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
        }
    }
}
