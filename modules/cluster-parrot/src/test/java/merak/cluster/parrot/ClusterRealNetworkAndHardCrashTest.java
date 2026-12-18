package merak.cluster.parrot;

import static org.junit.jupiter.api.Assertions.*;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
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
 * Real-boundary tests for P0.2, P0.3, and P1.2:
 *
 * <ul>
 *   <li>Real TCP/HTTP {@link HttpRemoteWorkerServer} + {@link HttpRemoteTaskTransport} + persistent
 *       {@link JdbcOperationLedger} surviving full worker restarts without duplicate WRITE side
 *       effects;
 *   <li>Real abrupt cold crash ({@code simulateHardKill()} without {@code suspend()}) AND real
 *       child-JVM {@code Process.destroyForcibly()} ({@code SIGKILL}) multi-process failover!
 * </ul>
 */
@Timeout(60)
public class ClusterRealNetworkAndHardCrashTest {

    public static final class FinishGate implements org.h2.api.Trigger {
        static final CountDownLatch writing = new CountDownLatch(1);
        static final CountDownLatch release = new CountDownLatch(1);

        @Override
        public void fire(java.sql.Connection connection, Object[] previous, Object[] next)
                throws java.sql.SQLException {
            if (!Arrays.asList(next).contains("SUCCEEDED")) return;
            writing.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) throw new java.sql.SQLException("Gate timeout");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.sql.SQLException(interrupted);
            }
        }
    }

    @Test
    void resultRemainsVisibleWhileTheLeaseIsBeingFinalized() throws Exception {
        var ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:" + UUID.randomUUID());
        try (var keepAlive = ds.getConnection();
                var store = new JdbcRunStore(ds);
                var node = new ParrotClusterCoordinator("owner", 0, new JdbcRunLeaseStore(ds),
                        store, approvalGraph(), Duration.ofSeconds(20), Duration.ofSeconds(1));
                var statement = keepAlive.createStatement();
                AutoCloseable unblock = FinishGate.release::countDown) {
            statement.execute("CREATE TRIGGER finish_gate BEFORE UPDATE ON merak_run_leases "
                    + "FOR EACH ROW CALL '" + FinishGate.class.getName() + "'");
            String id = node.submit("handoff", "chaos-approval", "1", Map.of())
                    .toCompletableFuture().get(5, TimeUnit.SECONDS).runId();
            assertTrue(node.awaitWaitingCheckpoint(id, "approval.ok", store, Duration.ofSeconds(5)));
            var receipt = node.routeEvent(id, "approval.ok", Map.of("approvedBy", "during-write"));
            assertTrue(FinishGate.writing.await(5, TimeUnit.SECONDS));
            var status = node.status(id).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(RunLease.Status.SUCCEEDED, status.status());
            assertEquals("during-write", status.result().get("approvedBy"));
            FinishGate.release.countDown();
            assertTrue(receipt.toCompletableFuture().get(5, TimeUnit.SECONDS));
        }
    }

    static GraphRegistry approvalGraph() {
        var waitDesc =
                new TaskDescriptor(
                        new TaskReference("chaos.wait", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var finishDesc =
                new TaskDescriptor(
                        new TaskReference("chaos.finish", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var tasks =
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
                                                                                ConfigurationSchema
                                                                                        .anyObject(),
                                                                                Duration.ofSeconds(30),
                                                                                16_384))))
                        .registerVersion(
                                finishDesc,
                                cfg ->
                                        ctx -> {
                                            WaitResult wr = WaitResult.from(ctx.input("wait"));
                                            ctx.setResult(
                                                    "approvedBy",
                                                    wr.payload().require("approvedBy", String.class));
                                        });
        NodeExecutionPolicy retryWait =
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
                                retryWait,
                                tasks.bind(waitDesc.reference(), Values.empty()))
                        .node(
                                "done",
                                List.of("wait"),
                                tasks.bind(finishDesc.reference(), Values.empty()))
                        .build();
        GraphRegistry reg = new GraphRegistry();
        reg.publish("chaos-approval", "1", "h1", graph, null);
        return reg;
    }

    /** External child JVM entry point killed via SIGKILL in multi-process chaos test. */
    public static final class ChaosChildNodeMain {
        public static void main(String[] args) throws Exception {
            String dbUrl = args[0];
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL(dbUrl);
            JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
            JdbcRunStore runStore = new JdbcRunStore(ds);
            GraphRegistry graphs = approvalGraph();
            ParrotClusterCoordinator nodeA =
                    new ParrotClusterCoordinator(
                            "child-node-A",
                            0,
                            leaseStore,
                            runStore,
                            graphs,
                            Duration.ofMillis(1200),
                            Duration.ofMillis(200));
            var submitted =
                    nodeA.submit("sigkill-run", "chaos-approval", "1", Map.of())
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            // Only report READY once the wait node's WAITING checkpoint is actually visible. A fixed
            // sleep is not enough on slow CI hosts: if the parent SIGKILLs us before that checkpoint
            // is durable, the recovered run has no wait to resume and the later event payload is lost.
            if (!nodeA.awaitWaitingCheckpoint(
                    submitted.runId(), "approval.ok", runStore, Duration.ofSeconds(20)))
                throw new IllegalStateException("WAITING checkpoint was not published before READY");
            System.out.println("READY:" + submitted.runId());
            System.out.flush();
            // Sleep indefinitely until parent executes Process.destroyForcibly() (SIGKILL)
            Thread.sleep(60_000);
        }
    }

    @Test
    void realHttpRemoteWorkersAndJdbcOperationLedgerSurviveFullWorkerRestart(@TempDir Path dir)
            throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:file:" + dir.resolve("ops-ledger-db") + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE");
        JdbcOperationLedger persistentLedger = new JdbcOperationLedger(ds);

        TaskReference readRef = new TaskReference("http.search", "1");
        TaskReference writeRef = new TaskReference("http.charge", "1");
        TaskReference slowRef = new TaskReference("http.slow", "1");
        AtomicInteger chargeExecutions = new AtomicInteger(0);

        HttpRemoteWorkerServer w1 =
                new HttpRemoteWorkerServer("http-w1", "net.pool", 0, persistentLedger, 4)
                        .register(readRef, env -> Map.of("worker", "http-w1", "ok", true))
                        .register(
                                writeRef,
                                env -> {
                                    chargeExecutions.incrementAndGet();
                                    return Map.of("charged", true, "tx", "TX-900");
                                })
                        .register(
                                slowRef,
                                env -> {
                                    Thread.sleep(2000);
                                    return Map.of("done", true);
                                });
        HttpRemoteWorkerServer w2 =
                new HttpRemoteWorkerServer("http-w2", "net.pool", 0, persistentLedger, 4)
                        .register(readRef, env -> Map.of("worker", "http-w2", "ok", true))
                        .register(
                                writeRef,
                                env -> {
                                    chargeExecutions.incrementAndGet();
                                    return Map.of("charged", true, "tx", "TX-900");
                                });

        try {
            HttpRemoteTaskTransport httpTransport = new HttpRemoteTaskTransport(Duration.ofMillis(600));
            httpTransport.registerEndpoint("net.pool", w1.endpoint());
            httpTransport.registerEndpoint("net.pool", w2.endpoint());

            // 1) Mark w1 unhealthy (HTTP 503) -> READ_ONLY retries over real HTTP on w2 and succeeds!
            w1.setHealthy(false);
            RemoteTaskClient readClient =
                    new RemoteTaskClient(
                            "net.pool", TaskDescriptor.Effect.READ_ONLY, httpTransport, null, null, 2);
            Values readOut =
                    readClient
                            .invoke(new ToolCall("op-net-read", readRef, Values.empty()), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals("http-w2", readOut.require("worker", String.class));

            // 2) Execute WRITE over real HTTP -> persisted into JdbcOperationLedger!
            w1.setHealthy(true);
            RemoteTaskClient writeClient =
                    new RemoteTaskClient(
                            "net.pool", TaskDescriptor.Effect.WRITE, httpTransport, null, null, 3);
            Values writeOut =
                    writeClient
                            .invoke(new ToolCall("op-net-write-1", writeRef, Values.of("amt", 99)), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals("TX-900", writeOut.require("tx", String.class));
            assertEquals(1, chargeExecutions.get());

            // 3) Real HTTP request timeout triggers cleanly without hanging!
            assertThrows(
                    ExecutionException.class,
                    () ->
                            writeClient
                                    .invoke(new ToolCall("op-net-slow", slowRef, Values.empty()), null)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
        } finally {
            // Completely shut down BOTH original workers (simulating full worker fleet restart!)
            w1.close();
            w2.close();
        }

        // 4) Start brand-new Worker 3 attached to the SAME JdbcOperationLedger!
        try (HttpRemoteWorkerServer w3 =
                new HttpRemoteWorkerServer("http-w3", "net.pool", 0, persistentLedger, 4)
                        .register(
                                writeRef,
                                env -> {
                                    chargeExecutions.incrementAndGet();
                                    return Map.of("charged", true, "tx", "SHOULD-NOT-REEXEC");
                                })) {
            HttpRemoteTaskTransport transportAfterRestart =
                    new HttpRemoteTaskTransport(Duration.ofSeconds(5))
                            .registerEndpoint("net.pool", w3.endpoint());
            RemoteTaskClient writeAfterRestart =
                    new RemoteTaskClient(
                            "net.pool", TaskDescriptor.Effect.WRITE, transportAfterRestart, null, null, 0);

            // Reconcile over real HTTP finds COMPLETED record persisted across restart!
            var reconciled =
                    writeAfterRestart
                            .reconcile(new ToolCall("op-net-write-1", writeRef, Values.empty()), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(AgentOperationResolution.Status.COMPLETED, reconciled.status());
            assertEquals("TX-900", reconciled.result().orElseThrow().require("tx", String.class));

            // Re-dispatching the same operationKey returns cached result — ZERO duplicate execution!
            Values idempotentOut =
                    writeAfterRestart
                            .invoke(new ToolCall("op-net-write-1", writeRef, Values.empty()), null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals("TX-900", idempotentOut.require("tx", String.class));
            assertEquals(1, chargeExecutions.get(), "WRITE handler must NOT re-execute after worker restart!");
        }
    }

    @Test
    void realMultiProcessSigkillChaosFailoverRecoversWithoutSuspend(@TempDir Path dir)
            throws Exception {
        // AUTO_SERVER=TRUE allows two separate OS JVM processes to share the same H2 file DB cleanly
        String dbUrl =
                "jdbc:h2:file:" + dir.resolve("sigkill-chaos-db") + ";WRITE_DELAY=0";

        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        Process child =
                new ProcessBuilder(
                                javaBin,
                                "-cp",
                                classpath,
                                ChaosChildNodeMain.class.getName(),
                                dbUrl)
                        .redirectErrorStream(true)
                        .start();

        String persistedRunId = null;
        StringBuilder childOutput = new StringBuilder();
        try {
            BufferedReader reader =
                    new BufferedReader(
                            new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
            long waitReadyDeadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < waitReadyDeadline) {
                if (reader.ready()) {
                    String line = reader.readLine();
                    if (line == null) break;
                    childOutput.append(line).append('\n');
                    if (line.startsWith("READY:")) {
                        persistedRunId = line.substring("READY:".length()).trim();
                        break;
                    }
                } else if (!child.isAlive()) {
                    String tail;
                    while ((tail = reader.readLine()) != null) {
                        childOutput.append(tail).append('\n');
                    }
                    break;
                } else {
                    Thread.sleep(50);
                }
            }
            assertNotNull(
                    persistedRunId,
                    "Child JVM must report READY:<runId> before SIGKILL; child output:\n"
                            + childOutput);

            // REAL ABRUPT SIGKILL! No engine.suspend(), no shutdown hooks, no graceful close!
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "Killed child JVM must exit");
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }

        // Now start surviving Node B in THIS JVM -> must take over cold-killed run with generation=2!
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(dbUrl);
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
        GraphRegistry graphs = approvalGraph();

        try (JdbcRunStore runStore = new JdbcRunStore(ds);
                ParrotClusterCoordinator nodeB =
                        new ParrotClusterCoordinator(
                                "survivor-node-B",
                                0,
                                leaseStore,
                                runStore,
                                graphs,
                                Duration.ofMillis(1200),
                                Duration.ofMillis(150))) {

            // Wait for lease expiry & automatic cold-crash takeover by Node B
            RunLease takenOver = null;
            long deadline = System.currentTimeMillis() + 12_000;
            while (System.currentTimeMillis() < deadline) {
                var l = leaseStore.find(persistedRunId).orElseThrow();
                if ("survivor-node-B".equals(l.ownerNodeId()) && l.generation() >= 2L) {
                    takenOver = l;
                    break;
                }
                Thread.sleep(100);
            }
            assertNotNull(takenOver, "Node B must take over cold SIGKILLed run");
            assertTrue(takenOver.generation() >= 2L);
            assertFalse(leaseStore.verifyGeneration(persistedRunId, "child-node-A", 1L));

            // Deliver external approval event to recovered Node B -> completes SUCCEEDED!
            boolean delivered = false;
            for (int i = 0; i < 20 && !delivered; i++) {
                delivered =
                        nodeB.routeEvent(persistedRunId, "approval.ok", Map.of("approvedBy", "sigkill-survivor"))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                if (!delivered) Thread.sleep(150);
            }
            assertTrue(delivered, "Approval event must reach cold-crash recovered run on Node B");

            RunClusterCoordinator.ClusterRunStatus finalSt = null;
            long doneDeadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < doneDeadline) {
                finalSt = nodeB.status(persistedRunId).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (finalSt.status() == RunLease.Status.SUCCEEDED) break;
                Thread.sleep(100);
            }
            assertNotNull(finalSt);
            assertEquals(RunLease.Status.SUCCEEDED, finalSt.status());
            assertEquals("sigkill-survivor", finalSt.result().get("approvedBy"));
        }
    }
}
