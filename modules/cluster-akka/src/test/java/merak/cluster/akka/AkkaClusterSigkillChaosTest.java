package merak.cluster.akka;

import static org.junit.jupiter.api.Assertions.*;

import akka.cluster.MemberStatus;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.*;
import merak.store.JdbcRunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real multi-process {@code SIGKILL} chaos failover test for {@code merak-cluster-akka}:
 *
 * <p>Spawns a separate child JVM Akka Cluster node that creates a durable sharded run (waiting for
 * external approval), kills that child JVM via {@link Process#destroyForcibly()} ({@code SIGKILL}
 * — zero graceful {@code suspend()}), then starts a fresh surviving Akka Cluster node pointing at
 * the same JDBC store and verifies {@link MerakRunEntity} automatically reactivates, advances
 * {@code generation} via {@link JdbcRunLeaseStore#claimOrAdvanceGeneration}, calls {@code
 * engine.resume()}, delivers the approval event, and completes {@code SUCCEEDED}!
 */
@Timeout(60)
public class AkkaClusterSigkillChaosTest {

    private static int freePort() throws Exception {
        try (ServerSocket ss = new ServerSocket(0)) {
            return ss.getLocalPort();
        }
    }

    static GraphRegistry durableWaitGraph() {
        var waitDesc =
                new TaskDescriptor(
                        new TaskReference("akka.chaos.wait", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        TaskDescriptor.StopContract.NONE);
        var finishDesc =
                new TaskDescriptor(
                        new TaskReference("akka.chaos.done", "1"),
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
                                                                                "approve",
                                                                                Values.empty(),
                                                                                ConfigurationSchema
                                                                                        .anyObject(),
                                                                                Duration.ofSeconds(30),
                                                                                16_384))))
                        .registerVersion(
                                finishDesc,
                                cfg ->
                                        ctx -> {
                                            var ev = WaitResult.from(ctx.input("wait"));
                                            ctx.setResult("approver", ev.payload().require("who", String.class));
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
        reg.publish("akka-chaos-flow", "1", "h1", graph, null);
        return reg;
    }

    /** Separate child JVM killed with SIGKILL after submitting durable sharded run. */
    public static final class AkkaChildNodeMain {
        public static void main(String[] args) throws Exception {
            String dbUrl = args[0];
            String clusterName = args[1];
            int port = Integer.parseInt(args[2]);
            String runId = args[3];

            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL(dbUrl);
            JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
            JdbcRunStore runStore = new JdbcRunStore(ds);
            GraphRegistry graphs = durableWaitGraph();
            List<String> seeds = List.of("akka://" + clusterName + "@127.0.0.1:" + port);

            AkkaClusterCoordinator node =
                    new AkkaClusterCoordinator(
                            clusterName,
                            "akka-child-1",
                            "127.0.0.1",
                            port,
                            seeds,
                            leaseStore,
                            runStore,
                            graphs,
                            Duration.ofSeconds(10));
            long upDeadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < upDeadline) {
                boolean up = false;
                for (var m : node.cluster().state().getMembers()) {
                    if (m.status() == MemberStatus.up()) up = true;
                }
                if (up) break;
                Thread.sleep(100);
            }
            node.submit(runId, "akka-chaos-flow", "1", Map.of())
                    .toCompletableFuture()
                    .get(15, TimeUnit.SECONDS);
            // Wait briefly for WAITING checkpoint & uuid endpoint update to commit to JDBC
            Thread.sleep(400);
            System.out.println("AKKA_READY:" + runId);
            System.out.flush();
            Thread.sleep(60_000);
        }
    }

    @Test
    void realMultiProcessSigkillRecoversShardedRunOnSurvivingAkkaNodeWithGenerationAdvancement(
            @TempDir Path dir) throws Exception {
        String dbUrl =
                "jdbc:h2:file:" + dir.resolve("akka-sigkill-db") + ";WRITE_DELAY=0";
        String runId = "akka-sigkill-run-1";
        int childPort = freePort();

        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        Process child =
                new ProcessBuilder(
                                javaBin,
                                "-cp",
                                classpath,
                                AkkaChildNodeMain.class.getName(),
                                dbUrl,
                                "MerakAkkaChaosA",
                                String.valueOf(childPort),
                                runId)
                        .redirectErrorStream(true)
                        .start();
        StringBuilder childOutput = new StringBuilder();
        try {
            BufferedReader reader =
                    new BufferedReader(
                            new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
            boolean ready = false;
            long deadline = System.currentTimeMillis() + 25_000;
            while (System.currentTimeMillis() < deadline) {
                if (reader.ready()) {
                    String line = reader.readLine();
                    if (line == null) break;
                    childOutput.append(line).append('\n');
                    if (line.startsWith("AKKA_READY:")) {
                        ready = true;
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
            assertTrue(
                    ready,
                    "Child Akka JVM must commit durable sharded run before SIGKILL; child output:\n"
                            + childOutput);

            // REAL ABRUPT SIGKILL!
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS));
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }

        // Start surviving Akka Cluster node in THIS JVM against the SAME JDBC store!
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(dbUrl);
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
        GraphRegistry graphs = durableWaitGraph();
        int survivorPort = freePort();
        String survivorCluster = "MerakAkkaChaosSurvivor";

        try (JdbcRunStore runStore = new JdbcRunStore(ds);
                AkkaClusterCoordinator survivor =
                        new AkkaClusterCoordinator(
                                survivorCluster,
                                "akka-survivor-2",
                                "127.0.0.1",
                                survivorPort,
                                List.of("akka://" + survivorCluster + "@127.0.0.1:" + survivorPort),
                                leaseStore,
                                runStore,
                                graphs,
                                Duration.ofSeconds(10))) {

            long upDeadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < upDeadline) {
                boolean up = false;
                for (var m : survivor.cluster().state().getMembers()) {
                    if (m.status() == MemberStatus.up()) up = true;
                }
                if (up) break;
                Thread.sleep(100);
            }

            // Deliver approval event to reactivated MerakRunEntity -> triggers automatic resume + generation=2!
            boolean delivered = false;
            for (int i = 0; i < 20 && !delivered; i++) {
                delivered =
                        survivor.routeEvent(runId, "approve", Map.of("who", "akka-sigkill-survivor"))
                                .toCompletableFuture()
                                .get(10, TimeUnit.SECONDS);
                if (!delivered) Thread.sleep(200);
            }
            assertTrue(delivered, "Reactivated MerakRunEntity must auto-resume from JDBC and accept approval event");

            RunClusterCoordinator.ClusterRunStatus finalStatus = null;
            long doneDeadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < doneDeadline) {
                finalStatus = survivor.status(runId).toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (finalStatus.status() == RunLease.Status.SUCCEEDED) break;
                Thread.sleep(100);
            }
            assertNotNull(finalStatus);
            assertEquals(RunLease.Status.SUCCEEDED, finalStatus.status());
            assertEquals("akka-sigkill-survivor", finalStatus.result().get("approver"));
            RunLease finalLease = leaseStore.find(runId).orElseThrow();
            assertEquals("akka-survivor-2", finalLease.ownerNodeId());
            assertTrue(finalLease.generation() >= 2L, "Failover must advance generation >= 2");
            assertFalse(leaseStore.verifyGeneration(runId, "akka-child-1", 1L));
        }
    }
}
