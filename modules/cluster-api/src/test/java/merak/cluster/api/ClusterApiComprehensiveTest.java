package merak.cluster.api;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import merak.agent.AgentOperationResolution;
import merak.agent.ToolCall;
import merak.api.Values;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Unit, boundary, and split-brain fencing tests for {@code merak-cluster-api}. */
class ClusterApiComprehensiveTest {

    @Test
    void executionPlacementAndEnvelopeValidationEnforceContracts() {
        assertEquals(ExecutionPlacement.Mode.LOCAL, ExecutionPlacement.local().mode());
        var remote = ExecutionPlacement.remote("gpu.pool", "cuda", "a100");
        assertEquals(ExecutionPlacement.Mode.REMOTE, remote.mode());
        assertTrue(remote.tags().contains("cuda"));
        assertThrows(IllegalArgumentException.class, () -> ExecutionPlacement.remote(" "));

        var env =
                new RemoteTaskEnvelope(
                        "op-1",
                        "run-1",
                        2L,
                        "pool-a",
                        "tool.x",
                        "1",
                        TaskDescriptor.Effect.READ_ONLY,
                        Map.of("k", "v"),
                        12345L,
                        "00-abc");
        assertEquals(new TaskReference("tool.x", "1"), env.taskReference());
        assertEquals("00-abc", env.getTraceParent());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RemoteTaskEnvelope(
                                "", "r", 1, "p", "t", "1", TaskDescriptor.Effect.PURE, Map.of(), 1, ""));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RemoteTaskEnvelope(
                                "op", "r", 0, "p", "t", "1", TaskDescriptor.Effect.PURE, Map.of(), 1, ""));
    }

    @Test
    void jdbcRunLeaseStoreEnforcesAcquireRenewFailoverFencingAndTerminalStates(@TempDir Path dir) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:file:" + dir.resolve("lease-api-db") + ";WRITE_DELAY=0");
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-11T00:00:00Z"));
        Clock mutableClock =
                new Clock() {
                    @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
                    @Override public Clock withZone(java.time.ZoneId zone) { return this; }
                    @Override public Instant instant() { return now.get(); }
                };

        JdbcRunLeaseStore store = new JdbcRunLeaseStore(ds, mutableClock);

        // Acquire generation 1
        RunLease l1 = store.tryAcquire("run-1", "node-A", "http://a", Duration.ofSeconds(5)).orElseThrow();
        assertEquals(1L, l1.generation());
        assertTrue(store.tryAcquire("run-1", "node-B", "http://b", Duration.ofSeconds(5)).isEmpty());
        assertTrue(store.verifyGeneration("run-1", "node-A", 1L));
        assertTrue(store.renew("run-1", "node-A", 1L, Duration.ofSeconds(5)));

        // Before expiry, failover claim is rejected
        assertTrue(store.tryFailoverClaim("run-1", "node-B", "http://b", Duration.ofSeconds(5)).isEmpty());

        // Advance clock past lease expiry -> Node B claims generation 2!
        now.set(now.get().plusSeconds(10));
        assertEquals(1, store.findExpiredRunning().size());
        RunLease l2 = store.tryFailoverClaim("run-1", "node-B", "http://b", Duration.ofSeconds(5)).orElseThrow();
        assertEquals(2L, l2.generation());
        assertEquals("node-B", l2.ownerNodeId());

        // Split-brain Node A (gen 1) is fenced out on verify, renew, and markFinished!
        assertFalse(store.verifyGeneration("run-1", "node-A", 1L));
        assertFalse(store.renew("run-1", "node-A", 1L, Duration.ofSeconds(5)));
        assertFalse(store.markFinished("run-1", "node-A", 1L, RunLease.Status.SUCCEEDED));

        // Node B (gen 2) cleanly marks finished
        assertThrows(
                IllegalArgumentException.class,
                () -> store.markFinished("run-1", "node-B", 2L, RunLease.Status.RUNNING));
        assertTrue(store.markFinished("run-1", "node-B", 2L, RunLease.Status.SUCCEEDED));
        assertEquals(RunLease.Status.SUCCEEDED, store.find("run-1").orElseThrow().status());
    }

    @Test
    void compositeTransportAndRemoteTaskClientReconcileStates() throws Exception {
        RemoteTaskTransport tA =
                new RemoteTaskTransport() {
                    @Override
                    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope e) {
                        return CompletableFuture.completedStage(
                                RemoteTaskResult.completed(e.getOperationKey(), "wA", Map.of("src", "A")));
                    }

                    @Override
                    public CompletionStage<RemoteTaskResult> reconcile(String pool, String opKey) {
                        if ("in-prog".equals(opKey)) {
                            return CompletableFuture.completedStage(
                                    new RemoteTaskResult(opKey, RemoteTaskResult.Status.IN_PROGRESS, "wA", Map.of(), ""));
                        }
                        return CompletableFuture.completedStage(RemoteTaskResult.notStarted(opKey));
                    }
                };
        var composite = new RemoteTaskTransport.Composite(Map.of("alpha.", tA), null);
        assertThrows(
                IllegalArgumentException.class,
                () -> composite.reconcile("unknown.pool", "k1"));

        var client =
                new RemoteTaskClient(
                        "alpha.pool", TaskDescriptor.Effect.WRITE, composite, null, null, 0);
        assertEquals(
                AgentOperationResolution.Status.UNKNOWN,
                client.reconcile(new ToolCall("in-prog", new TaskReference("t", "1"), Values.empty()), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
        assertEquals(
                AgentOperationResolution.Status.NOT_STARTED,
                client.reconcile(new ToolCall("missing", new TaskReference("t", "1"), Values.empty()), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());

        // Invoke READ_ONLY with retry recovery + WRITE failure without retry + ClusterRunStatus
        var attempts = new java.util.concurrent.atomic.AtomicInteger(0);
        RemoteTaskTransport flaky =
                new RemoteTaskTransport() {
                    @Override
                    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope e) {
                        if (attempts.incrementAndGet() == 1) {
                            return CompletableFuture.failedStage(new RuntimeException("transient"));
                        }
                        if ("fail-result".equals(e.getOperationKey())) {
                            return CompletableFuture.completedStage(
                                    RemoteTaskResult.failed(e.getOperationKey(), "w1", "boom"));
                        }
                        return CompletableFuture.completedStage(
                                RemoteTaskResult.completed(e.getOperationKey(), "w2", Map.of("ok", true)));
                    }

                    @Override
                    public CompletionStage<RemoteTaskResult> reconcile(String pool, String opKey) {
                        return CompletableFuture.completedStage(
                                RemoteTaskResult.completed(opKey, "w2", Map.of("ok", true)));
                    }
                };
        var fallbackComposite = new RemoteTaskTransport.Composite(Map.of(), flaky);
        var readClient =
                new RemoteTaskClient(
                        "any.pool", TaskDescriptor.Effect.READ_ONLY, fallbackComposite, null, null, 2);
        assertEquals(
                Boolean.TRUE,
                readClient
                        .invoke(new ToolCall("op-r", new TaskReference("t", "1"), Values.empty()), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .get("ok")
                        .orElseThrow());
        assertEquals(
                AgentOperationResolution.Status.COMPLETED,
                readClient
                        .reconcile(new ToolCall("op-r", new TaskReference("t", "1"), Values.empty()), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
        assertNotNull(readClient.recoveryReference());

        var writeClient =
                new RemoteTaskClient(
                        "any.pool", TaskDescriptor.Effect.WRITE, fallbackComposite, null, null, 0);
        assertThrows(
                ExecutionException.class,
                () ->
                        writeClient
                                .invoke(
                                        new ToolCall("fail-result", new TaskReference("t", "1"), Values.empty()),
                                        null)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));

        var st =
                new RunClusterCoordinator.ClusterRunStatus(
                        "r1", "n1", 1L, RunLease.Status.RUNNING, Map.of(), "");
        assertEquals("r1", st.runId());
    }
}
