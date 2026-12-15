package merak.cluster.parrot;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.cluster.api.*;
import merak.graph.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(45)
class Wave2ClusterHardeningAndPlacementTest {

    private static JdbcDataSource h2(String name) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }

    @Test
    void leaseStoreEnforcesExpiryInVerifyGenerationAndAdvancesGenOnExpireForRetry() {
        JdbcDataSource ds = h2("w2_lease_" + UUID.randomUUID().toString().replace("-", ""));
        Instant t0 = Instant.parse("2026-12-15T00:00:00Z");
        Clock fixedT0 = Clock.fixed(t0, ZoneOffset.UTC);
        JdbcRunLeaseStore storeT0 = new JdbcRunLeaseStore(ds, fixedT0);

        RunLease lease = storeT0.tryAcquire("run-exp-1", "node-a", "http://a:1", Duration.ofSeconds(5)).orElseThrow();
        assertEquals(1L, lease.generation());
        assertTrue(storeT0.verifyGeneration("run-exp-1", "node-a", 1L));

        // After lease expires, verifyGeneration MUST return false even before any peer claims it!
        JdbcRunLeaseStore storeAfterExpiry =
                new JdbcRunLeaseStore(ds, Clock.fixed(t0.plusSeconds(10), ZoneOffset.UTC));
        assertFalse(
                storeAfterExpiry.verifyGeneration("run-exp-1", "node-a", 1L),
                "Expired lease must fail verifyGeneration");
        assertEquals(1, storeAfterExpiry.findExpiredRunning(10).size());

        // expireForRetry MUST advance generation so stale owner gen=1 is permanently fenced!
        assertTrue(storeT0.expireForRetry("run-exp-1", "node-a", 1L));
        RunLease afterRetry = storeT0.find("run-exp-1").orElseThrow();
        assertEquals(2L, afterRetry.generation(), "expireForRetry must increment generation");
        assertFalse(storeT0.verifyGeneration("run-exp-1", "node-a", 1L));
    }

    @Test
    void httpWorkerEnforcesWriteMutualExclusionFencingDeadlineAuthAndStrictUnknownReconcile()
            throws Exception {
        JdbcDataSource ds = h2("w2_http_" + UUID.randomUUID().toString().replace("-", ""));
        JdbcOperationLedger ledger = new JdbcOperationLedger(ds);
        JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(ds);
        RunLease activeLease =
                leaseStore.tryAcquire("run-w2", "node-1", "http://127.0.0.1:9", Duration.ofSeconds(30)).orElseThrow();

        AtomicInteger writeExecutions = new AtomicInteger(0);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TaskReference writeRef = new TaskReference("ledger.debit", "1");
        String secretToken = "wave2-secret-token";

        try (HttpRemoteWorkerServer worker =
                new HttpRemoteWorkerServer(
                        "w1",
                        "pay.pool",
                        "127.0.0.1",
                        "127.0.0.1",
                        0,
                        ledger,
                        leaseStore,
                        secretToken,
                        64 * 1024,
                        8)) {
            worker.register(
                    writeRef,
                    env -> {
                        writeExecutions.incrementAndGet();
                        entered.countDown();
                        release.await(5, TimeUnit.SECONDS);
                        return Map.of("charged", true, "amount", env.getArguments().get("amount"));
                    });

            // 1) Unauthorized HTTP request rejected with 401; wrong method rejected with 405
            HttpClient raw = HttpClient.newHttpClient();
            HttpResponse<String> unauth =
                    raw.send(
                            HttpRequest.newBuilder(URI.create(worker.endpoint() + "/reconcile"))
                                    .POST(HttpRequest.BodyPublishers.ofString("{\"operationKey\":\"k\"}"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(401, unauth.statusCode());

            HttpResponse<String> wrongMethod =
                    raw.send(
                            HttpRequest.newBuilder(URI.create(worker.endpoint() + "/dispatch"))
                                    .header("Authorization", "Bearer " + secretToken)
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(405, wrongMethod.statusCode());

            HttpRemoteTaskTransport transport = new HttpRemoteTaskTransport(Duration.ofSeconds(5), secretToken);
            transport.registerEndpoint("pay.pool", worker.endpoint());

            // 2) Stale fencing generation rejected BEFORE handler runs
            RemoteTaskEnvelope staleEnv =
                    new RemoteTaskEnvelope(
                            "op-stale",
                            "run-w2",
                            99L, // wrong generation
                            "pay.pool",
                            "ledger.debit",
                            "1",
                            TaskDescriptor.Effect.WRITE,
                            Map.of("amount", 10),
                            System.currentTimeMillis() + 10_000,
                            "");
            RemoteTaskResult staleRes = transport.dispatch(staleEnv).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(RemoteTaskResult.Status.FAILED, staleRes.getStatus());
            assertEquals(0, writeExecutions.get());

            // 3) Expired deadline rejected BEFORE handler runs
            RemoteTaskEnvelope expiredEnv =
                    new RemoteTaskEnvelope(
                            "op-expired",
                            "run-w2",
                            activeLease.generation(),
                            "pay.pool",
                            "ledger.debit",
                            "1",
                            TaskDescriptor.Effect.WRITE,
                            Map.of("amount", 10),
                            System.currentTimeMillis() - 1_000,
                            "");
            RemoteTaskResult expRes = transport.dispatch(expiredEnv).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(RemoteTaskResult.Status.FAILED, expRes.getStatus());
            assertEquals(0, writeExecutions.get());

            // 4) Concurrent duplicate WRITE dispatches execute handler EXACTLY ONCE!
            RemoteTaskEnvelope writeEnv =
                    new RemoteTaskEnvelope(
                            "op-write-once",
                            "run-w2",
                            activeLease.generation(),
                            "pay.pool",
                            "ledger.debit",
                            "1",
                            TaskDescriptor.Effect.WRITE,
                            Map.of("amount", 500),
                            System.currentTimeMillis() + 10_000,
                            "");
            CompletableFuture<RemoteTaskResult> f1 = transport.dispatch(writeEnv).toCompletableFuture();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            CompletableFuture<RemoteTaskResult> f2 = transport.dispatch(writeEnv).toCompletableFuture();
            RemoteTaskResult r2 = f2.get(5, TimeUnit.SECONDS);
            assertEquals(RemoteTaskResult.Status.IN_PROGRESS, r2.getStatus());
            release.countDown();
            RemoteTaskResult r1 = f1.get(5, TimeUnit.SECONDS);
            assertEquals(RemoteTaskResult.Status.COMPLETED, r1.getStatus());
            assertEquals(1, writeExecutions.get(), "WRITE handler must execute strictly once");

            // 5) Reconcile with unreachable peer MUST return UNKNOWN (NEVER NOT_STARTED!)
            HttpRemoteTaskTransport withDeadPeer = new HttpRemoteTaskTransport(Duration.ofSeconds(2), secretToken);
            withDeadPeer.registerEndpoint("pay.pool", worker.endpoint());
            withDeadPeer.registerEndpoint("pay.pool", "http://127.0.0.1:1"); // unreachable
            RemoteTaskResult unk =
                    withDeadPeer.reconcile("pay.pool", "op-never-seen").toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(
                    RemoteTaskResult.Status.UNKNOWN,
                    unk.getStatus(),
                    "Unreachable worker during reconcile must return UNKNOWN, never NOT_STARTED");

            // 6) Empty pool reconcile MUST return UNKNOWN
            RemoteTaskResult emptyUnk =
                    withDeadPeer.reconcile("no-such-pool", "op-x").toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(RemoteTaskResult.Status.UNKNOWN, emptyUnk.getStatus());
        }
    }

    @Test
    void compositeMatchesLongestPrefixAndJsonGraphWithRemotePlacementExecutesOnHttpWorker()
            throws Exception {
        // 1) Composite longest-prefix check + RemoteTaskClient fail-closed check
        RemoteTaskTransport generic = new StubTransport("generic");
        RemoteTaskTransport gpu = new StubTransport("gpu");
        RemoteTaskTransport composite =
                new RemoteTaskTransport.Composite(
                        Map.of("jvm.", generic, "jvm.gpu.", gpu), null);
        RemoteTaskEnvelope gpuEnv =
                new RemoteTaskEnvelope(
                        "op-1", "r1", 1L, "jvm.gpu.a100", "t", "1",
                        TaskDescriptor.Effect.PURE, Map.of(), System.currentTimeMillis() + 5000, "");
        RemoteTaskResult routed = composite.dispatch(gpuEnv).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals("gpu", routed.getWorkerId(), "Longest prefix jvm.gpu. must beat jvm.");

        JdbcDataSource ds = h2("w2_fc_" + UUID.randomUUID().toString().replace("-", ""));
        JdbcRunLeaseStore ls = new JdbcRunLeaseStore(ds);
        assertThrows(
                IllegalArgumentException.class,
                () -> new RemoteTaskClient("p", TaskDescriptor.Effect.PURE, generic, null, ls, 1),
                "RemoteTaskClient must fail-closed when leaseStore != null and leaseSupplier == null");

        // 2) End-to-end JSON GraphDocument with declarative placement=REMOTE running on real MerakEngine + HTTP worker!
        TaskReference computeRef = new TaskReference("math.scale", "1");
        try (HttpRemoteWorkerServer worker =
                new HttpRemoteWorkerServer("remote-calc-1", "http.compute", 0, null, 4)) {
            worker.register(
                    computeRef,
                    env -> {
                        int x = ((Number) env.getArguments().get("x")).intValue();
                        int factor = ((Number) env.getArguments().get("factor")).intValue();
                        return Map.of("scaled", x * factor, "ranOn", "remote-calc-1");
                    });
            HttpRemoteTaskTransport transport = new HttpRemoteTaskTransport(Duration.ofSeconds(5));
            transport.registerEndpoint("http.compute", worker.endpoint());

            TaskRegistry regWithoutDispatcher = new TaskRegistry();
            TaskDescriptor desc =
                    new TaskDescriptor(
                            computeRef,
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            TaskDescriptor.StopContract.NONE);
            regWithoutDispatcher.registerVersion(desc, cfg -> ctx -> ctx.setOutput("scaled", -1));

            String jsonGraph =
                    """
                    {
                      "schemaVersion": 1,
                      "nodes": [
                        {
                          "id": "remoteStep",
                          "placement": {
                            "mode": "REMOTE",
                            "workerPool": "http.compute",
                            "tags": ["fast"]
                          },
                          "tasks": [
                            { "type": "math.scale", "version": "1", "config": { "factor": 7 } }
                          ]
                        }
                      ],
                      "outputMapping": {
                        "scaled": { "from": "output", "node": "remoteStep", "key": "scaled" },
                        "ranOn": { "from": "output", "node": "remoteStep", "key": "ranOn" }
                      }
                    }
                    """;

            // Without RemoteNodeDispatcher, compiling REMOTE placement fails fast!
            assertThrows(
                    IllegalStateException.class,
                    () -> new JsonGraphParser(regWithoutDispatcher).parse(jsonGraph));

            // With RemoteNodeDispatcher installed, ordinary MerakEngine DAG node runs remotely over HTTP!
            TaskRegistry reg = new TaskRegistry().withRemoteDispatcher(RemoteNodeDispatchers.using(transport));
            reg.registerVersion(desc, cfg -> ctx -> ctx.setOutput("scaled", -1));
            ActorAgentGraph graph = new JsonGraphParser(reg).parse(jsonGraph);
            try (MerakEngine engine =
                    MerakEngine.createAndStart(
                            merak.MerakConfigurator.builder()
                                    .runtime(
                                            new merak.runtime.RuntimeConfiguration(
                                                    merak.runtime.BackendId.EXECUTOR,
                                                    Set.of(merak.runtime.BackendId.EXECUTOR),
                                                    4,
                                                    4096,
                                                    4096,
                                                    64))
                                    .workerThreads(4)
                                    .build())) {
                var res =
                        engine.submit(MerakJob.of("remote-dag", graph).withParameters(Values.of("x", 6)))
                                .await();
                assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
                assertEquals(42, ((Number) res.result().require("scaled", Number.class)).intValue());
                assertEquals("remote-calc-1", res.result().require("ranOn", String.class));
            }
        }
    }

    private record StubTransport(String id) implements RemoteTaskTransport {
        @Override
        public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
            return CompletableFuture.completedStage(
                    RemoteTaskResult.completed(envelope.getOperationKey(), id, Map.of("via", id)));
        }

        @Override
        public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
            return CompletableFuture.completedStage(RemoteTaskResult.notStarted(operationKey));
        }
    }
}
