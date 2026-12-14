package merak.cluster.parrot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import merak.MerakEngine;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.GraphRegistry;
import merak.graph.PublishedGraph;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;

/**
 * Multi-node Parrot Control-Plane cluster coordinator backed by {@link JdbcRunLeaseStore} fencing
 * leases, {@link JdbcRunStore} durable checkpoints, transparent HTTP/JSON peer routing, and
 * automatic expired-lease failover takeover.
 */
public final class ParrotClusterCoordinator implements RunClusterCoordinator {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private record OwnedRun(
            String logicalRunId,
            UUID merakJobId,
            long generation,
            JobHandle handle) {}

    private final String nodeId;
    private final String endpoint;
    private final JdbcRunLeaseStore leaseStore;
    private final GraphRegistry graphs;
    private final MerakEngine engine;
    private final Duration leaseDuration;
    private final HttpServer server;
    private final HttpClient httpClient;
    private final ScheduledExecutorService scheduler;
    private final ConcurrentHashMap<String, OwnedRun> localRuns = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> logicalToMerakUuid = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public ParrotClusterCoordinator(
            String nodeId,
            int bindPort,
            JdbcRunLeaseStore leaseStore,
            JdbcRunStore runStore,
            GraphRegistry graphs,
            Duration leaseDuration,
            Duration failoverPollInterval)
            throws IOException {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore");
        this.graphs = Objects.requireNonNull(graphs, "graphs");
        this.leaseDuration = leaseDuration == null ? Duration.ofSeconds(5) : leaseDuration;
        this.engine =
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
                                .extensions(new merak.ExtensionRegistry())
                                .durability(DurabilityOptions.using(runStore, graphs))
                                .build());
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", bindPort), 0);
        int actualPort = server.getAddress().getPort();
        this.endpoint = "http://127.0.0.1:" + actualPort;
        registerHttpRoutes();
        this.server.start();

        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "merak-cluster-coord-" + nodeId);
                            t.setDaemon(true);
                            return t;
                        });
        long renewMs = Math.max(100L, this.leaseDuration.toMillis() / 3);
        long pollMs = failoverPollInterval == null ? 250L : Math.max(50L, failoverPollInterval.toMillis());
        scheduler.scheduleAtFixedRate(this::renewOwnedLeases, renewMs, renewMs, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::scanAndClaimExpiredRuns, pollMs, pollMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public String nodeId() {
        return nodeId;
    }

    public String endpoint() {
        return endpoint;
    }

    public MerakEngine localEngine() {
        return engine;
    }

    @Override
    public CompletionStage<ClusterRunStatus> submit(
            String runId, String graphName, String graphVersion, Map<String, Object> parameters) {
        if (closed) {
            return CompletableFuture.failedStage(new IllegalStateException("Coordinator closed"));
        }
        PublishedGraph published = graphs.resolveVersion(graphName, graphVersion);
        MerakJob job =
                MerakJob.published(runId, published)
                        .withParameters(parameters == null ? Values.empty() : Values.copyOf(parameters));
        return engine.submitDurable(job)
                .thenApply(
                        handle -> {
                            String persistedId = handle.id().toString();
                            Optional<RunLease> acquired =
                                    leaseStore.tryAcquire(persistedId, nodeId, endpoint, leaseDuration);
                            long gen = acquired.map(RunLease::generation).orElse(1L);
                            OwnedRun owned = new OwnedRun(persistedId, handle.id(), gen, handle);
                            localRuns.put(persistedId, owned);
                            logicalToMerakUuid.put(runId, persistedId);
                            watchCompletion(owned);
                            return new ClusterRunStatus(
                                    persistedId, nodeId, gen, RunLease.Status.RUNNING, Map.of(), "");
                        });
    }

    @Override
    public CompletionStage<Boolean> routeEvent(
            String runId, String eventKey, Map<String, Object> payload) {
        String key = logicalToMerakUuid.getOrDefault(runId, runId);
        OwnedRun local = localRuns.get(key);
        if (local != null) {
            Optional<WaitSnapshot> activeWait =
                    local.handle().waitSnapshots().values().stream()
                            .filter(
                                    w ->
                                            w.phase() == WaitSnapshot.Phase.WAITING
                                                    && eventKey.equals(w.request().key()))
                            .findFirst();
            if (activeWait.isEmpty()) {
                return CompletableFuture.completedStage(false);
            }
            WaitEvent event =
                    activeWait
                            .get()
                            .event(
                                    UUID.randomUUID(),
                                    payload == null ? Values.empty() : Values.copyOf(payload));
            return local.handle()
                    .signal(event)
                    .thenApply(receipt -> receipt.status() == EventReceipt.Status.ACCEPTED);
        }
        Optional<RunLease> lease = leaseStore.find(key);
        if (lease.isEmpty()) return CompletableFuture.completedStage(false);
        if (nodeId.equals(lease.get().ownerNodeId())) {
            return CompletableFuture.completedStage(false);
        }
        // Forward transparently to authoritative remote Owner node!
        return forwardPost(
                        lease.get().ownerEndpoint() + "/event",
                        Map.of(
                                "runId",
                                key,
                                "eventKey",
                                eventKey,
                                "payload",
                                payload == null ? Map.of() : payload))
                .thenApply(m -> Boolean.TRUE.equals(m.get("delivered")));
    }

    @Override
    public CompletionStage<Boolean> cancel(String runId) {
        String key = logicalToMerakUuid.getOrDefault(runId, runId);
        OwnedRun local = localRuns.get(key);
        if (local != null) {
            local.handle().cancel();
            leaseStore.markFinished(key, nodeId, local.generation(), RunLease.Status.CANCELLED);
            return CompletableFuture.completedStage(true);
        }
        Optional<RunLease> lease = leaseStore.find(key);
        if (lease.isEmpty()) return CompletableFuture.completedStage(false);
        return forwardPost(lease.get().ownerEndpoint() + "/cancel", Map.of("runId", key))
                .thenApply(m -> Boolean.TRUE.equals(m.get("cancelled")));
    }

    @Override
    public CompletionStage<ClusterRunStatus> status(String runId) {
        String key = logicalToMerakUuid.getOrDefault(runId, runId);
        OwnedRun local = localRuns.get(key);
        if (local != null) {
            MerakJobResult done =
                    local.handle().completion().toCompletableFuture().isDone()
                            ? safeAwait(local.handle())
                            : null;
            RunLease.Status st =
                    done == null
                            ? RunLease.Status.RUNNING
                            : done.isSucceed()
                                    ? RunLease.Status.SUCCEEDED
                                    : done.status() == MerakJobResult.Status.CANCELLED
                                            ? RunLease.Status.CANCELLED
                                            : RunLease.Status.FAILED;
            return CompletableFuture.completedStage(
                    new ClusterRunStatus(
                            key,
                            nodeId,
                            local.generation(),
                            st,
                            done != null && done.isSucceed() ? done.result().asMap() : Map.of(),
                            done != null && done.cause() != null ? done.cause().getMessage() : ""));
        }
        Optional<RunLease> lease = leaseStore.find(key);
        if (lease.isEmpty()) {
            return CompletableFuture.failedStage(new IllegalArgumentException("Unknown runId: " + runId));
        }
        RunLease l = lease.get();
        if (!nodeId.equals(l.ownerNodeId()) && !l.ownerEndpoint().isBlank() && l.status() == RunLease.Status.RUNNING) {
            return forwardPost(l.ownerEndpoint() + "/status", Map.of("runId", key))
                    .thenApply(
                            m -> {
                                @SuppressWarnings("unchecked")
                                Map<String, Object> resMap =
                                        (Map<String, Object>) m.getOrDefault("result", Map.of());
                                return new ClusterRunStatus(
                                        key,
                                        String.valueOf(m.get("ownerNodeId")),
                                        ((Number) m.get("generation")).longValue(),
                                        RunLease.Status.valueOf(String.valueOf(m.get("status"))),
                                        resMap,
                                        String.valueOf(m.getOrDefault("error", "")));
                            });
        }
        return CompletableFuture.completedStage(
                new ClusterRunStatus(key, l.ownerNodeId(), l.generation(), l.status(), Map.of(), ""));
    }

    /**
     * Simulates a graceful stop/crash with suspend (suspends local runs to durable checkpoint
     * before stopping lease renewal). Use {@link #simulateHardKill()} to test cold un-suspended
     * crash recovery.
     */
    public void simulateCrash() {
        for (OwnedRun run : localRuns.values()) {
            try {
                leaseStore.renew(run.logicalRunId(), nodeId, run.generation(), leaseDuration);
                engine.suspend(run.merakJobId()).toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // Best effort suspend on crash simulation
            }
        }
        closed = true;
        scheduler.shutdownNow();
        server.stop(0);
        engine.close();
    }

    /**
     * Simulates an abrupt cold crash (equivalent to {@code kill -9} / power loss): stops lease
     * renewal, HTTP server, and engine immediately WITHOUT calling {@code engine.suspend()},
     * leaving durable JDBC state un-suspended for surviving peers to fence and recover.
     */
    public void simulateHardKill() {
        closed = true;
        scheduler.shutdownNow();
        server.stop(0);
        localRuns.clear();
        engine.close();
    }

    @Override
    public void close() {
        closed = true;
        scheduler.shutdownNow();
        server.stop(0);
        engine.close();
    }

    private void renewOwnedLeases() {
        if (closed) return;
        for (OwnedRun run : localRuns.values()) {
            if (!run.handle().completion().toCompletableFuture().isDone()) {
                boolean renewed =
                        leaseStore.renew(run.logicalRunId(), nodeId, run.generation(), leaseDuration);
                if (!renewed) {
                    // Fenced out! Another node took over with a higher generation.
                    localRuns.remove(run.logicalRunId());
                }
            }
        }
    }

    private void scanAndClaimExpiredRuns() {
        if (closed) return;
        for (RunLease expired : leaseStore.findExpiredRunning()) {
            if (localRuns.containsKey(expired.runId())) continue;
            Optional<RunLease> claimed =
                    leaseStore.tryFailoverClaim(expired.runId(), nodeId, endpoint, leaseDuration);
            if (claimed.isPresent()) {
                RunLease newLease = claimed.get();
                UUID jobUuid = UUID.fromString(newLease.runId());
                engine.resume(jobUuid)
                        .whenComplete(
                                (handle, err) -> {
                                    if (err == null && handle != null) {
                                        OwnedRun owned =
                                                new OwnedRun(
                                                        newLease.runId(),
                                                        jobUuid,
                                                        newLease.generation(),
                                                        handle);
                                        localRuns.put(newLease.runId(), owned);
                                        watchCompletion(owned);
                                    } else if (err != null) {
                                        // Release lease for immediate retry instead of leaving an orphaned RUNNING lease!
                                        leaseStore.expireForRetry(
                                                newLease.runId(), nodeId, newLease.generation());
                                        System.err.println(
                                                "[ParrotClusterCoordinator:"
                                                        + nodeId
                                                        + "] resume failed for "
                                                        + newLease.runId()
                                                        + " (lease expired for retry): "
                                                        + err);
                                    }
                                });
            }
        }
    }

    private void watchCompletion(OwnedRun owned) {
        CompletableFuture.runAsync(
                () -> {
                    MerakJobResult res = safeAwait(owned.handle());
                    if (res == null || closed) return;
                    RunLease.Status term =
                            res.isSucceed()
                                    ? RunLease.Status.SUCCEEDED
                                    : res.status() == MerakJobResult.Status.CANCELLED
                                            ? RunLease.Status.CANCELLED
                                            : RunLease.Status.FAILED;
                    leaseStore.markFinished(owned.logicalRunId(), nodeId, owned.generation(), term);
                });
    }

    private static MerakJobResult safeAwait(JobHandle handle) {
        try {
            return handle.await();
        } catch (Exception err) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private void registerHttpRoutes() {
        server.createContext(
                "/event",
                ex -> {
                    Map<String, Object> body = MAPPER.readValue(ex.getRequestBody(), LinkedHashMap.class);
                    boolean ok =
                            routeEvent(
                                            String.valueOf(body.get("runId")),
                                            String.valueOf(body.get("eventKey")),
                                            (Map<String, Object>) body.get("payload"))
                                    .toCompletableFuture()
                                    .join();
                    writeJson(ex, Map.of("delivered", ok));
                });
        server.createContext(
                "/cancel",
                ex -> {
                    Map<String, Object> body = MAPPER.readValue(ex.getRequestBody(), LinkedHashMap.class);
                    boolean ok = cancel(String.valueOf(body.get("runId"))).toCompletableFuture().join();
                    writeJson(ex, Map.of("cancelled", ok));
                });
        server.createContext(
                "/status",
                ex -> {
                    Map<String, Object> body = MAPPER.readValue(ex.getRequestBody(), LinkedHashMap.class);
                    ClusterRunStatus st = status(String.valueOf(body.get("runId"))).toCompletableFuture().join();
                    writeJson(
                            ex,
                            Map.of(
                                    "runId",
                                    st.runId(),
                                    "ownerNodeId",
                                    st.ownerNodeId(),
                                    "generation",
                                    st.generation(),
                                    "status",
                                    st.status().name(),
                                    "result",
                                    st.result(),
                                    "error",
                                    st.error()));
                });
    }

    private static void writeJson(com.sun.net.httpserver.HttpExchange ex, Map<String, Object> payload)
            throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(payload);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(200, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    @SuppressWarnings("unchecked")
    private CompletionStage<Map<String, Object>> forwardPost(String url, Map<String, Object> body) {
        try {
            byte[] json = MAPPER.writeValueAsBytes(body);
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(url))
                            .timeout(Duration.ofSeconds(5))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                            .build();
            return httpClient
                    .sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                    .thenApply(
                            resp -> {
                                try {
                                    return MAPPER.readValue(resp.body(), LinkedHashMap.class);
                                } catch (Exception err) {
                                    throw new CompletionException(err);
                                }
                            });
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }
}
