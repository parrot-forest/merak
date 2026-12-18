package merak.cluster.parrot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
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
 *
 * <p>Wave 2 hardening: immediately cancels local execution upon lease-renewal loss (zero
 * split-brain continuation), runs separate exception-resilient lease-renewal and failover-scan
 * schedulers, uses a bounded HTTP executor with configurable {@code bindHost}/{@code advertiseHost},
 * optional Bearer auth, 1 MiB body size caps, non-blocking completion watchers, and bounded
 * terminal status eviction.
 */
public final class ParrotClusterCoordinator implements RunClusterCoordinator {
    public static final int DEFAULT_MAX_BODY_BYTES = 1024 * 1024;
    private static final int MAX_TERMINAL_CACHE = 2048;
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicInteger HTTP_SEQ = new AtomicInteger(1);

    private record OwnedRun(
            String logicalRunId,
            UUID merakJobId,
            long generation,
            JobHandle handle,
            CompletableFuture<MerakJobResult> completion) {
        OwnedRun(String runId, UUID id, long generation, JobHandle handle) {
            this(runId, id, generation, handle, handle.completion().toCompletableFuture());
        }
    }

    private final String nodeId;
    private final String endpoint;
    private final String authToken;
    private final int maxBodyBytes;
    private final JdbcRunLeaseStore leaseStore;
    private final GraphRegistry graphs;
    private final MerakEngine engine;
    private final Duration leaseDuration;
    private final HttpServer server;
    private final ThreadPoolExecutor httpExecutor;
    private final HttpClient httpClient;
    private final ScheduledExecutorService renewScheduler;
    private final ScheduledExecutorService failoverScheduler;
    private final ConcurrentHashMap<String, OwnedRun> localRuns = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> logicalToMerakUuid = new ConcurrentHashMap<>();
    private final Map<String, ClusterRunStatus> terminalCache =
            Collections.synchronizedMap(
                    new LinkedHashMap<>(128, 0.75f, true) {
                        @Override
                        protected boolean removeEldestEntry(Map.Entry<String, ClusterRunStatus> eldest) {
                            return size() > MAX_TERMINAL_CACHE;
                        }
                    });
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
        this(
                nodeId,
                "127.0.0.1",
                "127.0.0.1",
                bindPort,
                null,
                DEFAULT_MAX_BODY_BYTES,
                leaseStore,
                runStore,
                graphs,
                leaseDuration,
                failoverPollInterval);
    }

    public ParrotClusterCoordinator(
            String nodeId,
            String bindHost,
            String advertiseHost,
            int bindPort,
            String authToken,
            int maxBodyBytes,
            JdbcRunLeaseStore leaseStore,
            JdbcRunStore runStore,
            GraphRegistry graphs,
            Duration leaseDuration,
            Duration failoverPollInterval)
            throws IOException {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore");
        this.graphs = Objects.requireNonNull(graphs, "graphs");
        this.authToken = (authToken == null || authToken.isBlank()) ? null : authToken;
        this.maxBodyBytes = Math.max(1024, maxBodyBytes);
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
        this.httpExecutor =
                new ThreadPoolExecutor(
                        4,
                        16,
                        60L,
                        TimeUnit.SECONDS,
                        new ArrayBlockingQueue<>(128),
                        r -> {
                            Thread t = new Thread(r, "merak-cluster-http-" + nodeId + "-" + HTTP_SEQ.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
        this.httpExecutor.allowCoreThreadTimeOut(true);

        String effectiveBind = (bindHost == null || bindHost.isBlank()) ? "127.0.0.1" : bindHost;
        String effectiveAdvertise =
                (advertiseHost == null || advertiseHost.isBlank()) ? effectiveBind : advertiseHost;
        this.server = HttpServer.create(new InetSocketAddress(effectiveBind, bindPort), 0);
        this.server.setExecutor(httpExecutor);
        int actualPort = server.getAddress().getPort();
        this.endpoint = "http://" + effectiveAdvertise + ":" + actualPort;
        registerHttpRoutes();
        this.server.start();

        this.renewScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "merak-cluster-renew-" + nodeId);
                            t.setDaemon(true);
                            return t;
                        });
        this.failoverScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "merak-cluster-failover-" + nodeId);
                            t.setDaemon(true);
                            return t;
                        });
        long renewMs = Math.max(100L, this.leaseDuration.toMillis() / 3);
        long pollMs = failoverPollInterval == null ? 250L : Math.max(50L, failoverPollInterval.toMillis());
        renewScheduler.scheduleAtFixedRate(this::safeRenewOwnedLeases, renewMs, renewMs, TimeUnit.MILLISECONDS);
        failoverScheduler.scheduleAtFixedRate(this::safeScanAndClaimExpiredRuns, pollMs, pollMs, TimeUnit.MILLISECONDS);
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
                            if (acquired.isEmpty()) {
                                handle.cancel();
                                throw new IllegalStateException(
                                        "Failed to acquire exclusive cluster lease for runId=" + persistedId);
                            }
                            long gen = acquired.get().generation();
                            OwnedRun owned = new OwnedRun(persistedId, handle.id(), gen, handle);
                            localRuns.put(persistedId, owned);
                            logicalToMerakUuid.put(runId, persistedId);
                            watchCompletion(owned);
                            return new ClusterRunStatus(
                                    persistedId, nodeId, gen, RunLease.Status.RUNNING, Map.of(), "");
                        });
    }

    /** Wait for the matching event wait in the committed view and in the recovery store. */
    public boolean awaitWaitingCheckpoint(
            String runId, String eventKey, JdbcRunStore runStore, Duration timeout) {
        Objects.requireNonNull(eventKey, "eventKey");
        Objects.requireNonNull(runStore, "runStore");
        Objects.requireNonNull(timeout, "timeout");
        String key = logicalToMerakUuid.getOrDefault(runId, runId);
        OwnedRun local = localRuns.get(key);
        if (local == null || timeout.isNegative()) return false;
        long budget = TimeUnit.NANOSECONDS.convert(timeout);
        long started = System.nanoTime();
        try {
            while (!closed && localRuns.get(key) == local) {
                var waiting = local.handle().waitSnapshots().values().stream()
                        .filter(w -> w.phase() == WaitSnapshot.Phase.WAITING
                                && eventKey.equals(w.request().key()))
                        .findFirst();
                if (waiting.isPresent() && runStore.load(local.merakJobId())
                        .filter(stored -> stored.state() == RunState.WAITING && !stored.suspended())
                        .filter(stored -> hasPersistedWait(stored.checkpoint(), waiting.get().waitId()))
                        .isPresent()) return true;
                long remaining = budget - (System.nanoTime() - started);
                if (remaining <= 0) return false;
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(25)));
            }
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static boolean hasPersistedWait(Values checkpoint, UUID waitId) {
        Object rawOwner = checkpoint.get("owner").orElse(null);
        if (!(rawOwner instanceof Map<?, ?> owner)) return false;
        Object rawWaits = owner.get("waits");
        if (!(rawWaits instanceof Iterable<?> waits)) return false;
        for (Object rawWait : waits) {
            if (!(rawWait instanceof Map<?, ?> row)) continue;
            if (waitId.toString().equals(row.get("waitId"))) return true;
        }
        return false;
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
            if (!local.handle().cancel()) return CompletableFuture.completedStage(false);
            if (leaseStore.markFinished(key, nodeId, local.generation(), RunLease.Status.CANCELLED)) {
                terminalCache.put(key, new ClusterRunStatus(
                        key, nodeId, local.generation(), RunLease.Status.CANCELLED, Map.of(), ""));
                localRuns.remove(key, local);
            }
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
            CompletableFuture<MerakJobResult> cf = local.completion();
            MerakJobResult done = cf.isDone() && !cf.isCompletedExceptionally() ? cf.getNow(null) : null;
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
        ClusterRunStatus cached = terminalCache.get(key);
        if (cached != null) {
            return CompletableFuture.completedStage(cached);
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
        // Mark closed before suspending so watchCompletion never mistakes suspension for terminal FAILED.
        closed = true;
        renewScheduler.shutdownNow();
        failoverScheduler.shutdownNow();
        for (OwnedRun run : localRuns.values()) {
            try {
                leaseStore.renew(run.logicalRunId(), nodeId, run.generation(), leaseDuration);
                engine.suspend(run.merakJobId()).toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
        close();
    }

    /**
     * Simulates an abrupt cold crash (equivalent to {@code kill -9} / power loss): stops lease
     * renewal, HTTP server, and engine immediately WITHOUT calling {@code engine.suspend()},
     * leaving durable JDBC state un-suspended for surviving peers to fence and recover.
     */
    public void simulateHardKill() {
        closed = true;
        renewScheduler.shutdownNow();
        failoverScheduler.shutdownNow();
        server.stop(0);
        httpExecutor.shutdownNow();
        localRuns.clear();
        engine.close();
    }

    @Override
    public void close() {
        closed = true;
        renewScheduler.shutdownNow();
        failoverScheduler.shutdownNow();
        server.stop(0);
        httpExecutor.shutdownNow();
        engine.close();
    }

    private void safeRenewOwnedLeases() {
        try {
            renewOwnedLeases();
        } catch (Throwable err) {
            System.err.println("[ParrotClusterCoordinator:" + nodeId + "] renew tick error: " + err);
        }
    }

    private void renewOwnedLeases() {
        if (closed) return;
        for (OwnedRun run : List.copyOf(localRuns.values())) {
            if (!run.completion().isDone()) {
                boolean renewed =
                        leaseStore.renew(run.logicalRunId(), nodeId, run.generation(), leaseDuration);
                if (!renewed && !run.completion().isDone()) {
                    // Fenced out! IMMEDIATELY halt local execution so zero split-brain work continues!
                    localRuns.remove(run.logicalRunId(), run);
                    try {
                        run.handle().cancel();
                    } catch (Throwable ignored) {
                    }
                }
            }
        }
    }

    private void safeScanAndClaimExpiredRuns() {
        try {
            scanAndClaimExpiredRuns();
        } catch (Throwable err) {
            System.err.println("[ParrotClusterCoordinator:" + nodeId + "] failover scan error: " + err);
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
                                    } else {
                                        leaseStore.expireForRetry(
                                                newLease.runId(), nodeId, newLease.generation());
                                        System.err.println(
                                                "[ParrotClusterCoordinator:"
                                                        + nodeId
                                                        + "] resume failed for "
                                                        + newLease.runId()
                                                        + " (lease expired & generation advanced for retry): "
                                                        + err);
                                    }
                                });
            }
        }
    }

    private void watchCompletion(OwnedRun owned) {
        owned.completion()
                .whenComplete(
                        (res, err) -> {
                            if (closed) {
                                localRuns.remove(owned.logicalRunId(), owned);
                                return;
                            }
                            RunLease.Status term;
                            Map<String, Object> resultMap = Map.of();
                            String errMsg = "";
                            if (err != null || res == null) {
                                term = RunLease.Status.FAILED;
                                errMsg = err != null ? String.valueOf(err.getMessage()) : "failed";
                            } else if (res.isSucceed()) {
                                term = RunLease.Status.SUCCEEDED;
                                resultMap = res.result().asMap();
                            } else if (res.status() == MerakJobResult.Status.CANCELLED) {
                                term = RunLease.Status.CANCELLED;
                            } else {
                                term = RunLease.Status.FAILED;
                                errMsg = res.cause() != null ? String.valueOf(res.cause().getMessage()) : "failed";
                            }
                            // The lease stores only the status. Keep the local handle visible
                            // until a reader can obtain the result from the terminal cache.
                            if (leaseStore.markFinished(owned.logicalRunId(), nodeId, owned.generation(), term)) {
                                terminalCache.put(
                                        owned.logicalRunId(),
                                        new ClusterRunStatus(
                                                owned.logicalRunId(),
                                                nodeId,
                                                owned.generation(),
                                                term,
                                                resultMap,
                                                errMsg));
                            }
                            localRuns.remove(owned.logicalRunId(), owned);
                        });
    }

    @SuppressWarnings("unchecked")
    private void registerHttpRoutes() {
        server.createContext(
                "/event",
                ex ->
                        handlePostJson(
                                ex,
                                body -> {
                                    boolean ok =
                                            routeEvent(
                                                            String.valueOf(body.get("runId")),
                                                            String.valueOf(body.get("eventKey")),
                                                            (Map<String, Object>) body.get("payload"))
                                                    .toCompletableFuture()
                                                    .get(10, TimeUnit.SECONDS);
                                    return Map.of("delivered", ok);
                                }));
        server.createContext(
                "/cancel",
                ex ->
                        handlePostJson(
                                ex,
                                body -> {
                                    boolean ok =
                                            cancel(String.valueOf(body.get("runId")))
                                                    .toCompletableFuture()
                                                    .get(10, TimeUnit.SECONDS);
                                    return Map.of("cancelled", ok);
                                }));
        server.createContext(
                "/status",
                ex ->
                        handlePostJson(
                                ex,
                                body -> {
                                    ClusterRunStatus st =
                                            status(String.valueOf(body.get("runId")))
                                                    .toCompletableFuture()
                                                    .get(10, TimeUnit.SECONDS);
                                    return Map.of(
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
                                            st.error());
                                }));
    }

    @FunctionalInterface
    private interface JsonRouteHandler {
        Map<String, Object> handle(Map<String, Object> body) throws Exception;
    }

    @SuppressWarnings("unchecked")
    private void handlePostJson(HttpExchange ex, JsonRouteHandler handler) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                writeJson(ex, 405, Map.of("error", "Method Not Allowed"));
                return;
            }
            if (!isAuthorized(ex)) {
                writeJson(ex, 401, Map.of("error", "Unauthorized"));
                return;
            }
            byte[] raw = readBoundedBody(ex.getRequestBody(), maxBodyBytes);
            if (raw == null) {
                writeJson(ex, 413, Map.of("error", "Payload too large"));
                return;
            }
            Map<String, Object> body = MAPPER.readValue(raw, LinkedHashMap.class);
            Map<String, Object> resp = handler.handle(body);
            writeJson(ex, 200, resp);
        } catch (IllegalArgumentException bad) {
            writeJson(ex, 400, Map.of("error", String.valueOf(bad.getMessage())));
        } catch (Exception err) {
            writeJson(ex, 500, Map.of("error", String.valueOf(err.getMessage())));
        }
    }

    private boolean isAuthorized(HttpExchange ex) {
        if (authToken == null) return true;
        String header = ex.getRequestHeaders().getFirst("Authorization");
        if (header == null || !header.startsWith("Bearer ")) return false;
        String provided = header.substring("Bearer ".length());
        return MessageDigest.isEqual(
                authToken.getBytes(StandardCharsets.UTF_8),
                provided.getBytes(StandardCharsets.UTF_8));
    }

    static byte[] readBoundedBody(InputStream in, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int total = 0;
        int n;
        while ((n = in.read(buf)) != -1) {
            total += n;
            if (total > maxBytes) return null;
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private static void writeJson(HttpExchange ex, int status, Map<String, Object> payload)
            throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(payload);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    @SuppressWarnings("unchecked")
    private CompletionStage<Map<String, Object>> forwardPost(String url, Map<String, Object> body) {
        try {
            byte[] json = MAPPER.writeValueAsBytes(body);
            HttpRequest.Builder reqBuilder =
                    HttpRequest.newBuilder(URI.create(url))
                            .timeout(Duration.ofSeconds(5))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json));
            if (authToken != null) {
                reqBuilder.header("Authorization", "Bearer " + authToken);
            }
            return httpClient
                    .sendAsync(reqBuilder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                    .thenApply(
                            resp -> {
                                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                                    throw new CompletionException(
                                            new IllegalStateException(
                                                    "Peer HTTP error " + resp.statusCode() + ": " + resp.body()));
                                }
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
