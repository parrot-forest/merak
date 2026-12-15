package merak.cluster.parrot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Real networked TCP/HTTP remote worker server exposing {@code POST /dispatch}, {@code POST
 * /reconcile}, and {@code GET /health} over JSON, backed by an optional persistent {@link
 * OperationLedger} (such as {@link JdbcOperationLedger}), optional {@link JdbcRunLeaseStore}
 * fencing verification, deadline enforcement, atomic {@link OperationLedger#tryBeginInProgress}
 * mutual exclusion for {@code Effect.WRITE}, bounded request bodies, and optional Bearer auth.
 */
public final class HttpRemoteWorkerServer implements AutoCloseable {
    public static final int DEFAULT_MAX_BODY_BYTES = 1024 * 1024;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String workerId;
    private final String poolName;
    private final Map<TaskReference, ParrotRemoteWorkerPool.RemoteTaskHandler> handlers =
            new ConcurrentHashMap<>();
    private final OperationLedger ledger;
    private final JdbcRunLeaseStore leaseStore;
    private final String authToken;
    private final int maxBodyBytes;
    private final HttpServer server;
    private final ThreadPoolExecutor executor;
    private final AtomicBoolean healthy = new AtomicBoolean(true);
    private final String endpoint;

    public HttpRemoteWorkerServer(
            String workerId, String poolName, int bindPort, OperationLedger ledger, int threads)
            throws IOException {
        this(workerId, poolName, "127.0.0.1", "127.0.0.1", bindPort, ledger, null, null, DEFAULT_MAX_BODY_BYTES, threads);
    }

    public HttpRemoteWorkerServer(
            String workerId,
            String poolName,
            String bindHost,
            String advertiseHost,
            int bindPort,
            OperationLedger ledger,
            JdbcRunLeaseStore leaseStore,
            String authToken,
            int maxBodyBytes,
            int threads)
            throws IOException {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.poolName = Objects.requireNonNull(poolName, "poolName");
        this.ledger = ledger != null ? ledger : OperationLedger.inMemory();
        this.leaseStore = leaseStore;
        this.authToken = (authToken == null || authToken.isBlank()) ? null : authToken;
        this.maxBodyBytes = Math.max(1024, maxBodyBytes);
        int maxWorkers = Math.max(2, threads);
        AtomicInteger seq = new AtomicInteger(1);
        this.executor =
                new ThreadPoolExecutor(
                        maxWorkers,
                        maxWorkers,
                        60L,
                        TimeUnit.SECONDS,
                        new ArrayBlockingQueue<>(256),
                        r -> {
                            Thread t = new Thread(r, "merak-http-worker-" + workerId + "-" + seq.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
        this.executor.allowCoreThreadTimeOut(true);
        String effectiveBind = (bindHost == null || bindHost.isBlank()) ? "127.0.0.1" : bindHost;
        String effectiveAdvertise =
                (advertiseHost == null || advertiseHost.isBlank()) ? effectiveBind : advertiseHost;
        this.server = HttpServer.create(new InetSocketAddress(effectiveBind, bindPort), 0);
        this.server.setExecutor(executor);
        this.endpoint = "http://" + effectiveAdvertise + ":" + server.getAddress().getPort();
        registerRoutes();
        this.server.start();
    }

    public HttpRemoteWorkerServer register(
            TaskReference ref, ParrotRemoteWorkerPool.RemoteTaskHandler handler) {
        handlers.put(Objects.requireNonNull(ref), Objects.requireNonNull(handler));
        return this;
    }

    public String workerId() { return workerId; }
    public String poolName() { return poolName; }
    public String endpoint() { return endpoint; }
    public void setHealthy(boolean up) { healthy.set(up); }
    public boolean isHealthy() { return healthy.get(); }

    private void registerRoutes() {
        server.createContext(
                "/health",
                ex -> {
                    int code = healthy.get() ? 200 : 503;
                    writeJson(ex, code, Map.of("workerId", workerId, "pool", poolName, "healthy", healthy.get()));
                });

        server.createContext(
                "/dispatch",
                ex -> {
                    if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                        writeJson(ex, 405, Map.of("error", "Method Not Allowed"));
                        return;
                    }
                    if (!isAuthorized(ex)) {
                        writeJson(ex, 401, Map.of("error", "Unauthorized"));
                        return;
                    }
                    if (!healthy.get()) {
                        writeJson(ex, 503, Map.of("error", "Worker unhealthy: " + workerId));
                        return;
                    }
                    String opKey = "unknown";
                    try {
                        byte[] raw = ParrotClusterCoordinator.readBoundedBody(ex.getRequestBody(), maxBodyBytes);
                        if (raw == null) {
                            writeJson(ex, 413, Map.of("error", "Payload too large"));
                            return;
                        }
                        RemoteTaskEnvelope env = MAPPER.readValue(raw, RemoteTaskEnvelope.class);
                        opKey = env.getOperationKey();

                        // 1. Check authoritative completion hit first
                        Optional<RemoteTaskResult> existing = ledger.find(opKey);
                        if (existing.isPresent()
                                && existing.get().getStatus() == RemoteTaskResult.Status.COMPLETED) {
                            writeJson(ex, 200, existing.get());
                            return;
                        }

                        // 2. Enforce deadline BEFORE running handler
                        if (env.getDeadlineEpochMs() > 0
                                && System.currentTimeMillis() > env.getDeadlineEpochMs()) {
                            ledger.recordFencedNotStarted(opKey, workerId, "Deadline exceeded");
                            writeJson(
                                    ex,
                                    200,
                                    RemoteTaskResult.failed(opKey, workerId, "Remote task deadline exceeded"));
                            return;
                        }

                        // 3. Enforce cluster fencing generation when leaseStore is attached
                        if (leaseStore != null
                                && !"local".equals(env.getRunId())
                                && !leaseStore.verifyActiveGeneration(env.getRunId(), env.getFencingGeneration())) {
                            ledger.recordFencedNotStarted(
                                    opKey, workerId, "Stale fencing generation " + env.getFencingGeneration());
                            writeJson(
                                    ex,
                                    200,
                                    RemoteTaskResult.failed(
                                            opKey,
                                            workerId,
                                            "Stale fencing generation rejected on worker: runId="
                                                    + env.getRunId()
                                                    + ", gen="
                                                    + env.getFencingGeneration()));
                            return;
                        }

                        ParrotRemoteWorkerPool.RemoteTaskHandler handler = handlers.get(env.taskReference());
                        if (handler == null) {
                            writeJson(
                                    ex,
                                    200,
                                    RemoteTaskResult.failed(
                                            opKey,
                                            workerId,
                                            "Unknown task on worker: " + env.taskReference()));
                            return;
                        }

                        // 4. Atomic mutual exclusion for Effect.WRITE via tryBeginInProgress
                        final String finalOpKey = opKey;
                        if (env.getEffect() == TaskDescriptor.Effect.WRITE) {
                            if (!ledger.tryBeginInProgress(finalOpKey, workerId)) {
                                RemoteTaskResult race =
                                        ledger.find(finalOpKey)
                                                .orElseGet(() -> RemoteTaskResult.inProgress(finalOpKey, workerId));
                                writeJson(ex, 200, race);
                                return;
                            }
                        } else {
                            ledger.recordInProgress(finalOpKey, workerId);
                        }

                        Map<String, Object> out = handler.execute(env);
                        Map<String, Object> safeOut = out == null ? Map.of() : out;
                        ledger.recordCompleted(opKey, workerId, safeOut);
                        writeJson(ex, 200, RemoteTaskResult.completed(opKey, workerId, safeOut));
                    } catch (Exception err) {
                        if (!"unknown".equals(opKey)) {
                            try {
                                ledger.recordFailed(opKey, workerId, String.valueOf(err.getMessage()));
                            } catch (Exception ignored) {
                            }
                        }
                        writeJson(
                                ex,
                                500,
                                RemoteTaskResult.failed(opKey, workerId, String.valueOf(err.getMessage())));
                    }
                });

        server.createContext(
                "/reconcile",
                ex -> {
                    if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                        writeJson(ex, 405, Map.of("error", "Method Not Allowed"));
                        return;
                    }
                    if (!isAuthorized(ex)) {
                        writeJson(ex, 401, Map.of("error", "Unauthorized"));
                        return;
                    }
                    try {
                        byte[] raw = ParrotClusterCoordinator.readBoundedBody(ex.getRequestBody(), maxBodyBytes);
                        if (raw == null) {
                            writeJson(ex, 413, Map.of("error", "Payload too large"));
                            return;
                        }
                        @SuppressWarnings("unchecked")
                        Map<String, Object> body = MAPPER.readValue(raw, LinkedHashMap.class);
                        String opKey = String.valueOf(body.get("operationKey"));
                        RemoteTaskResult res =
                                ledger.find(opKey).orElseGet(() -> RemoteTaskResult.notStarted(opKey));
                        writeJson(ex, 200, res);
                    } catch (Exception err) {
                        writeJson(ex, 500, Map.of("error", String.valueOf(err.getMessage())));
                    }
                });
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

    private static void writeJson(HttpExchange ex, int status, Object payload) throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(payload);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
