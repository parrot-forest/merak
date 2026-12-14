package merak.cluster.parrot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;
import merak.graph.TaskReference;

/**
 * Real networked TCP/HTTP remote worker server exposing {@code POST /dispatch}, {@code POST
 * /reconcile}, and {@code GET /health} over JSON, backed by an optional persistent {@link
 * OperationLedger} (such as {@link JdbcOperationLedger}) so {@code Effect.WRITE} reconciliation
 * survives full worker process restarts.
 */
public final class HttpRemoteWorkerServer implements AutoCloseable {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String workerId;
    private final String poolName;
    private final Map<TaskReference, ParrotRemoteWorkerPool.RemoteTaskHandler> handlers =
            new ConcurrentHashMap<>();
    private final OperationLedger ledger;
    private final HttpServer server;
    private final ExecutorService executor;
    private final AtomicBoolean healthy = new AtomicBoolean(true);
    private final String endpoint;

    public HttpRemoteWorkerServer(
            String workerId, String poolName, int bindPort, OperationLedger ledger, int threads)
            throws IOException {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.poolName = Objects.requireNonNull(poolName, "poolName");
        this.ledger = ledger != null ? ledger : inMemoryLedger();
        AtomicInteger seq = new AtomicInteger(1);
        this.executor =
                Executors.newFixedThreadPool(
                        Math.max(2, threads),
                        r -> {
                            Thread t = new Thread(r, "merak-http-worker-" + workerId + "-" + seq.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        });
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", bindPort), 0);
        this.server.setExecutor(executor);
        this.endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        registerRoutes();
        this.server.start();
    }

    public HttpRemoteWorkerServer register(
            TaskReference ref, ParrotRemoteWorkerPool.RemoteTaskHandler handler) {
        handlers.put(Objects.requireNonNull(ref), Objects.requireNonNull(handler));
        return this;
    }

    public String workerId() {
        return workerId;
    }

    public String poolName() {
        return poolName;
    }

    public String endpoint() {
        return endpoint;
    }

    public void setHealthy(boolean up) {
        healthy.set(up);
    }

    public boolean isHealthy() {
        return healthy.get();
    }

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
                    if (!healthy.get()) {
                        writeJson(ex, 503, Map.of("error", "Worker unhealthy: " + workerId));
                        return;
                    }
                    try {
                        RemoteTaskEnvelope env = MAPPER.readValue(ex.getRequestBody(), RemoteTaskEnvelope.class);
                        Optional<RemoteTaskResult> existing = ledger.find(env.getOperationKey());
                        if (existing.isPresent()
                                && existing.get().getStatus() == RemoteTaskResult.Status.COMPLETED) {
                            writeJson(ex, 200, existing.get());
                            return;
                        }
                        ParrotRemoteWorkerPool.RemoteTaskHandler handler = handlers.get(env.taskReference());
                        if (handler == null) {
                            writeJson(
                                    ex,
                                    200,
                                    RemoteTaskResult.failed(
                                            env.getOperationKey(),
                                            workerId,
                                            "Unknown task on worker: " + env.taskReference()));
                            return;
                        }
                        ledger.recordInProgress(env.getOperationKey(), workerId);
                        Map<String, Object> out = handler.execute(env);
                        Map<String, Object> safeOut = out == null ? Map.of() : out;
                        ledger.recordCompleted(env.getOperationKey(), workerId, safeOut);
                        writeJson(ex, 200, RemoteTaskResult.completed(env.getOperationKey(), workerId, safeOut));
                    } catch (Exception err) {
                        writeJson(
                                ex,
                                500,
                                RemoteTaskResult.failed("unknown", workerId, String.valueOf(err.getMessage())));
                    }
                });

        server.createContext(
                "/reconcile",
                ex -> {
                    try {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> body = MAPPER.readValue(ex.getRequestBody(), LinkedHashMap.class);
                        String opKey = String.valueOf(body.get("operationKey"));
                        RemoteTaskResult res =
                                ledger.find(opKey).orElseGet(() -> RemoteTaskResult.notStarted(opKey));
                        writeJson(ex, 200, res);
                    } catch (Exception err) {
                        writeJson(ex, 500, Map.of("error", String.valueOf(err.getMessage())));
                    }
                });
    }

    private static void writeJson(HttpExchange ex, int status, Object payload) throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(payload);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    private static OperationLedger inMemoryLedger() {
        Map<String, RemoteTaskResult> mem = new ConcurrentHashMap<>();
        return new OperationLedger() {
            @Override
            public Optional<RemoteTaskResult> find(String operationKey) {
                return Optional.ofNullable(mem.get(operationKey));
            }

            @Override
            public void recordInProgress(String operationKey, String workerId) {
                mem.putIfAbsent(
                        operationKey,
                        new RemoteTaskResult(
                                operationKey, RemoteTaskResult.Status.IN_PROGRESS, workerId, Map.of(), ""));
            }

            @Override
            public void recordCompleted(
                    String operationKey, String workerId, Map<String, Object> output) {
                mem.put(operationKey, RemoteTaskResult.completed(operationKey, workerId, output));
            }
        };
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
