package merak.cluster.parrot;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;

/**
 * Real networked TCP/HTTP {@link RemoteTaskTransport} client dispatching {@link RemoteTaskEnvelope}
 * payloads to remote {@link HttpRemoteWorkerServer} pools over HTTP/JSON with round-robin endpoint
 * selection, real request timeouts, and cross-worker reconciliation.
 */
public final class HttpRemoteTaskTransport implements RemoteTaskTransport {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Map<String, List<String>> poolEndpoints = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> rrCounters = new ConcurrentHashMap<>();
    private final HttpClient httpClient;
    private final Duration requestTimeout;

    public HttpRemoteTaskTransport(Duration requestTimeout) {
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(10) : requestTimeout;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    public HttpRemoteTaskTransport registerEndpoint(String poolName, String baseUrl) {
        Objects.requireNonNull(poolName, "poolName");
        Objects.requireNonNull(baseUrl, "baseUrl");
        String normalized = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        poolEndpoints.computeIfAbsent(poolName, k -> new CopyOnWriteArrayList<>()).add(normalized);
        return this;
    }

    @Override
    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
        List<String> endpoints = poolEndpoints.get(envelope.getWorkerPool());
        if (endpoints == null || endpoints.isEmpty()) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("No HTTP worker endpoints registered for pool: " + envelope.getWorkerPool()));
        }
        AtomicInteger counter =
                rrCounters.computeIfAbsent(envelope.getWorkerPool(), k -> new AtomicInteger(0));
        String target = endpoints.get(Math.floorMod(counter.getAndIncrement(), endpoints.size()));
        try {
            byte[] json = MAPPER.writeValueAsBytes(envelope);
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(target + "/dispatch"))
                            .timeout(requestTimeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                            .build();
            return httpClient
                    .sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                    .thenApply(
                            resp -> {
                                if (resp.statusCode() >= 500) {
                                    throw new IllegalStateException(
                                            "Remote HTTP worker error " + resp.statusCode() + ": " + resp.body());
                                }
                                try {
                                    return MAPPER.readValue(resp.body(), RemoteTaskResult.class);
                                } catch (Exception err) {
                                    throw new CompletionException(err);
                                }
                            });
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }

    @Override
    public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
        List<String> endpoints = poolEndpoints.get(workerPool);
        if (endpoints == null || endpoints.isEmpty()) {
            return CompletableFuture.completedStage(RemoteTaskResult.notStarted(operationKey));
        }
        byte[] json;
        try {
            json = MAPPER.writeValueAsBytes(Map.of("operationKey", operationKey));
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
        List<CompletableFuture<RemoteTaskResult>> queries = new ArrayList<>();
        for (String endpoint : endpoints) {
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(endpoint + "/reconcile"))
                            .timeout(requestTimeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json))
                            .build();
            queries.add(
                    httpClient
                            .sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                            .thenApply(
                                    resp -> {
                                        if (resp.statusCode() != 200) {
                                            return RemoteTaskResult.notStarted(operationKey);
                                        }
                                        try {
                                            return MAPPER.readValue(resp.body(), RemoteTaskResult.class);
                                        } catch (Exception err) {
                                            return RemoteTaskResult.notStarted(operationKey);
                                        }
                                    })
                            .exceptionally(err -> RemoteTaskResult.notStarted(operationKey)));
        }
        return CompletableFuture.allOf(queries.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            RemoteTaskResult inProgress = null;
                            for (var q : queries) {
                                RemoteTaskResult r = q.join();
                                if (r.getStatus() == RemoteTaskResult.Status.COMPLETED) return r;
                                if (r.getStatus() == RemoteTaskResult.Status.IN_PROGRESS) inProgress = r;
                            }
                            return inProgress != null ? inProgress : RemoteTaskResult.notStarted(operationKey);
                        });
    }
}
