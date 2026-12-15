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
 * selection, optional Bearer auth, real request timeouts, and strict fail-closed {@code UNKNOWN}
 * reconciliation semantics (never reports {@code NOT_STARTED} if ANY worker endpoint is
 * unreachable, returns non-200, or produces malformed JSON).
 */
public final class HttpRemoteTaskTransport implements RemoteTaskTransport {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Map<String, List<String>> poolEndpoints = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> rrCounters = new ConcurrentHashMap<>();
    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final String authToken;

    public HttpRemoteTaskTransport(Duration requestTimeout) {
        this(requestTimeout, null);
    }

    public HttpRemoteTaskTransport(Duration requestTimeout, String authToken) {
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(10) : requestTimeout;
        this.authToken = (authToken == null || authToken.isBlank()) ? null : authToken;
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
            HttpRequest.Builder reqBuilder =
                    HttpRequest.newBuilder(URI.create(target + "/dispatch"))
                            .timeout(requestTimeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json));
            if (authToken != null) {
                reqBuilder.header("Authorization", "Bearer " + authToken);
            }
            return httpClient
                    .sendAsync(reqBuilder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                    .thenApply(
                            resp -> {
                                if (resp.statusCode() >= 500 || resp.statusCode() == 401 || resp.statusCode() == 403) {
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
            return CompletableFuture.completedStage(
                    RemoteTaskResult.unknown(operationKey, "No HTTP endpoints configured for pool: " + workerPool));
        }
        byte[] json;
        try {
            json = MAPPER.writeValueAsBytes(Map.of("operationKey", operationKey));
        } catch (Exception err) {
            return CompletableFuture.completedStage(
                    RemoteTaskResult.unknown(operationKey, "Failed to encode reconcile request: " + err.getMessage()));
        }
        List<CompletableFuture<RemoteTaskResult>> queries = new ArrayList<>();
        for (String endpoint : endpoints) {
            HttpRequest.Builder reqBuilder =
                    HttpRequest.newBuilder(URI.create(endpoint + "/reconcile"))
                            .timeout(requestTimeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json));
            if (authToken != null) {
                reqBuilder.header("Authorization", "Bearer " + authToken);
            }
            queries.add(
                    httpClient
                            .sendAsync(reqBuilder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                            .thenApply(
                                    resp -> {
                                        if (resp.statusCode() != 200) {
                                            return RemoteTaskResult.unknown(
                                                    operationKey,
                                                    "Worker " + endpoint + " returned HTTP " + resp.statusCode());
                                        }
                                        try {
                                            return MAPPER.readValue(resp.body(), RemoteTaskResult.class);
                                        } catch (Exception err) {
                                            return RemoteTaskResult.unknown(
                                                    operationKey,
                                                    "Malformed reconcile response from " + endpoint);
                                        }
                                    })
                            .exceptionally(
                                    err ->
                                            RemoteTaskResult.unknown(
                                                    operationKey,
                                                    "Worker " + endpoint + " unreachable: " + err.getMessage())));
        }
        return CompletableFuture.allOf(queries.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            RemoteTaskResult inProgress = null;
                            RemoteTaskResult unknown = null;
                            for (var q : queries) {
                                RemoteTaskResult r = q.join();
                                if (r.getStatus() == RemoteTaskResult.Status.COMPLETED) return r;
                                if (r.getStatus() == RemoteTaskResult.Status.IN_PROGRESS) inProgress = r;
                                if (r.getStatus() == RemoteTaskResult.Status.UNKNOWN
                                        || r.getStatus() == RemoteTaskResult.Status.FAILED) {
                                    unknown = r;
                                }
                            }
                            if (inProgress != null) return inProgress;
                            if (unknown != null) return unknown;
                            return RemoteTaskResult.notStarted(operationKey);
                        });
    }
}
