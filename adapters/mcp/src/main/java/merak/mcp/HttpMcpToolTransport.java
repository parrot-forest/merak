package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production Streamable HTTP JSON-RPC 2.0 {@link McpToolTransport} compliant with the official MCP
 * 2025-03-26 Streamable HTTP specification:
 * <ul>
 *   <li>Mandatory {@code initialize} -> {@code notifications/initialized} lifecycle handshake</li>
 *   <li>{@code Accept: application/json, text/event-stream}, {@code MCP-Protocol-Version}, and
 *       sticky {@code Mcp-Session-Id} session header propagation</li>
 *   <li>Parses both {@code application/json} and {@code text/event-stream} (SSE) responses plus
 *       HTTP {@code 202 Accepted} notifications</li>
 *   <li>{@code tools/list} {@code nextCursor} pagination and bounded response body enforcement</li>
 * </ul>
 */
public final class HttpMcpToolTransport implements McpToolTransport, AutoCloseable {
    public static final String MCP_PROTOCOL_VERSION = "2025-03-26";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
    private static final int MAX_LIST_PAGES = 64;

    private final URI endpoint;
    private final Map<String, String> headers;
    private final Duration requestTimeout;
    private final HttpClient httpClient;
    private final java.util.concurrent.ExecutorService httpExecutor;
    private final AtomicLong idSeq = new AtomicLong(1);
    private final Object initLock = new Object();
    private volatile CompletableFuture<Void> initFuture;
    private volatile String sessionId;
    private volatile String negotiatedProtocolVersion = MCP_PROTOCOL_VERSION;

    public HttpMcpToolTransport(URI endpoint, Map<String, String> headers, Duration requestTimeout) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.headers = headers == null ? Map.of() : Map.copyOf(headers);
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(15) : requestTimeout;
        this.httpExecutor =
                java.util.concurrent.Executors.newCachedThreadPool(
                        r -> {
                            Thread t = new Thread(r, "merak-mcp-http");
                            t.setDaemon(true);
                            return t;
                        });
        this.httpClient =
                HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(5))
                        .executor(this.httpExecutor)
                        .build();
    }

    public String sessionId() {
        return sessionId;
    }

    public String negotiatedProtocolVersion() {
        return negotiatedProtocolVersion;
    }

    private CompletionStage<Void> ensureInitialized() {
        CompletableFuture<Void> existing = initFuture;
        if (existing != null) {
            return existing;
        }
        synchronized (initLock) {
            if (initFuture != null) {
                return initFuture;
            }
            Map<String, Object> initParams = new LinkedHashMap<>();
            initParams.put("protocolVersion", MCP_PROTOCOL_VERSION);
            initParams.put("capabilities", Map.of());
            initParams.put("clientInfo", Map.of("name", "merak-mcp-client", "version", "2.0.0"));
            CompletableFuture<Void> fut =
                    sendRpc("initialize", initParams)
                            .thenCompose(
                                    result -> {
                                        if (result.get("protocolVersion") instanceof String pv
                                                && !pv.isBlank()) {
                                            negotiatedProtocolVersion = pv;
                                        }
                                        return sendNotification("notifications/initialized", Map.of());
                                    })
                            .toCompletableFuture();
            fut.whenComplete(
                    (ok, err) -> {
                        if (err != null) {
                            synchronized (initLock) {
                                if (initFuture == fut) {
                                    initFuture = null;
                                }
                            }
                        }
                    });
            initFuture = fut;
            return fut;
        }
    }

    @Override
    public CompletionStage<List<McpToolMetadata>> listTools() {
        return ensureInitialized()
                .thenCompose(ignored -> listToolsPage(null, new ArrayList<>(), new HashSet<>(), 0));
    }

    @SuppressWarnings("unchecked")
    private CompletionStage<List<McpToolMetadata>> listToolsPage(
            String cursor,
            List<McpToolMetadata> acc,
            Set<String> seenCursors,
            int pageCount) {
        if (pageCount >= MAX_LIST_PAGES) {
            return CompletableFuture.failedStage(
                    new IllegalStateException(
                            "HTTP MCP tools/list pagination exceeded max pages (" + MAX_LIST_PAGES + ")"));
        }
        Map<String, Object> params = cursor == null ? Map.of() : Map.of("cursor", cursor);
        return sendRpc("tools/list", params)
                .thenCompose(
                        result -> {
                            Object rawTools = result.get("tools");
                            if (!(rawTools instanceof List<?> list)) {
                                return CompletableFuture.failedStage(
                                        new IllegalStateException("Invalid HTTP MCP tools/list response"));
                            }
                            for (Object item : list) {
                                if (!(item instanceof Map<?, ?> map)) {
                                    return CompletableFuture.failedStage(
                                            new IllegalStateException(
                                                    "Invalid tool metadata in HTTP MCP tools/list"));
                                }
                                String name = String.valueOf(map.get("name"));
                                String desc =
                                        map.get("description") == null
                                                ? ""
                                                : String.valueOf(map.get("description"));
                                Map<String, Object> schema =
                                        map.get("inputSchema") instanceof Map<?, ?> s
                                                ? (Map<String, Object>) s
                                                : Map.of();
                                acc.add(new McpToolMetadata(name, desc, schema));
                            }
                            Object nextCursorObj = result.get("nextCursor");
                            if (nextCursorObj instanceof String nextCursor && !nextCursor.isBlank()) {
                                if (!seenCursors.add(nextCursor)) {
                                    return CompletableFuture.failedStage(
                                            new IllegalStateException(
                                                    "Cyclic HTTP MCP tools/list nextCursor detected: "
                                                            + nextCursor));
                                }
                                return listToolsPage(nextCursor, acc, seenCursors, pageCount + 1);
                            }
                            return CompletableFuture.completedStage(List.copyOf(acc));
                        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<Map<String, Object>> callTool(
            String toolName, Map<String, Object> arguments) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("name", Objects.requireNonNull(toolName, "toolName"));
        params.put("arguments", arguments == null ? Map.of() : arguments);
        return ensureInitialized()
                .thenCompose(ignored -> sendRpc("tools/call", params))
                .thenApply(
                        result -> {
                            if (Boolean.TRUE.equals(result.get("isError"))) {
                                throw new IllegalStateException("HTTP MCP tool reported error: " + result);
                            }
                            if (result.get("structuredContent") instanceof Map<?, ?> structured) {
                                return (Map<String, Object>) structured;
                            }
                            return result;
                        });
    }

    private CompletionStage<Void> sendNotification(String method, Map<String, Object> params) {
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("jsonrpc", "2.0");
            body.put("method", method);
            if (params != null && !params.isEmpty()) {
                body.put("params", params);
            }
            HttpRequest req = buildRequest(MAPPER.writeValueAsBytes(body));
            return httpClient
                    .sendAsync(req, HttpResponse.BodyHandlers.ofInputStream())
                    .thenApply(
                            resp -> {
                                captureSessionHeader(resp);
                                String text = readBoundedBody(resp.body());
                                int status = resp.statusCode();
                                if (status != 200 && status != 202 && status != 204) {
                                    throw new IllegalStateException(
                                            "HTTP MCP notification failed with status "
                                                    + status
                                                    + ": "
                                                    + text);
                                }
                                return null;
                            });
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }

    @SuppressWarnings("unchecked")
    private CompletionStage<Map<String, Object>> sendRpc(String method, Map<String, Object> params) {
        try {
            long id = idSeq.getAndIncrement();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("jsonrpc", "2.0");
            body.put("id", id);
            body.put("method", method);
            body.put("params", params);
            HttpRequest req = buildRequest(MAPPER.writeValueAsBytes(body));
            return httpClient
                    .sendAsync(req, HttpResponse.BodyHandlers.ofInputStream())
                    .thenApply(
                            resp -> {
                                captureSessionHeader(resp);
                                String responseText = readBoundedBody(resp.body());
                                if (resp.statusCode() != 200) {
                                    throw new IllegalStateException(
                                            "HTTP MCP server returned status "
                                                    + resp.statusCode()
                                                    + ": "
                                                    + responseText);
                                }
                                String contentType =
                                        resp.headers()
                                                .firstValue("Content-Type")
                                                .orElse("application/json")
                                                .toLowerCase(Locale.ROOT);
                                Map<String, Object> parsed =
                                        contentType.contains("text/event-stream")
                                                ? parseSseResponse(responseText, id)
                                                : parseJsonResponse(responseText);
                                if (parsed.containsKey("error") && parsed.get("error") != null) {
                                    throw new IllegalStateException(
                                            "HTTP MCP JSON-RPC error: " + parsed.get("error"));
                                }
                                if (!(parsed.get("result") instanceof Map<?, ?> resMap)) {
                                    throw new IllegalStateException(
                                            "Missing result object in HTTP MCP response");
                                }
                                return (Map<String, Object>) resMap;
                            });
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }

    private HttpRequest buildRequest(byte[] json) {
        HttpRequest.Builder rb =
                HttpRequest.newBuilder(endpoint)
                        .timeout(requestTimeout)
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json, text/event-stream")
                        .header("MCP-Protocol-Version", negotiatedProtocolVersion)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(json));
        String sid = sessionId;
        if (sid != null && !sid.isBlank()) {
            rb.header("Mcp-Session-Id", sid);
        }
        headers.forEach(rb::header);
        return rb.build();
    }

    private void captureSessionHeader(HttpResponse<?> resp) {
        resp.headers()
                .firstValue("Mcp-Session-Id")
                .filter(s -> !s.isBlank())
                .ifPresent(s -> sessionId = s);
    }

    private static String readBoundedBody(InputStream in) {
        try (InputStream stream = in) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            int total = 0;
            while ((n = stream.read(buf)) >= 0) {
                total += n;
                if (total > MAX_RESPONSE_BYTES) {
                    throw new IllegalStateException(
                            "HTTP MCP response exceeded max bytes (" + MAX_RESPONSE_BYTES + ")");
                }
                out.write(buf, 0, n);
            }
            return out.toString(StandardCharsets.UTF_8);
        } catch (IOException err) {
            throw new CompletionException(
                    new IllegalStateException("Failed reading HTTP MCP response body", err));
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseJsonResponse(String body) {
        try {
            return MAPPER.readValue(body, LinkedHashMap.class);
        } catch (Exception err) {
            throw new CompletionException(
                    new IllegalStateException("Malformed JSON-RPC from HTTP MCP server", err));
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseSseResponse(String sseBody, long expectedId) {
        String expectedIdStr = String.valueOf(expectedId);
        List<String> eventDataLines = new ArrayList<>();
        Map<String, Object> fallbackResponse = null;
        String[] lines = sseBody.split("\\r?\\n", -1);
        for (int i = 0; i <= lines.length; i++) {
            String line = i < lines.length ? lines[i] : "";
            if (line.isEmpty()) {
                if (!eventDataLines.isEmpty()) {
                    String payload = String.join("\n", eventDataLines).trim();
                    eventDataLines.clear();
                    if (!payload.isEmpty() && payload.startsWith("{")) {
                        Map<String, Object> candidate = parseJsonResponse(payload);
                        if (!candidate.containsKey("method")) {
                            Object idObj = candidate.get("id");
                            if (idObj != null
                                    && expectedIdStr.equals(
                                            idObj instanceof Number n
                                                    ? String.valueOf(n.longValue())
                                                    : String.valueOf(idObj))) {
                                return candidate;
                            }
                            if (candidate.containsKey("result") || candidate.containsKey("error")) {
                                fallbackResponse = candidate;
                            }
                        }
                    }
                }
                continue;
            }
            if (line.startsWith("data:")) {
                String data = line.substring(5);
                if (data.startsWith(" ")) data = data.substring(1);
                eventDataLines.add(data);
            }
        }
        if (fallbackResponse != null) {
            return fallbackResponse;
        }
        throw new IllegalStateException(
                "HTTP MCP SSE stream did not contain a JSON-RPC response for id=" + expectedId);
    }

    @Override
    public void close() {
        httpExecutor.shutdown();
    }
}
