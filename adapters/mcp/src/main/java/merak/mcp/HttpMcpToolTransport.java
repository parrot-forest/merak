package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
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
 * Production Streamable HTTP JSON-RPC 2.0 {@link McpToolTransport} communicating with a remote MCP
 * server endpoint over HTTP/JSON with strict wall-time timeouts and optional custom headers (e.g.
 * host-retained Bearer auth tokens that never enter Merak checkpoints).
 */
public final class HttpMcpToolTransport implements McpToolTransport {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final URI endpoint;
    private final Map<String, String> headers;
    private final Duration requestTimeout;
    private final HttpClient httpClient;
    private final AtomicLong idSeq = new AtomicLong(1);

    public HttpMcpToolTransport(URI endpoint, Map<String, String> headers, Duration requestTimeout) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.headers = headers == null ? Map.of() : Map.copyOf(headers);
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(15) : requestTimeout;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<List<McpToolMetadata>> listTools() {
        return sendRpc("tools/list", Map.of())
                .thenApply(
                        result -> {
                            Object rawTools = result.get("tools");
                            if (!(rawTools instanceof List<?> list)) {
                                throw new IllegalStateException("Invalid HTTP MCP tools/list response");
                            }
                            List<McpToolMetadata> out = new ArrayList<>();
                            for (Object item : list) {
                                if (!(item instanceof Map<?, ?> map)) {
                                    throw new IllegalStateException("Invalid tool metadata in HTTP MCP tools/list");
                                }
                                String name = String.valueOf(map.get("name"));
                                String desc = map.get("description") == null ? "" : String.valueOf(map.get("description"));
                                Map<String, Object> schema =
                                        map.get("inputSchema") instanceof Map<?, ?> s
                                                ? (Map<String, Object>) s
                                                : Map.of();
                                out.add(new McpToolMetadata(name, desc, schema));
                            }
                            return List.copyOf(out);
                        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<Map<String, Object>> callTool(
            String toolName, Map<String, Object> arguments) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("name", Objects.requireNonNull(toolName, "toolName"));
        params.put("arguments", arguments == null ? Map.of() : arguments);
        return sendRpc("tools/call", params)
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

    @SuppressWarnings("unchecked")
    private CompletionStage<Map<String, Object>> sendRpc(String method, Map<String, Object> params) {
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("jsonrpc", "2.0");
            body.put("id", idSeq.getAndIncrement());
            body.put("method", method);
            body.put("params", params);
            byte[] json = MAPPER.writeValueAsBytes(body);
            HttpRequest.Builder rb =
                    HttpRequest.newBuilder(endpoint)
                            .timeout(requestTimeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(json));
            headers.forEach(rb::header);
            return httpClient
                    .sendAsync(rb.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
                    .thenApply(
                            resp -> {
                                if (resp.statusCode() != 200) {
                                    throw new IllegalStateException(
                                            "HTTP MCP server returned status "
                                                    + resp.statusCode()
                                                    + ": "
                                                    + resp.body());
                                }
                                Map<String, Object> parsed;
                                try {
                                    parsed = MAPPER.readValue(resp.body(), LinkedHashMap.class);
                                } catch (Exception err) {
                                    throw new CompletionException(
                                            new IllegalStateException("Malformed JSON-RPC from HTTP MCP server", err));
                                }
                                if (parsed.containsKey("error") && parsed.get("error") != null) {
                                    throw new IllegalStateException("HTTP MCP JSON-RPC error: " + parsed.get("error"));
                                }
                                if (!(parsed.get("result") instanceof Map<?, ?> resMap)) {
                                    throw new IllegalStateException("Missing result object in HTTP MCP response");
                                }
                                return (Map<String, Object>) resMap;
                            });
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }
}
