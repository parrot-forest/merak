package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production JSON-RPC 2.0 {@code stdio} {@link McpToolTransport} communicating with a real
 * external MCP server subprocess over newline-delimited JSON on stdin/stdout.
 *
 * <p>Supports concurrent request correlation by JSON-RPC {@code id}, strict per-call wall-time
 * timeout, fail-fast on subprocess exit or malformed JSON-RPC frames, and clean process teardown.
 */
public final class StdioMcpToolTransport implements McpToolTransport, AutoCloseable {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Process process;
    private final BufferedWriter stdin;
    private final Duration requestTimeout;
    private final AtomicLong idSeq = new AtomicLong(1);
    private final ConcurrentHashMap<Long, CompletableFuture<Map<String, Object>>> pending =
            new ConcurrentHashMap<>();
    private final Thread readerThread;
    private volatile boolean closed;

    public StdioMcpToolTransport(List<String> command, Duration requestTimeout) throws IOException {
        if (command == null || command.isEmpty()) {
            throw new IllegalArgumentException("MCP server command required");
        }
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(15) : requestTimeout;
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.redirectErrorStream(false);
        this.process = pb.start();
        this.stdin =
                new BufferedWriter(
                        new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
        // Drain stderr asynchronously so child stderr never blocks pipe buffers
        Thread errDrainer =
                new Thread(
                        () -> {
                            try (InputStream err = process.getErrorStream()) {
                                err.transferTo(OutputStream.nullOutputStream());
                            } catch (IOException ignored) {
                            }
                        },
                        "merak-mcp-stdio-stderr");
        errDrainer.setDaemon(true);
        errDrainer.start();

        this.readerThread = new Thread(this::readLoop, "merak-mcp-stdio-reader");
        this.readerThread.setDaemon(true);
        this.readerThread.start();
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletionStage<List<McpToolMetadata>> listTools() {
        return sendRpc("tools/list", Map.of())
                .thenApply(
                        result -> {
                            Object rawTools = result.get("tools");
                            if (!(rawTools instanceof List<?> list)) {
                                throw new IllegalStateException("Invalid MCP tools/list response: missing tools array");
                            }
                            List<McpToolMetadata> out = new ArrayList<>();
                            for (Object item : list) {
                                if (!(item instanceof Map<?, ?> map)) {
                                    throw new IllegalStateException("Invalid tool entry in MCP tools/list");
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
                                throw new IllegalStateException("MCP tool reported error: " + result);
                            }
                            if (result.get("structuredContent") instanceof Map<?, ?> structured) {
                                return (Map<String, Object>) structured;
                            }
                            return result;
                        });
    }

    private CompletionStage<Map<String, Object>> sendRpc(String method, Map<String, Object> params) {
        if (closed || !process.isAlive()) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("MCP stdio transport is closed or subprocess exited"));
        }
        long id = idSeq.getAndIncrement();
        CompletableFuture<Map<String, Object>> future = new CompletableFuture<>();
        pending.put(id, future);
        try {
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("jsonrpc", "2.0");
            req.put("id", id);
            req.put("method", method);
            req.put("params", params);
            String line = MAPPER.writeValueAsString(req);
            synchronized (stdin) {
                stdin.write(line);
                stdin.newLine();
                stdin.flush();
            }
        } catch (Exception err) {
            pending.remove(id);
            future.completeExceptionally(err);
            return future;
        }
        return future
                .orTimeout(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .whenComplete((ok, err) -> pending.remove(id));
    }

    @SuppressWarnings("unchecked")
    private void readLoop() {
        try (BufferedReader reader =
                new BufferedReader(
                        new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) continue;
                Map<String, Object> msg;
                try {
                    msg = MAPPER.readValue(line, LinkedHashMap.class);
                } catch (Exception malformed) {
                    failAllPending(new IllegalStateException("Malformed JSON-RPC frame from MCP server: " + line, malformed));
                    return;
                }
                Object idObj = msg.get("id");
                if (!(idObj instanceof Number n)) continue;
                CompletableFuture<Map<String, Object>> fut = pending.remove(n.longValue());
                if (fut == null) continue;
                if (msg.containsKey("error") && msg.get("error") != null) {
                    fut.completeExceptionally(
                            new IllegalStateException("MCP JSON-RPC error: " + msg.get("error")));
                } else if (msg.get("result") instanceof Map<?, ?> resMap) {
                    fut.complete((Map<String, Object>) resMap);
                } else {
                    fut.completeExceptionally(
                            new IllegalStateException("Invalid MCP JSON-RPC response: missing result object"));
                }
            }
            failAllPending(new IllegalStateException("MCP stdio server closed stdout unexpectedly"));
        } catch (Exception err) {
            failAllPending(err);
        }
    }

    private void failAllPending(Throwable err) {
        for (var entry : pending.entrySet()) {
            CompletableFuture<Map<String, Object>> f = pending.remove(entry.getKey());
            if (f != null) f.completeExceptionally(err);
        }
    }

    @Override
    public void close() {
        closed = true;
        try {
            stdin.close();
        } catch (IOException ignored) {
        }
        process.destroyForcibly();
        try {
            process.waitFor(2, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        failAllPending(new IllegalStateException("MCP stdio transport closed"));
    }
}
