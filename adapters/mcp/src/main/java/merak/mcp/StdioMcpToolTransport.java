package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production JSON-RPC 2.0 {@code stdio} {@link McpToolTransport} compliant with the official MCP
 * specification ({@code initialize} -> {@code notifications/initialized} lifecycle handshake,
 * {@code tools/list} {@code nextCursor} pagination, bounded stdout frame &amp; stderr diagnostic
 * ring buffer, server-request isolation, and full subprocess-tree teardown).
 */
public final class StdioMcpToolTransport implements McpToolTransport, AutoCloseable {
    public static final String MCP_PROTOCOL_VERSION = "2025-03-26";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_FRAME_BYTES = 4 * 1024 * 1024;
    private static final int MAX_STDERR_BYTES = 64 * 1024;
    private static final int MAX_LIST_PAGES = 64;
    private static final Set<String> ALLOWED_ENV_KEYS =
            Set.of("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TMP", "TEMP", "USER", "LOGNAME");

    private final Process process;
    private final BufferedWriter stdin;
    private final Duration requestTimeout;
    private final AtomicLong idSeq = new AtomicLong(1);
    private final ConcurrentHashMap<String, CompletableFuture<Map<String, Object>>> pending =
            new ConcurrentHashMap<>();
    private final Thread readerThread;
    private final Object initLock = new Object();
    private final Object stderrLock = new Object();
    private final ByteArrayOutputStream stderrRing = new ByteArrayOutputStream();
    private volatile CompletableFuture<Void> initFuture;
    private volatile String negotiatedProtocolVersion = MCP_PROTOCOL_VERSION;
    private volatile boolean closed;

    public StdioMcpToolTransport(List<String> command, Duration requestTimeout) throws IOException {
        this(command, requestTimeout, Map.of());
    }

    public StdioMcpToolTransport(
            List<String> command, Duration requestTimeout, Map<String, String> extraEnv)
            throws IOException {
        if (command == null || command.isEmpty()) {
            throw new IllegalArgumentException("MCP server command required");
        }
        this.requestTimeout = requestTimeout == null ? Duration.ofSeconds(15) : requestTimeout;
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.redirectErrorStream(false);
        Map<String, String> inherited = new LinkedHashMap<>(pb.environment());
        pb.environment().clear();
        for (String key : ALLOWED_ENV_KEYS) {
            if (inherited.containsKey(key)) {
                pb.environment().put(key, inherited.get(key));
            }
        }
        if (extraEnv != null) {
            pb.environment().putAll(extraEnv);
        }
        this.process = pb.start();
        this.stdin =
                new BufferedWriter(
                        new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));
        Thread errDrainer =
                new Thread(
                        () -> {
                            try (InputStream err = process.getErrorStream()) {
                                byte[] buf = new byte[1024];
                                int n;
                                while ((n = err.read(buf)) >= 0) {
                                    recordStderr(buf, n);
                                }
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

    public String negotiatedProtocolVersion() {
        return negotiatedProtocolVersion;
    }

    public String stderrSnippet() {
        synchronized (stderrLock) {
            return stderrRing.toString(StandardCharsets.UTF_8);
        }
    }

    private void recordStderr(byte[] buf, int len) {
        if (len <= 0) return;
        synchronized (stderrLock) {
            if (stderrRing.size() + len > MAX_STDERR_BYTES) {
                byte[] existing = stderrRing.toByteArray();
                int keep = Math.max(0, MAX_STDERR_BYTES - len);
                stderrRing.reset();
                if (keep > 0 && existing.length > 0) {
                    int start = Math.max(0, existing.length - keep);
                    stderrRing.write(existing, start, existing.length - start);
                }
            }
            int writeLen = Math.min(len, MAX_STDERR_BYTES);
            stderrRing.write(buf, len - writeLen, writeLen);
        }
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
                            "MCP tools/list pagination exceeded max pages (" + MAX_LIST_PAGES + ")"));
        }
        Map<String, Object> params = cursor == null ? Map.of() : Map.of("cursor", cursor);
        return sendRpc("tools/list", params)
                .thenCompose(
                        result -> {
                            Object rawTools = result.get("tools");
                            if (!(rawTools instanceof List<?> list)) {
                                return CompletableFuture.failedStage(
                                        new IllegalStateException(
                                                "Invalid MCP tools/list response: missing tools array"));
                            }
                            for (Object item : list) {
                                if (!(item instanceof Map<?, ?> map)) {
                                    return CompletableFuture.failedStage(
                                            new IllegalStateException(
                                                    "Invalid tool entry in MCP tools/list"));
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
                                                    "Cyclic MCP tools/list nextCursor detected: "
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
                                throw new IllegalStateException("MCP tool reported error: " + result);
                            }
                            if (result.get("structuredContent") instanceof Map<?, ?> structured) {
                                return (Map<String, Object>) structured;
                            }
                            return result;
                        });
    }

    private CompletionStage<Void> sendNotification(String method, Map<String, Object> params) {
        if (closed || !process.isAlive()) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("MCP stdio transport is closed or subprocess exited"));
        }
        try {
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("jsonrpc", "2.0");
            req.put("method", method);
            if (params != null && !params.isEmpty()) {
                req.put("params", params);
            }
            writeLine(MAPPER.writeValueAsString(req));
            return CompletableFuture.completedStage(null);
        } catch (Exception err) {
            return CompletableFuture.failedStage(err);
        }
    }

    private CompletionStage<Map<String, Object>> sendRpc(String method, Map<String, Object> params) {
        if (closed || !process.isAlive()) {
            return CompletableFuture.failedStage(
                    new IllegalStateException(
                            "MCP stdio transport is closed or subprocess exited"
                                    + formatStderrDetail()));
        }
        long id = idSeq.getAndIncrement();
        String idKey = String.valueOf(id);
        CompletableFuture<Map<String, Object>> future = new CompletableFuture<>();
        pending.put(idKey, future);
        try {
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("jsonrpc", "2.0");
            req.put("id", id);
            req.put("method", method);
            req.put("params", params);
            writeLine(MAPPER.writeValueAsString(req));
        } catch (Exception err) {
            pending.remove(idKey);
            future.completeExceptionally(err);
            return future;
        }
        return future
                .orTimeout(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .whenComplete((ok, err) -> pending.remove(idKey));
    }

    private void writeLine(String line) throws IOException {
        synchronized (stdin) {
            stdin.write(line);
            stdin.newLine();
            stdin.flush();
        }
    }

    private String readBoundedLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(256);
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                byte[] bytes = buf.toByteArray();
                int len = bytes.length;
                if (len > 0 && bytes[len - 1] == '\r') len--;
                return new String(bytes, 0, len, StandardCharsets.UTF_8);
            }
            if (buf.size() >= MAX_FRAME_BYTES) {
                throw new IOException(
                        "MCP stdio JSON-RPC frame exceeded max bytes (" + MAX_FRAME_BYTES + ")");
            }
            buf.write(b);
        }
        if (buf.size() == 0) {
            return null;
        }
        return buf.toString(StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private void readLoop() {
        try (InputStream stdout = new BufferedInputStream(process.getInputStream())) {
            String line;
            while ((line = readBoundedLine(stdout)) != null) {
                if (line.isBlank()) continue;
                Map<String, Object> msg;
                try {
                    msg = MAPPER.readValue(line, LinkedHashMap.class);
                } catch (Exception malformed) {
                    failAllPending(
                            new IllegalStateException(
                                    "Malformed JSON-RPC frame from MCP server: " + line, malformed));
                    return;
                }
                Object idObj = msg.get("id");
                // Distinguish server-initiated JSON-RPC requests/notifications from client responses.
                if (msg.containsKey("method")) {
                    if (idObj != null) {
                        sendMethodNotFound(idObj, String.valueOf(msg.get("method")));
                    }
                    continue;
                }
                if (idObj == null) continue;
                String idKey =
                        idObj instanceof Number n ? String.valueOf(n.longValue()) : String.valueOf(idObj);
                CompletableFuture<Map<String, Object>> fut = pending.remove(idKey);
                if (fut == null) continue;
                if (msg.containsKey("error") && msg.get("error") != null) {
                    fut.completeExceptionally(
                            new IllegalStateException("MCP JSON-RPC error: " + msg.get("error")));
                } else if (msg.get("result") instanceof Map<?, ?> resMap) {
                    fut.complete((Map<String, Object>) resMap);
                } else {
                    fut.completeExceptionally(
                            new IllegalStateException(
                                    "Invalid MCP JSON-RPC response: missing result object"));
                }
            }
            failAllPending(
                    new IllegalStateException(
                            "MCP stdio server closed stdout unexpectedly" + formatStderrDetail()));
        } catch (Exception err) {
            failAllPending(err);
        }
    }

    private void sendMethodNotFound(Object idObj, String method) {
        try {
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("jsonrpc", "2.0");
            resp.put("id", idObj);
            resp.put("error", Map.of("code", -32601, "message", "Client does not support method: " + method));
            writeLine(MAPPER.writeValueAsString(resp));
        } catch (Exception ignored) {
        }
    }

    private String formatStderrDetail() {
        String s = stderrSnippet().trim();
        return s.isEmpty() ? "" : " [stderr: " + s + "]";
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
        try {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
        } catch (Throwable ignored) {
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
