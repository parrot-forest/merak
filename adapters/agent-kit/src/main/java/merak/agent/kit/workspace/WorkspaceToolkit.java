package merak.agent.kit.workspace;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import merak.agent.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Registers versioned Pi / Claude-Code-grade Workspace tools into a Merak {@link ToolRegistry}
 * while preserving Merak's declared {@link TaskDescriptor.Effect}, {@link TaskDescriptor.Recovery},
 * scope authorization, ReDoS protection, symlink/FIFO rejection, and SHA-256 reconciliation
 * contracts:
 *
 * <ul>
 *   <li>{@code fs.read@1} ({@code READ_ONLY / REPLAY_SAFE})</li>
 *   <li>{@code fs.glob@1} ({@code READ_ONLY / REPLAY_SAFE})</li>
 *   <li>{@code fs.grep@1} ({@code READ_ONLY / REPLAY_SAFE})</li>
 *   <li>{@code fs.write@1} ({@code WRITE / RECONCILE} with operationKey SHA-256 ledger)</li>
 *   <li>{@code fs.edit@1} ({@code WRITE / RECONCILE} exact search/replace + SHA-256 ledger)</li>
 *   <li>{@code shell.bash@1} ({@code WRITE / NONE}, configurable approval &amp; sandbox)</li>
 * </ul>
 */
public final class WorkspaceToolkit {
    public static final TaskReference FS_READ = new TaskReference("fs.read", "1");
    public static final TaskReference FS_GLOB = new TaskReference("fs.glob", "1");
    public static final TaskReference FS_GREP = new TaskReference("fs.grep", "1");
    public static final TaskReference FS_WRITE = new TaskReference("fs.write", "1");
    public static final TaskReference FS_EDIT = new TaskReference("fs.edit", "1");
    public static final TaskReference SHELL_BASH = new TaskReference("shell.bash", "1");

    public static final Set<TaskReference> ALL_TOOLS =
            Set.of(FS_READ, FS_GLOB, FS_GREP, FS_WRITE, FS_EDIT, SHELL_BASH);
    public static final Set<String> ALL_SCOPES = Set.of("fs.read", "fs.write", "shell.exec");

    private static final int MAX_REGEX_LENGTH = 1024;
    private static final int MAX_GREP_LINE_CHARS = 16_384;
    private static final int MAX_REGEX_STEPS_PER_LINE = 250_000;
    private static final long MAX_GREP_NANOS = Duration.ofSeconds(5).toNanos();

    private static final ObjectMapper LEDGER_MAPPER = new ObjectMapper();

    /**
     * Reconciliation store backing {@code fs.write@1} and {@code fs.edit@1} idempotency across
     * retries and restarts.
     */
    public interface WriteReconcileStore {
        Optional<Values> get(String operationKey);

        void put(String operationKey, Values result) throws IOException;

        static WriteReconcileStore inMemory() {
            ConcurrentHashMap<String, Values> map = new ConcurrentHashMap<>();
            return new WriteReconcileStore() {
                @Override
                public Optional<Values> get(String operationKey) {
                    return operationKey == null ? Optional.empty() : Optional.ofNullable(map.get(operationKey));
                }

                @Override
                public void put(String operationKey, Values result) {
                    if (operationKey != null && result != null) {
                        map.put(operationKey, result);
                    }
                }
            };
        }

        /**
         * Durable JSONL-backed reconciliation store using {@link FileLock} + {@code fsync} and
         * torn-tail recovery so {@code fs.write@1}/{@code fs.edit@1} reconcile survives process
         * restarts.
         */
        static WriteReconcileStore fileBacked(Path ledgerFile) throws IOException {
            Objects.requireNonNull(ledgerFile, "ledgerFile");
            ConcurrentHashMap<String, Values> cache = new ConcurrentHashMap<>();
            if (Files.exists(ledgerFile)) {
                List<String> lines = Files.readAllLines(ledgerFile, StandardCharsets.UTF_8);
                int lastNonBlank = -1;
                for (int i = lines.size() - 1; i >= 0; i--) {
                    if (!lines.get(i).isBlank()) {
                        lastNonBlank = i;
                        break;
                    }
                }
                for (int i = 0; i < lines.size(); i++) {
                    String line = lines.get(i);
                    if (line.isBlank()) continue;
                    try {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> row = LEDGER_MAPPER.readValue(line, LinkedHashMap.class);
                        String key = (String) row.get("operationKey");
                        @SuppressWarnings("unchecked")
                        Map<String, Object> val = (Map<String, Object>) row.get("result");
                        if (key != null && val != null) {
                            cache.put(key, Values.copyOf(val));
                        }
                    } catch (Exception err) {
                        if (i == lastNonBlank) break;
                        throw new IOException("Corrupted workspace reconcile ledger at line " + (i + 1), err);
                    }
                }
            }
            Object lock = new Object();
            return new WriteReconcileStore() {
                @Override
                public Optional<Values> get(String operationKey) {
                    return operationKey == null ? Optional.empty() : Optional.ofNullable(cache.get(operationKey));
                }

                @Override
                public void put(String operationKey, Values result) throws IOException {
                    if (operationKey == null || result == null) return;
                    synchronized (lock) {
                        if (ledgerFile.getParent() != null) {
                            Files.createDirectories(ledgerFile.getParent());
                        }
                        Map<String, Object> row = new LinkedHashMap<>();
                        row.put("operationKey", operationKey);
                        row.put("result", result.asMap());
                        byte[] bytes =
                                (LEDGER_MAPPER.writeValueAsString(row) + "\n")
                                        .getBytes(StandardCharsets.UTF_8);
                        try (FileChannel ch =
                                FileChannel.open(
                                        ledgerFile,
                                        StandardOpenOption.CREATE,
                                        StandardOpenOption.WRITE,
                                        StandardOpenOption.APPEND)) {
                            try (FileLock ignored = ch.lock()) {
                                ByteBuffer buf = ByteBuffer.wrap(bytes);
                                while (buf.hasRemaining()) {
                                    ch.write(buf);
                                }
                                ch.force(true);
                            }
                        }
                        cache.put(operationKey, result);
                    }
                }
            };
        }
    }

    private WorkspaceToolkit() {}

    public static void registerAll(
            ToolRegistry registry, WorkspaceSandbox sandbox, WorkspacePolicy policy) {
        registerAll(registry, sandbox, policy, WriteReconcileStore.inMemory());
    }

    public static void registerAll(
            ToolRegistry registry,
            WorkspaceSandbox sandbox,
            WorkspacePolicy policy,
            WriteReconcileStore writeReconcileStore) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(sandbox, "sandbox");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(writeReconcileStore, "writeReconcileStore");

        // 1. fs.read@1 (single-read, NOFOLLOW_LINKS regular-file check)
        registry.register(
                new ToolDescriptor(
                        FS_READ,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(10),
                        "workspace",
                        8,
                        0L,
                        Set.of("fs.read"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String path = call.arguments().require("path", String.class);
                    int startLine = intArg(call.arguments(), "startLine", 1);
                    int endLine = intArg(call.arguments(), "endLine", Integer.MAX_VALUE);
                    Path target = sandbox.resolveJailed(path);
                    BasicFileAttributes attrs =
                            Files.readAttributes(target, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    if (!attrs.isRegularFile()) {
                        throw new IllegalArgumentException("Not a regular file: " + path);
                    }
                    long size = attrs.size();
                    if (size > policy.maxReadBytes()) {
                        throw new IllegalArgumentException(
                                "File exceeds maxReadBytes (" + size + " > " + policy.maxReadBytes() + ")");
                    }
                    byte[] rawBytes = Files.readAllBytes(target);
                    String text = new String(rawBytes, StandardCharsets.UTF_8);
                    List<String> lines = splitLines(text);
                    int from = Math.max(0, startLine - 1);
                    int to = Math.min(lines.size(), endLine);
                    String content = from >= to ? "" : String.join("\n", lines.subList(from, to));
                    return CompletableFuture.completedStage(
                            Values.copyOf(
                                    Map.of(
                                            "path",
                                            path,
                                            "totalLines",
                                            lines.size(),
                                            "sha256",
                                            sha256Hex(rawBytes),
                                            "content",
                                            content)));
                });

        // 2. fs.glob@1 (NOFOLLOW_LINKS, early-stop walk)
        registry.register(
                new ToolDescriptor(
                        FS_GLOB,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(10),
                        "workspace",
                        8,
                        0L,
                        Set.of("fs.read"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String pattern = call.arguments().require("pattern", String.class);
                    PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + pattern);
                    List<String> matched = new ArrayList<>();
                    try (Stream<Path> walk = Files.walk(sandbox.root())) {
                        Iterator<Path> it = walk.iterator();
                        while (it.hasNext() && matched.size() < policy.maxGlobResults()) {
                            if (ctx != null && ctx.isCancelled()) break;
                            Path p = it.next();
                            if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) continue;
                            if (hasSymlinkSegment(sandbox.root(), p)) continue;
                            Path rel = sandbox.root().relativize(p);
                            if (matcher.matches(rel) || matcher.matches(rel.getFileName())) {
                                matched.add(rel.toString().replace('\\', '/'));
                            }
                        }
                    }
                    Collections.sort(matched);
                    return CompletableFuture.completedStage(Values.of("files", matched));
                });

        // 3. fs.grep@1 (NOFOLLOW_LINKS, ReDoS-bounded CharSequence, per-line cap, early-stop)
        registry.register(
                new ToolDescriptor(
                        FS_GREP,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(10),
                        "workspace",
                        8,
                        0L,
                        Set.of("fs.read"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String regex = call.arguments().require("pattern", String.class);
                    if (regex.length() > MAX_REGEX_LENGTH) {
                        throw new IllegalArgumentException(
                                "Regex pattern exceeds max length (" + MAX_REGEX_LENGTH + ")");
                    }
                    String subdir = (String) call.arguments().get("path").orElse(".");
                    Path base = ".".equals(subdir) ? sandbox.root() : sandbox.resolveJailed(subdir);
                    Pattern compiled = Pattern.compile(regex);
                    long deadlineNanos = System.nanoTime() + MAX_GREP_NANOS;
                    List<Map<String, Object>> matches = new ArrayList<>();
                    try (Stream<Path> walk = Files.walk(base)) {
                        Iterator<Path> it = walk.iterator();
                        while (it.hasNext() && matches.size() < policy.maxGrepMatches()) {
                            if (ctx != null && ctx.isCancelled()) break;
                            if (System.nanoTime() > deadlineNanos) {
                                throw new IllegalArgumentException("fs.grep timed out (ReDoS/walk budget exceeded)");
                            }
                            Path p = it.next();
                            if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) continue;
                            if (hasSymlinkSegment(sandbox.root(), p)) continue;
                            try {
                                BasicFileAttributes attrs =
                                        Files.readAttributes(p, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                                if (!attrs.isRegularFile() || attrs.size() > policy.maxReadBytes()) continue;
                                List<String> lines = Files.readAllLines(p, StandardCharsets.UTF_8);
                                String rel = sandbox.root().relativize(p).toString().replace('\\', '/');
                                for (int i = 0; i < lines.size() && matches.size() < policy.maxGrepMatches(); i++) {
                                    String line = lines.get(i);
                                    String bounded =
                                            line.length() > MAX_GREP_LINE_CHARS
                                                    ? line.substring(0, MAX_GREP_LINE_CHARS)
                                                    : line;
                                    CharSequence guarded =
                                            new GuardedCharSequence(bounded, MAX_REGEX_STEPS_PER_LINE, deadlineNanos, ctx);
                                    if (compiled.matcher(guarded).find()) {
                                        matches.add(Map.of("file", rel, "line", i + 1, "text", bounded));
                                    }
                                }
                            } catch (IOException ignored) {
                                // Skip binary/unreadable files
                            }
                        }
                    }
                    return CompletableFuture.completedStage(Values.of("matches", matches));
                });

        // 4. fs.write@1 (ReconcilingToolClient with operationKey idempotency)
        registry.register(
                new ToolDescriptor(
                        FS_WRITE,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(10),
                        "workspace",
                        4,
                        0L,
                        Set.of("fs.write"),
                        policy.requireApprovalForWrite(),
                        CancellationCapability.REQUEST_ONLY),
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("fs.write.reconcile", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext ctx)
                            throws Exception {
                        Values cached = writeReconcileStore.get(ctx.operationKey()).orElse(null);
                        if (cached != null) return CompletableFuture.completedStage(cached);
                        String path = call.arguments().require("path", String.class);
                        String content = call.arguments().require("content", String.class);
                        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                        if (bytes.length > policy.maxWriteBytes()) {
                            throw new IllegalArgumentException("Content exceeds maxWriteBytes");
                        }
                        Path target = sandbox.resolveJailed(path);
                        String expectedSha = (String) call.arguments().get("expectedSha256").orElse(null);
                        if (expectedSha != null && Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                            String actual = sha256Hex(Files.readAllBytes(target));
                            if (!expectedSha.equals(actual)) {
                                throw new IllegalStateException(
                                        "Optimistic concurrency mismatch for " + path);
                            }
                        }
                        if (target.getParent() != null) {
                            Files.createDirectories(target.getParent());
                        }
                        atomicWrite(target, bytes);
                        Values res =
                                Values.copyOf(
                                        Map.of(
                                                "path",
                                                path,
                                                "bytesWritten",
                                                bytes.length,
                                                "sha256",
                                                sha256Hex(bytes)));
                        writeReconcileStore.put(ctx.operationKey(), res);
                        return CompletableFuture.completedStage(res);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext ctx) {
                        Values cached = writeReconcileStore.get(ctx.operationKey()).orElse(null);
                        return CompletableFuture.completedStage(
                                cached != null
                                        ? AgentOperationResolution.completed(cached)
                                        : AgentOperationResolution.notStarted());
                    }
                });

        // 5. fs.edit@1 (exact search-and-replace with ReconcilingToolClient)
        registry.register(
                new ToolDescriptor(
                        FS_EDIT,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.RECONCILE,
                        Duration.ofSeconds(10),
                        "workspace",
                        4,
                        0L,
                        Set.of("fs.write"),
                        policy.requireApprovalForWrite(),
                        CancellationCapability.REQUEST_ONLY),
                new ReconcilingToolClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("fs.edit.reconcile", "1");
                    }

                    @Override
                    public CompletionStage<Values> invoke(ToolCall call, AgentCallContext ctx)
                            throws Exception {
                        Values cached = writeReconcileStore.get(ctx.operationKey()).orElse(null);
                        if (cached != null) return CompletableFuture.completedStage(cached);
                        String path = call.arguments().require("path", String.class);
                        String oldText = call.arguments().require("oldText", String.class);
                        String newText = call.arguments().require("newText", String.class);
                        Path target = sandbox.resolveJailed(path);
                        BasicFileAttributes attrs =
                                Files.readAttributes(target, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                        if (!attrs.isRegularFile()) {
                            throw new IllegalArgumentException("Not a regular file: " + path);
                        }
                        if (attrs.size() > policy.maxReadBytes()) {
                            throw new IllegalArgumentException(
                                    "File exceeds maxReadBytes (" + attrs.size() + " > " + policy.maxReadBytes() + ")");
                        }
                        byte[] raw = Files.readAllBytes(target);
                        String expectedSha = (String) call.arguments().get("expectedSha256").orElse(null);
                        if (expectedSha != null && !expectedSha.equals(sha256Hex(raw))) {
                            throw new IllegalStateException("Optimistic concurrency mismatch for " + path);
                        }
                        String current = new String(raw, StandardCharsets.UTF_8);
                        int idx = current.indexOf(oldText);
                        if (idx < 0) {
                            throw new IllegalArgumentException("oldText not found in " + path);
                        }
                        if (current.indexOf(oldText, idx + 1) >= 0) {
                            throw new IllegalArgumentException(
                                    "oldText matches multiple locations in " + path + "; provide more context");
                        }
                        String updated = current.substring(0, idx) + newText + current.substring(idx + oldText.length());
                        byte[] bytes = updated.getBytes(StandardCharsets.UTF_8);
                        if (bytes.length > policy.maxWriteBytes()) {
                            throw new IllegalArgumentException("Edited file exceeds maxWriteBytes");
                        }
                        atomicWrite(target, bytes);
                        Values res =
                                Values.copyOf(
                                        Map.of("path", path, "edited", true, "sha256", sha256Hex(bytes)));
                        writeReconcileStore.put(ctx.operationKey(), res);
                        return CompletableFuture.completedStage(res);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext ctx) {
                        Values cached = writeReconcileStore.get(ctx.operationKey()).orElse(null);
                        return CompletableFuture.completedStage(
                                cached != null
                                        ? AgentOperationResolution.completed(cached)
                                        : AgentOperationResolution.notStarted());
                    }
                });

        // 6. shell.bash@1
        registry.register(
                new ToolDescriptor(
                        SHELL_BASH,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.NONE,
                        policy.commandTimeout().plusSeconds(2),
                        "shell",
                        2,
                        0L,
                        Set.of("shell.exec"),
                        policy.requireApprovalForShell(),
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String cmd = call.arguments().require("command", String.class);
                    WorkspaceSandbox.CommandResult res =
                            sandbox.exec(cmd, policy.commandTimeout(), policy.maxCommandOutputBytes());
                    return CompletableFuture.completedStage(
                            Values.copyOf(
                                    Map.of(
                                            "exitCode",
                                            res.exitCode(),
                                            "stdout",
                                            res.stdout(),
                                            "stderr",
                                            res.stderr(),
                                            "timedOut",
                                            res.timedOut(),
                                            "truncated",
                                            res.truncated())));
                });
    }

    private static void atomicWrite(Path target, byte[] bytes) throws IOException {
        Path parent = target.getParent();
        Path tmp = Files.createTempFile(parent, ".merak-tmp-", ".part");
        try {
            try (FileChannel ch =
                    FileChannel.open(
                            tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException fallback) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (Throwable err) {
            Files.deleteIfExists(tmp);
            throw err;
        }
    }

    private static boolean hasSymlinkSegment(Path root, Path target) {
        if (!target.startsWith(root)) return true;
        Path rel = root.relativize(target);
        Path cursor = root;
        for (Path segment : rel) {
            if (segment.toString().isEmpty()) continue;
            cursor = cursor.resolve(segment);
            if (Files.isSymbolicLink(cursor)) return true;
        }
        return false;
    }

    private static List<String> splitLines(String text) {
        if (text.isEmpty()) return List.of();
        List<String> lines = new ArrayList<>();
        int start = 0;
        int len = text.length();
        for (int i = 0; i < len; i++) {
            char c = text.charAt(i);
            if (c == '\n') {
                int end = (i > start && text.charAt(i - 1) == '\r') ? i - 1 : i;
                lines.add(text.substring(start, end));
                start = i + 1;
            }
        }
        if (start < len) {
            lines.add(text.substring(start));
        }
        return lines;
    }

    private static final class GuardedCharSequence implements CharSequence {
        private final CharSequence delegate;
        private final int maxSteps;
        private final long deadlineNanos;
        private final AgentCallContext ctx;
        private int steps;

        GuardedCharSequence(CharSequence delegate, int maxSteps, long deadlineNanos, AgentCallContext ctx) {
            this.delegate = delegate;
            this.maxSteps = maxSteps;
            this.deadlineNanos = deadlineNanos;
            this.ctx = ctx;
        }

        @Override
        public int length() {
            return delegate.length();
        }

        @Override
        public char charAt(int index) {
            if (++steps > maxSteps) {
                throw new IllegalArgumentException("Regex evaluation exceeded step budget (potential ReDoS)");
            }
            if ((steps & 0x3FF) == 0) {
                if (System.nanoTime() > deadlineNanos) {
                    throw new IllegalArgumentException("Regex evaluation timed out (potential ReDoS)");
                }
                if (ctx != null && ctx.isCancelled()) {
                    throw new IllegalStateException("fs.grep cancelled");
                }
            }
            return delegate.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return new GuardedCharSequence(delegate.subSequence(start, end), maxSteps - steps, deadlineNanos, ctx);
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }

    private static int intArg(Values values, String key, int defaultVal) {
        Object raw = values.get(key).orElse(null);
        return raw instanceof Number n ? n.intValue() : defaultVal;
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (Exception err) {
            throw new IllegalStateException(err);
        }
    }
}
