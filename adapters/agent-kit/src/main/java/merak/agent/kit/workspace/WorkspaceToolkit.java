package merak.agent.kit.workspace;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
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
 * scope authorization, and SHA-256 reconciliation contracts:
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

    private WorkspaceToolkit() {}

    public static void registerAll(
            ToolRegistry registry, WorkspaceSandbox sandbox, WorkspacePolicy policy) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(sandbox, "sandbox");
        Objects.requireNonNull(policy, "policy");

        Map<String, Values> writeReconcileLog = new ConcurrentHashMap<>();

        // 1. fs.read@1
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
                    long size = Files.size(target);
                    if (size > policy.maxReadBytes()) {
                        throw new IllegalArgumentException(
                                "File exceeds maxReadBytes (" + size + " > " + policy.maxReadBytes() + ")");
                    }
                    List<String> lines = Files.readAllLines(target, StandardCharsets.UTF_8);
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
                                            sha256Hex(Files.readAllBytes(target)),
                                            "content",
                                            content)));
                });

        // 2. fs.glob@1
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
                        walk.filter(Files::isRegularFile)
                                .forEach(
                                        p -> {
                                            if (matched.size() >= policy.maxGlobResults()) return;
                                            Path rel = sandbox.root().relativize(p);
                                            if (matcher.matches(rel)
                                                    || matcher.matches(rel.getFileName())) {
                                                matched.add(rel.toString().replace('\\', '/'));
                                            }
                                        });
                    }
                    Collections.sort(matched);
                    return CompletableFuture.completedStage(Values.of("files", matched));
                });

        // 3. fs.grep@1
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
                    String subdir = (String) call.arguments().get("path").orElse(".");
                    Path base = ".".equals(subdir) ? sandbox.root() : sandbox.resolveJailed(subdir);
                    Pattern compiled = Pattern.compile(regex);
                    List<Map<String, Object>> matches = new ArrayList<>();
                    try (Stream<Path> walk = Files.walk(base)) {
                        walk.filter(Files::isRegularFile)
                                .forEach(
                                        p -> {
                                            if (matches.size() >= policy.maxGrepMatches()) return;
                                            try {
                                                if (Files.size(p) > policy.maxReadBytes()) return;
                                                List<String> lines =
                                                        Files.readAllLines(p, StandardCharsets.UTF_8);
                                                String rel =
                                                        sandbox.root()
                                                                .relativize(p)
                                                                .toString()
                                                                .replace('\\', '/');
                                                for (int i = 0; i < lines.size(); i++) {
                                                    if (matches.size() >= policy.maxGrepMatches()) {
                                                        break;
                                                    }
                                                    if (compiled.matcher(lines.get(i)).find()) {
                                                        matches.add(
                                                                Map.of(
                                                                        "file",
                                                                        rel,
                                                                        "line",
                                                                        i + 1,
                                                                        "text",
                                                                        lines.get(i)));
                                                    }
                                                }
                                            } catch (IOException ignored) {
                                                // Skip binary/unreadable files
                                            }
                                        });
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
                        Values cached = writeReconcileLog.get(ctx.operationKey());
                        if (cached != null) return CompletableFuture.completedStage(cached);
                        String path = call.arguments().require("path", String.class);
                        String content = call.arguments().require("content", String.class);
                        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                        if (bytes.length > policy.maxWriteBytes()) {
                            throw new IllegalArgumentException("Content exceeds maxWriteBytes");
                        }
                        Path target = sandbox.resolveJailed(path);
                        String expectedSha = (String) call.arguments().get("expectedSha256").orElse(null);
                        if (expectedSha != null && Files.exists(target)) {
                            String actual = sha256Hex(Files.readAllBytes(target));
                            if (!expectedSha.equals(actual)) {
                                throw new IllegalStateException(
                                        "Optimistic concurrency mismatch for " + path);
                            }
                        }
                        if (target.getParent() != null) {
                            Files.createDirectories(target.getParent());
                        }
                        Files.write(target, bytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                        Values res =
                                Values.copyOf(
                                        Map.of(
                                                "path",
                                                path,
                                                "bytesWritten",
                                                bytes.length,
                                                "sha256",
                                                sha256Hex(bytes)));
                        writeReconcileLog.put(ctx.operationKey(), res);
                        return CompletableFuture.completedStage(res);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext ctx) {
                        Values cached = writeReconcileLog.get(ctx.operationKey());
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
                        Values cached = writeReconcileLog.get(ctx.operationKey());
                        if (cached != null) return CompletableFuture.completedStage(cached);
                        String path = call.arguments().require("path", String.class);
                        String oldText = call.arguments().require("oldText", String.class);
                        String newText = call.arguments().require("newText", String.class);
                        Path target = sandbox.resolveJailed(path);
                        String current = Files.readString(target, StandardCharsets.UTF_8);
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
                        Files.write(target, bytes, StandardOpenOption.TRUNCATE_EXISTING);
                        Values res =
                                Values.copyOf(
                                        Map.of("path", path, "edited", true, "sha256", sha256Hex(bytes)));
                        writeReconcileLog.put(ctx.operationKey(), res);
                        return CompletableFuture.completedStage(res);
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<Values>> reconcile(
                            ToolCall call, AgentCallContext ctx) {
                        Values cached = writeReconcileLog.get(ctx.operationKey());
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
