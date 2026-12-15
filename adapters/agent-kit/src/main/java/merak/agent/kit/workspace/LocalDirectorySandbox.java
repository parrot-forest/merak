package merak.agent.kit.workspace;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Local OS workspace sandbox enforcing canonical path jailing (blocking {@code ../} traversal,
 * live and dangling symlink escapes), direct {@code argv} execution (zero {@code /bin/sh -c} shell
 * injection surface), environment scrubbing, full process-tree kill on timeout/interrupt, and
 * UTF-8-safe bounded output collection.
 */
public final class LocalDirectorySandbox implements WorkspaceSandbox {
    private static final String DEFAULT_SAFE_PATH = "/usr/local/bin:/usr/bin:/bin";

    private final Path canonicalRoot;
    private final WorkspacePolicy policy;

    public LocalDirectorySandbox(Path rootDir, WorkspacePolicy policy) throws IOException {
        Objects.requireNonNull(rootDir, "rootDir");
        this.policy = Objects.requireNonNull(policy, "policy");
        Files.createDirectories(rootDir);
        this.canonicalRoot = rootDir.toRealPath();
    }

    @Override
    public Path root() {
        return canonicalRoot;
    }

    @Override
    public Path resolveJailed(String relativePath) throws IOException {
        if (relativePath == null || relativePath.isBlank()) {
            throw new SecurityException("Path must not be empty");
        }
        if (relativePath.indexOf('\0') >= 0) {
            throw new SecurityException("NUL byte forbidden in workspace path");
        }
        Path candidate = Path.of(relativePath);
        if (candidate.isAbsolute()) {
            throw new SecurityException("Absolute paths are forbidden in workspace jail: " + relativePath);
        }
        Path normalized = canonicalRoot.resolve(candidate).normalize();
        if (!normalized.startsWith(canonicalRoot)) {
            throw new SecurityException("Path traversal outside workspace root denied: " + relativePath);
        }
        // Check EVERY segment with NOFOLLOW_LINKS so BOTH live and dangling symlinks are blocked.
        Path rel = canonicalRoot.relativize(normalized);
        Path cursor = canonicalRoot;
        for (Path segment : rel) {
            if (segment.toString().isEmpty()) continue;
            cursor = cursor.resolve(segment);
            if (Files.isSymbolicLink(cursor)) {
                throw new SecurityException("Symbolic link inside workspace jail denied: " + relativePath);
            }
        }
        if (Files.exists(normalized, LinkOption.NOFOLLOW_LINKS)
                && !normalized.toRealPath().startsWith(canonicalRoot)) {
            throw new SecurityException("Target escapes workspace root: " + relativePath);
        }
        return normalized;
    }

    @Override
    public CommandResult exec(String command, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        List<String> argv = parseAndValidateHostArgv(command);
        int cap = Math.max(1, maxOutputBytes);

        ProcessBuilder pb = new ProcessBuilder(argv);
        pb.directory(canonicalRoot.toFile());
        scrubEnvironment(pb.environment(), canonicalRoot);
        Process proc = pb.start();

        var outBuf = new BoundedCollector(cap);
        var errBuf = new BoundedCollector(cap);
        Thread tOut = new Thread(() -> outBuf.drain(proc.getInputStream()), "merak-sandbox-stdout");
        Thread tErr = new Thread(() -> errBuf.drain(proc.getErrorStream()), "merak-sandbox-stderr");
        tOut.setDaemon(true);
        tErr.setDaemon(true);
        tOut.start();
        tErr.start();

        boolean finished = false;
        try {
            finished = proc.waitFor(timeout.toNanos(), TimeUnit.NANOSECONDS);
            if (!finished) {
                killProcessTree(proc);
            }
        } catch (InterruptedException interrupted) {
            killProcessTree(proc);
            Thread.currentThread().interrupt();
            throw interrupted;
        } finally {
            if (!finished && proc.isAlive()) {
                killProcessTree(proc);
            }
        }
        tOut.join(1000);
        tErr.join(1000);

        return new CommandResult(
                finished ? proc.exitValue() : -1,
                outBuf.text(),
                errBuf.text(),
                !finished,
                outBuf.isTruncated() || errBuf.isTruncated());
    }

    /**
     * Validates a command string for container execution (where the container is the OS boundary).
     * Rejects NUL bytes, denied command substrings (whitespace-normalized), and shell chaining
     * metacharacters whenever {@code allowedCommandPrefixes} is active.
     */
    void validateCommand(String command) {
        validateCommand(command, false);
    }

    void validateCommand(String command, boolean strictNoMetachars) {
        if (command == null || command.isBlank()) {
            throw new SecurityException("Command must not be blank");
        }
        if (command.indexOf('\0') >= 0) {
            throw new SecurityException("NUL byte forbidden in command");
        }
        String normalizedWs = command.replaceAll("\\s+", " ").trim();
        String lower = normalizedWs.toLowerCase();
        for (String denied : policy.deniedCommandSubstrings()) {
            if (!denied.isBlank()) {
                String normDenied = denied.replaceAll("\\s+", " ").trim().toLowerCase();
                if (lower.contains(normDenied) || command.toLowerCase().contains(denied.toLowerCase())) {
                    throw new SecurityException("Command denied by workspace security policy: " + denied);
                }
            }
        }
        boolean mustRejectShellMeta = strictNoMetachars || !policy.allowedCommandPrefixes().isEmpty();
        if (mustRejectShellMeta) {
            rejectShellMetacharacters(command);
        }
        if (!policy.allowedCommandPrefixes().isEmpty()) {
            boolean ok =
                    policy.allowedCommandPrefixes().stream()
                            .anyMatch(
                                    prefix -> {
                                        String p = prefix.trim();
                                        return normalizedWs.equals(p) || normalizedWs.startsWith(p + " ");
                                    });
            if (!ok) {
                throw new SecurityException("Command prefix not in allowedCommandPrefixes: " + normalizedWs);
            }
        }
    }

    /**
     * Tokenizes a host command into an explicit {@code argv} vector without invoking {@code /bin/sh}.
     * Rejects all unquoted shell metacharacters, command substitutions, redirections, and newlines.
     */
    List<String> parseAndValidateHostArgv(String command) {
        validateCommand(command, true);
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inToken = false;
        char quote = 0;
        for (int i = 0; i < command.length(); i++) {
            char c = command.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                } else if (quote == '"' && c == '\\' && i + 1 < command.length()) {
                    current.append(command.charAt(++i));
                } else {
                    if (quote == '"' && (c == '$' || c == '`')) {
                        throw new SecurityException("Shell expansion forbidden inside host command");
                    }
                    current.append(c);
                }
            } else {
                if (c == '\'' || c == '"') {
                    quote = c;
                    inToken = true;
                } else if (Character.isWhitespace(c)) {
                    if (c == '\n' || c == '\r') {
                        throw new SecurityException("Newline forbidden in host command");
                    }
                    if (inToken) {
                        tokens.add(current.toString());
                        current.setLength(0);
                        inToken = false;
                    }
                } else if (c == '\\' && i + 1 < command.length()) {
                    current.append(command.charAt(++i));
                    inToken = true;
                } else {
                    current.append(c);
                    inToken = true;
                }
            }
        }
        if (quote != 0) {
            throw new SecurityException("Unterminated quote in command");
        }
        if (inToken) {
            tokens.add(current.toString());
        }
        if (tokens.isEmpty()) {
            throw new SecurityException("Command must not be blank");
        }
        String executable = tokens.get(0);
        if (executable.equals("sh")
                || executable.equals("bash")
                || executable.equals("zsh")
                || executable.equals("dash")
                || executable.endsWith("/sh")
                || executable.endsWith("/bash")
                || executable.endsWith("/zsh")
                || executable.endsWith("/dash")) {
            throw new SecurityException("Direct subshell invocation is forbidden in LocalDirectorySandbox: " + executable);
        }
        return List.copyOf(tokens);
    }

    private static void rejectShellMetacharacters(String command) {
        char quote = 0;
        for (int i = 0; i < command.length(); i++) {
            char c = command.charAt(i);
            if (c == '\n' || c == '\r' || c == '\0') {
                throw new SecurityException("Control/newline character forbidden in command");
            }
            if (quote == '\'') {
                if (c == '\'') quote = 0;
                continue;
            }
            if (quote == '"') {
                if (c == '\\' && i + 1 < command.length()) {
                    i++;
                    continue;
                }
                if (c == '"') {
                    quote = 0;
                } else if (c == '$' || c == '`') {
                    throw new SecurityException("Shell substitution forbidden in command");
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
                continue;
            }
            if (c == ';' || c == '|' || c == '&' || c == '`' || c == '$' || c == '>' || c == '<'
                    || c == '(' || c == ')') {
                throw new SecurityException("Shell metacharacter '" + c + "' forbidden in command");
            }
        }
    }

    static void scrubEnvironment(Map<String, String> env, Path workspaceRoot) {
        String existingPath = env.getOrDefault("PATH", DEFAULT_SAFE_PATH);
        String lang = env.getOrDefault("LANG", "C.UTF-8");
        env.clear();
        env.put("PATH", existingPath == null || existingPath.isBlank() ? DEFAULT_SAFE_PATH : existingPath);
        env.put("LANG", lang);
        env.put("LC_ALL", "C.UTF-8");
        env.put("HOME", workspaceRoot.toString());
        env.put("TMPDIR", workspaceRoot.toString());
    }

    static void killProcessTree(Process proc) {
        try {
            proc.descendants().forEach(ProcessHandle::destroyForcibly);
        } catch (Throwable ignored) {
            // Best-effort descendant cleanup
        }
        proc.destroyForcibly();
        try {
            proc.waitFor(2, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    static final class BoundedCollector {
        private final int maxBytes;
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private boolean truncated;

        BoundedCollector(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        void drain(InputStream in) {
            byte[] buf = new byte[4096];
            try {
                int n;
                while ((n = in.read(buf)) != -1) {
                    synchronized (this) {
                        int remaining = maxBytes - out.size();
                        if (remaining > 0) {
                            out.write(buf, 0, Math.min(n, remaining));
                        }
                        if (n > remaining) {
                            truncated = true;
                        }
                    }
                }
            } catch (IOException ignored) {
                // Stream closed on process termination
            }
        }

        synchronized boolean isTruncated() {
            return truncated;
        }

        synchronized String text() {
            byte[] raw = out.toByteArray();
            if (!truncated || raw.length == 0) {
                return new String(raw, StandardCharsets.UTF_8);
            }
            int validLen = trimTrailingIncompleteUtf8(raw);
            return new String(raw, 0, validLen, StandardCharsets.UTF_8);
        }

        /** Drops an incomplete trailing multi-byte UTF-8 sequence caused by byte-cap truncation. */
        static int trimTrailingIncompleteUtf8(byte[] bytes) {
            int len = bytes.length;
            int cont = 0;
            while (len - 1 - cont >= 0 && cont < 4) {
                int b = bytes[len - 1 - cont] & 0xFF;
                if ((b & 0xC0) == 0x80) {
                    cont++;
                } else {
                    int expected;
                    if ((b & 0x80) == 0x00) expected = 1;
                    else if ((b & 0xE0) == 0xC0) expected = 2;
                    else if ((b & 0xF0) == 0xE0) expected = 3;
                    else if ((b & 0xF8) == 0xF0) expected = 4;
                    else return len - 1 - cont;
                    int actual = cont + 1;
                    return actual < expected ? (len - actual) : len;
                }
            }
            return len - cont;
        }
    }
}
