package merak.agent.kit.workspace;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Local OS workspace sandbox enforcing canonical path jailing (blocking {@code ../} traversal and
 * symlink escapes), command allowlist/denylist checks, output truncation, and hard process timeout.
 */
public final class LocalDirectorySandbox implements WorkspaceSandbox {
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
        Path candidate = Path.of(relativePath);
        if (candidate.isAbsolute()) {
            throw new SecurityException("Absolute paths are forbidden in workspace jail: " + relativePath);
        }
        Path normalized = canonicalRoot.resolve(candidate).normalize();
        if (!normalized.startsWith(canonicalRoot)) {
            throw new SecurityException("Path traversal outside workspace root denied: " + relativePath);
        }
        // Check symlink escape on existing path or nearest existing ancestor
        Path probe = normalized;
        while (probe != null && !Files.exists(probe)) {
            probe = probe.getParent();
        }
        if (probe == null || !probe.toRealPath().startsWith(canonicalRoot)) {
            throw new SecurityException("Symlink escape outside workspace root denied: " + relativePath);
        }
        if (Files.exists(normalized) && !normalized.toRealPath().startsWith(canonicalRoot)) {
            throw new SecurityException("Target symlink escapes workspace root: " + relativePath);
        }
        return normalized;
    }

    @Override
    public CommandResult exec(String command, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException {
        validateCommand(command);
        ProcessBuilder pb = new ProcessBuilder("/bin/sh", "-c", command);
        pb.directory(canonicalRoot.toFile());
        Process proc = pb.start();

        var outBuf = new BoundedCollector(maxOutputBytes);
        var errBuf = new BoundedCollector(maxOutputBytes);
        Thread tOut = new Thread(() -> outBuf.drain(proc.getInputStream()), "merak-sandbox-stdout");
        Thread tErr = new Thread(() -> errBuf.drain(proc.getErrorStream()), "merak-sandbox-stderr");
        tOut.setDaemon(true);
        tErr.setDaemon(true);
        tOut.start();
        tErr.start();

        boolean finished = proc.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!finished) {
            proc.destroyForcibly();
            proc.waitFor(2, TimeUnit.SECONDS);
        }
        tOut.join(1000);
        tErr.join(1000);

        return new CommandResult(
                finished ? proc.exitValue() : -1,
                outBuf.text(),
                errBuf.text(),
                !finished,
                outBuf.truncated || errBuf.truncated);
    }

    void validateCommand(String command) {
        if (command == null || command.isBlank()) {
            throw new SecurityException("Command must not be blank");
        }
        String lower = command.toLowerCase();
        for (String denied : policy.deniedCommandSubstrings()) {
            if (!denied.isBlank() && lower.contains(denied.toLowerCase())) {
                throw new SecurityException("Command denied by workspace security policy: " + denied);
            }
        }
        if (!policy.allowedCommandPrefixes().isEmpty()) {
            String trimmed = command.trim();
            boolean ok =
                    policy.allowedCommandPrefixes().stream()
                            .anyMatch(prefix -> trimmed.equals(prefix) || trimmed.startsWith(prefix + " "));
            if (!ok) {
                throw new SecurityException("Command prefix not in allowedCommandPrefixes: " + trimmed);
            }
        }
    }

    private static final class BoundedCollector {
        private final int maxBytes;
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private volatile boolean truncated;

        BoundedCollector(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        void drain(InputStream in) {
            byte[] buf = new byte[4096];
            try {
                int n;
                while ((n = in.read(buf)) != -1) {
                    int remaining = maxBytes - out.size();
                    if (remaining > 0) {
                        out.write(buf, 0, Math.min(n, remaining));
                    }
                    if (n > remaining) {
                        truncated = true;
                    }
                }
            } catch (IOException ignored) {
                // Stream closed on process termination
            }
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8);
        }
    }
}
