package merak.agent.kit.workspace;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Pluggable workspace execution sandbox isolating file access and shell execution for Merak coding
 * agents (local path-jailed process, Docker container, MicroVM, or remote Parrot Worker).
 */
public interface WorkspaceSandbox {
    record CommandResult(int exitCode, String stdout, String stderr, boolean timedOut, boolean truncated) {}

    /** Canonical root directory of the sandboxed workspace. */
    Path root();

    /**
     * Resolves a workspace-relative path and enforces strict jail confinement (rejecting {@code ..}
     * traversal and symlink escape outside {@link #root()}).
     */
    Path resolveJailed(String relativePath) throws IOException;

    /** Executes a shell command inside the sandbox under strict timeout and output byte bounds. */
    CommandResult exec(String command, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException;
}
