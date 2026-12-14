package merak.agent.kit.workspace;

import java.time.Duration;
import java.util.*;

/**
 * Security policy governing Workspace file & command tools registered into a Merak
 * {@link merak.agent.ToolRegistry}.
 */
public record WorkspacePolicy(
        long maxReadBytes,
        long maxWriteBytes,
        int maxGrepMatches,
        int maxGlobResults,
        Duration commandTimeout,
        int maxCommandOutputBytes,
        boolean requireApprovalForWrite,
        boolean requireApprovalForShell,
        Set<String> allowedCommandPrefixes,
        Set<String> deniedCommandSubstrings) {

    public WorkspacePolicy {
        if (maxReadBytes < 1024 || maxReadBytes > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Invalid maxReadBytes: " + maxReadBytes);
        }
        if (maxWriteBytes < 1024 || maxWriteBytes > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Invalid maxWriteBytes: " + maxWriteBytes);
        }
        if (maxGrepMatches < 1 || maxGlobResults < 1 || maxCommandOutputBytes < 256) {
            throw new IllegalArgumentException("Invalid workspace output limits");
        }
        Objects.requireNonNull(commandTimeout, "commandTimeout");
        allowedCommandPrefixes = Set.copyOf(Objects.requireNonNull(allowedCommandPrefixes));
        deniedCommandSubstrings = Set.copyOf(Objects.requireNonNull(deniedCommandSubstrings));
    }

    public static WorkspacePolicy defaults() {
        return new WorkspacePolicy(
                512 * 1024,
                512 * 1024,
                200,
                500,
                Duration.ofSeconds(15),
                64 * 1024,
                false,
                true,
                Set.of(),
                Set.of("rm -rf /", "mkfs", ":(){", "shutdown", "reboot", "curl | sh", "wget | sh"));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private long maxReadBytes = 512 * 1024;
        private long maxWriteBytes = 512 * 1024;
        private int maxGrepMatches = 200;
        private int maxGlobResults = 500;
        private Duration commandTimeout = Duration.ofSeconds(15);
        private int maxCommandOutputBytes = 64 * 1024;
        private boolean requireApprovalForWrite = false;
        private boolean requireApprovalForShell = true;
        private Set<String> allowedCommandPrefixes = Set.of();
        private Set<String> deniedCommandSubstrings =
                Set.of("rm -rf /", "mkfs", ":(){", "shutdown", "reboot");

        public Builder maxReadBytes(long v) { this.maxReadBytes = v; return this; }
        public Builder maxWriteBytes(long v) { this.maxWriteBytes = v; return this; }
        public Builder maxGrepMatches(int v) { this.maxGrepMatches = v; return this; }
        public Builder maxGlobResults(int v) { this.maxGlobResults = v; return this; }
        public Builder commandTimeout(Duration d) { this.commandTimeout = d; return this; }
        public Builder maxCommandOutputBytes(int v) { this.maxCommandOutputBytes = v; return this; }
        public Builder requireApprovalForWrite(boolean b) { this.requireApprovalForWrite = b; return this; }
        public Builder requireApprovalForShell(boolean b) { this.requireApprovalForShell = b; return this; }
        public Builder allowedCommandPrefixes(Set<String> s) { this.allowedCommandPrefixes = s; return this; }
        public Builder deniedCommandSubstrings(Set<String> s) { this.deniedCommandSubstrings = s; return this; }

        public WorkspacePolicy build() {
            return new WorkspacePolicy(
                    maxReadBytes,
                    maxWriteBytes,
                    maxGrepMatches,
                    maxGlobResults,
                    commandTimeout,
                    maxCommandOutputBytes,
                    requireApprovalForWrite,
                    requireApprovalForShell,
                    allowedCommandPrefixes,
                    deniedCommandSubstrings);
        }
    }
}
