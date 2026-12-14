package merak.cluster.api;

import java.time.Instant;
import java.util.Objects;

/**
 * Distributed ownership lease for a single Merak {@code runId} carrying a monotonically increasing
 * fencing {@code generation} token to prevent split-brain double writes.
 */
public record RunLease(
        String runId,
        String ownerNodeId,
        String ownerEndpoint,
        long generation,
        Instant leaseExpiresAt,
        Status status) {

    public enum Status {
        RUNNING,
        SUCCEEDED,
        FAILED,
        CANCELLED
    }

    public RunLease {
        if (runId == null || runId.isBlank()) throw new IllegalArgumentException("runId required");
        if (ownerNodeId == null || ownerNodeId.isBlank()) {
            throw new IllegalArgumentException("ownerNodeId required");
        }
        ownerEndpoint = ownerEndpoint == null ? "" : ownerEndpoint;
        if (generation < 1) throw new IllegalArgumentException("generation must be >= 1");
        Objects.requireNonNull(leaseExpiresAt, "leaseExpiresAt");
        Objects.requireNonNull(status, "status");
    }
}
