package merak.api;

import java.time.Duration;
import java.util.*;

/** A bounded request to hold unissued future nodes in the caller's own scope. */
public record PrepareEvolutionRequest(
        long expectedTopologyRevision,
        Set<String> nodes,
        Duration ttl,
        String region,
        boolean stopRunning) {
    public PrepareEvolutionRequest(
            long expectedTopologyRevision, Set<String> nodes, Duration ttl, String region) {
        this(expectedTopologyRevision, nodes, ttl, region, false);
    }

    public PrepareEvolutionRequest(long expectedTopologyRevision, Set<String> nodes, Duration ttl) {
        this(expectedTopologyRevision, nodes, ttl, null);
    }

    public PrepareEvolutionRequest {
        Objects.requireNonNull(nodes);
        Objects.requireNonNull(ttl);
        if (stopRunning && region != null)
            throw new IllegalArgumentException("Entry regions cannot cancel running nodes");
        if (expectedTopologyRevision < 0
                || (region == null
                        ? nodes.isEmpty()
                                || ttl.isNegative()
                                || ttl.isZero()
                                || ttl.compareTo(Duration.ofHours(1)) > 0
                        : !nodes.isEmpty()
                                || !ttl.isZero()
                                || region.length() > 256
                                || !region.matches("[A-Za-z0-9_.-]+"))
                || nodes.size() > 10_000)
            throw new IllegalArgumentException("Invalid evolution hold request");
        var ordered = new TreeSet<String>();
        for (String node : nodes) {
            if (node == null || node.length() > 256 || !node.matches("[A-Za-z0-9_.-]+"))
                throw new IllegalArgumentException("Invalid hold node id");
            ordered.add(node);
        }
        nodes = Collections.unmodifiableSet(new LinkedHashSet<>(ordered));
    }

    public static PrepareEvolutionRequest region(long expectedTopologyRevision, String name) {
        return new PrepareEvolutionRequest(
                expectedTopologyRevision, Set.of(), Duration.ZERO, Objects.requireNonNull(name));
    }

    public static PrepareEvolutionRequest stopping(
            long expectedTopologyRevision, Set<String> nodes, Duration ttl) {
        return new PrepareEvolutionRequest(expectedTopologyRevision, nodes, ttl, null, true);
    }
}
