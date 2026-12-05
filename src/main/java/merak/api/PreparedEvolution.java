package merak.api;

import java.time.Instant;
import java.util.*;

/** Owner-issued hold receipt. Possessing this data does not bypass owner/attempt validation. */
public record PreparedEvolution(
        UUID leaseId,
        AttemptIdentity owner,
        long topologyRevision,
        Instant expiresAt,
        Map<String, ScopeTopologySnapshot.Instance> members,
        Optional<String> region,
        StopPhase stopPhase,
        Map<String, AttemptIdentity> stoppedAttempts) {
    public enum StopPhase {
        NONE,
        STOPPING,
        CONFIRMED
    }

    public PreparedEvolution(
            UUID leaseId,
            AttemptIdentity owner,
            long topologyRevision,
            Instant expiresAt,
            Map<String, ScopeTopologySnapshot.Instance> members,
            Optional<String> region) {
        this(
                leaseId,
                owner,
                topologyRevision,
                expiresAt,
                members,
                region,
                StopPhase.NONE,
                Map.of());
    }

    public PreparedEvolution(
            UUID leaseId,
            AttemptIdentity owner,
            long topologyRevision,
            Instant expiresAt,
            Map<String, ScopeTopologySnapshot.Instance> members) {
        this(leaseId, owner, topologyRevision, expiresAt, members, Optional.empty());
    }

    public PreparedEvolution {
        Objects.requireNonNull(leaseId);
        Objects.requireNonNull(owner);
        Objects.requireNonNull(expiresAt);
        Objects.requireNonNull(members);
        Objects.requireNonNull(region);
        region.ifPresent(
                name -> {
                    if (name.length() > 256 || !name.matches("[A-Za-z0-9_.-]+"))
                        throw new IllegalArgumentException("Invalid prepared region name");
                });
        if (topologyRevision < 0 || members.isEmpty())
            throw new IllegalArgumentException("Invalid prepared region");
        var copy = new LinkedHashMap<String, ScopeTopologySnapshot.Instance>();
        members.forEach(
                (id, instance) -> {
                    var node = Objects.requireNonNull(instance).node().identity();
                    if (!Objects.requireNonNull(id).equals(node.nodeId())
                            || !node.runId().equals(owner.node().runId())
                            || !node.path().equals(owner.node().path())
                            || node.iteration() != owner.node().iteration())
                        throw new IllegalArgumentException("Hold member belongs to another scope");
                    copy.put(id, instance);
                });
        members = Collections.unmodifiableMap(copy);
        Objects.requireNonNull(stopPhase);
        stoppedAttempts = Collections.unmodifiableMap(new LinkedHashMap<>(stoppedAttempts));
        if ((stopPhase == StopPhase.NONE) != stoppedAttempts.isEmpty()
                || stopPhase != StopPhase.NONE && region.isPresent())
            throw new IllegalArgumentException("Invalid stop phase");
        for (var entry : stoppedAttempts.entrySet()) {
            var member = members.get(entry.getKey());
            if (member == null
                    || !member.node().identity().equals(entry.getValue().node())
                    || member.node()
                            .latestAttempt()
                            .filter(attempt -> attempt.identity().equals(entry.getValue()))
                            .isEmpty()) throw new IllegalArgumentException("Wrong stopped attempt");
        }
    }
}
