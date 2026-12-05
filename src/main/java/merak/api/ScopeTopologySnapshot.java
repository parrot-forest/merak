package merak.api;

import merak.graph.GraphPlan;
import java.util.*;

/** Active topology and retired instances. Retiring an unexecuted node does not imply task success. */
public record ScopeTopologySnapshot(
        String path,
        long iteration,
        long revision,
        GraphPlan plan,
        Map<String, Instance> active,
        Map<UUID, Instance> retired,
        Map<UUID, PreparedEvolution> holds,
        Map<String, Barrier> barriers) {
    public ScopeTopologySnapshot(
            String path,
            long iteration,
            long revision,
            GraphPlan plan,
            Map<String, Instance> active,
            Map<UUID, Instance> retired,
            Map<UUID, PreparedEvolution> holds) {
        this(path, iteration, revision, plan, active, retired, holds, Map.of());
    }

    public ScopeTopologySnapshot(
            String path,
            long iteration,
            long revision,
            GraphPlan plan,
            Map<String, Instance> active,
            Map<UUID, Instance> retired) {
        this(path, iteration, revision, plan, active, retired, Map.of());
    }

    public record Instance(UUID instanceId, long declarationIndex, NodeSnapshot node) {
        public Instance {
            Objects.requireNonNull(instanceId);
            Objects.requireNonNull(node);
            if (declarationIndex < 0)
                throw new IllegalArgumentException("Negative declaration index");
        }
    }

    public record Barrier(
            UUID leaseId,
            merak.graph.EvolutionRegion region,
            NodeIdentity controller,
            java.time.Instant expiresAt) {
        public Barrier {
            Objects.requireNonNull(leaseId);
            Objects.requireNonNull(region);
            Objects.requireNonNull(controller);
            Objects.requireNonNull(expiresAt);
            if (!controller.nodeId().equals(region.controller()))
                throw new IllegalArgumentException("Wrong barrier controller");
        }
    }

    public ScopeTopologySnapshot {
        Objects.requireNonNull(path);
        Objects.requireNonNull(plan);
        if (iteration < 0 || revision < 0)
            throw new IllegalArgumentException("Negative topology identity");
        active = Collections.unmodifiableMap(new LinkedHashMap<>(active));
        retired = Collections.unmodifiableMap(new LinkedHashMap<>(retired));
        holds = Collections.unmodifiableMap(new LinkedHashMap<>(holds));
        barriers = Collections.unmodifiableMap(new LinkedHashMap<>(barriers));
    }
}
