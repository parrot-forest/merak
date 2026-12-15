package merak.cluster.api;

import java.util.Objects;
import java.util.Set;
import merak.graph.NodePlacement;

/** Declarative execution placement for Merak nodes/tools (local JVM vs distributed remote pool). */
public record ExecutionPlacement(Mode mode, String workerPool, Set<String> tags) {
    public enum Mode {
        LOCAL,
        REMOTE
    }

    public ExecutionPlacement {
        Objects.requireNonNull(mode, "mode");
        workerPool = workerPool == null ? "" : workerPool;
        if (mode == Mode.REMOTE && workerPool.isBlank()) {
            throw new IllegalArgumentException("REMOTE placement requires a non-blank workerPool");
        }
        tags = Set.copyOf(Objects.requireNonNull(tags, "tags"));
    }

    public static ExecutionPlacement local() {
        return new ExecutionPlacement(Mode.LOCAL, "", Set.of());
    }

    public static ExecutionPlacement remote(String workerPool, String... tags) {
        return new ExecutionPlacement(Mode.REMOTE, workerPool, Set.of(tags));
    }

    public NodePlacement toNodePlacement() {
        return mode == Mode.REMOTE
                ? NodePlacement.remote(workerPool, tags)
                : NodePlacement.local();
    }

    public static ExecutionPlacement fromNodePlacement(NodePlacement placement) {
        Objects.requireNonNull(placement, "placement");
        return placement.mode() == NodePlacement.Mode.REMOTE
                ? new ExecutionPlacement(Mode.REMOTE, placement.workerPool(), placement.tags())
                : local();
    }
}
