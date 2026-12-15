package merak.graph;

import java.util.Objects;
import java.util.Set;

/**
 * Declarative execution placement for a Merak graph node (local JVM vs distributed remote worker
 * pool), supported uniformly in Java graphs, JSON {@link GraphDocument}/{@link GraphPatch}, and
 * Scheme S-Expression graphs.
 */
public record NodePlacement(Mode mode, String workerPool, Set<String> tags) {
    public enum Mode {
        LOCAL,
        REMOTE
    }

    public NodePlacement {
        Objects.requireNonNull(mode, "mode");
        workerPool = workerPool == null ? "" : workerPool.trim();
        if (mode == Mode.REMOTE && workerPool.isBlank()) {
            throw new IllegalArgumentException("REMOTE placement requires a non-blank workerPool");
        }
        tags = Set.copyOf(Objects.requireNonNull(tags, "tags"));
    }

    public static NodePlacement local() {
        return new NodePlacement(Mode.LOCAL, "", Set.of());
    }

    public static NodePlacement remote(String workerPool, String... tags) {
        return new NodePlacement(Mode.REMOTE, workerPool, Set.of(tags));
    }

    public static NodePlacement remote(String workerPool, Set<String> tags) {
        return new NodePlacement(Mode.REMOTE, workerPool, tags == null ? Set.of() : tags);
    }
}
