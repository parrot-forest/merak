package merak.graph;

import java.time.Duration;
import java.util.Objects;

/** Per-run hold limits. The original job and attempt deadlines still apply. */
public record GraphEvolutionHoldLimits(
        int maxActivePerRun, int maxTotalPerRun, int maxNodesPerHold, Duration maxTtl) {
    public GraphEvolutionHoldLimits {
        Objects.requireNonNull(maxTtl);
        if (maxActivePerRun < 1
                || maxTotalPerRun < maxActivePerRun
                || maxNodesPerHold < 1
                || maxNodesPerHold > 10_000
                || maxTtl.isNegative()
                || maxTtl.isZero()
                || maxTtl.compareTo(Duration.ofHours(1)) > 0)
            throw new IllegalArgumentException("Invalid graph hold limits");
    }

    public static GraphEvolutionHoldLimits defaults() {
        return new GraphEvolutionHoldLimits(8, 64, 1000, Duration.ofMinutes(1));
    }
}
