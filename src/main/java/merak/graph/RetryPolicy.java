package merak.graph;

import merak.internal.Durations;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** 节点级重试声明；整个流水线每次重新实例化，取消和Error永不重试。 */
public record RetryPolicy(
        int maxAttempts,
        Duration initialBackoff,
        Duration maxBackoff,
        double multiplier,
        double jitter,
        Duration maxElapsed,
        Set<FailureKind> retryOn) {
    public enum FailureKind {
        TRANSIENT,
        FAILURE,
        TIMEOUT,
        QUEUE_TIMEOUT
    }

    private static final RetryPolicy NONE =
            new RetryPolicy(1, Duration.ZERO, Duration.ZERO, 1, 0, Duration.ZERO, Set.of());

    public RetryPolicy {
        if (maxAttempts < 1 || maxAttempts > 1000)
            throw new IllegalArgumentException("Attempts must be in [1,1000]");
        long initial = Durations.checkedNanos(initialBackoff),
                maximum = Durations.checkedNanos(maxBackoff);
        Durations.checkedNanos(maxElapsed);
        if (maximum < initial
                || !Double.isFinite(multiplier)
                || multiplier < 1
                || !Double.isFinite(jitter)
                || jitter < 0
                || jitter > 1)
            throw new IllegalArgumentException("Invalid retry backoff or jitter");
        Objects.requireNonNull(retryOn, "retryOn");
        retryOn =
                retryOn.isEmpty() ? Set.of() : Collections.unmodifiableSet(EnumSet.copyOf(retryOn));
        if (maxAttempts > 1 && retryOn.isEmpty())
            throw new IllegalArgumentException("Retryable failures must be declared");
    }

    public static RetryPolicy none() {
        return NONE;
    }

    public boolean enabled() {
        return maxAttempts > 1;
    }

    /** randomUnit必须在[0,1)；抖动后的等待也不会超过maxBackoff。 */
    public long delayNanos(long failedAttempt, double randomUnit) {
        if (failedAttempt < 1
                || failedAttempt >= maxAttempts
                || !Double.isFinite(randomUnit)
                || randomUnit < 0
                || randomUnit >= 1)
            throw new IllegalArgumentException("Invalid retry attempt or random value");
        long ceiling = maxBackoff.toNanos();
        if (initialBackoff.isZero()) return 0;
        double base = initialBackoff.toNanos() * Math.pow(multiplier, failedAttempt - 1);
        base = Math.min(ceiling, base);
        return (long) Math.min(ceiling, base * (1 - jitter + 2 * jitter * randomUnit));
    }

    public Plan plan() {
        return new Plan(
                maxAttempts,
                initialBackoff.toNanos(),
                maxBackoff.toNanos(),
                multiplier,
                jitter,
                maxElapsed.toNanos(),
                List.copyOf(retryOn));
    }

    public record Plan(
            int maxAttempts,
            long initialBackoffNanos,
            long maxBackoffNanos,
            double multiplier,
            double jitter,
            long maxElapsedNanos,
            List<FailureKind> retryOn) {
        public Plan {
            retryOn = List.copyOf(retryOn);
        }
    }
}
