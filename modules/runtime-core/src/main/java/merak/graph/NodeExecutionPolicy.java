package merak.graph;

import merak.internal.Durations;
import java.time.Duration;
import java.util.Objects;

/** 0时长表示该项无限；所有尝试、排队与退避仍共享原作业总deadline。 */
public record NodeExecutionPolicy(
        Duration attemptTimeout,
        Duration queueTimeout,
        RetryPolicy retry,
        String executionProfile) {
    private static final NodeExecutionPolicy DEFAULTS =
            new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, RetryPolicy.none(), null);

    public NodeExecutionPolicy {
        Durations.checkedNanos(attemptTimeout);
        Durations.checkedNanos(queueTimeout);
        Objects.requireNonNull(retry, "retry");
        if (executionProfile != null) merak.runtime.ExecutionProfile.validateId(executionProfile);
    }

    public static NodeExecutionPolicy defaults() {
        return DEFAULTS;
    }

    public Plan plan() {
        return new Plan(
                attemptTimeout.toNanos(), queueTimeout.toNanos(), retry.plan(), executionProfile);
    }

    public record Plan(
            long attemptTimeoutNanos,
            long queueTimeoutNanos,
            RetryPolicy.Plan retry,
            String executionProfile) {}
}
