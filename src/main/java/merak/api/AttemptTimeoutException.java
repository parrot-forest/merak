package merak.api;

import java.util.Objects;
import java.util.concurrent.TimeoutException;

/** 节点尝试的局部预算耗尽；作业总deadline耗尽仍使用作业TIMED_OUT终态。 */
public final class AttemptTimeoutException extends TimeoutException {
    private static final long serialVersionUID = 1L;

    public enum Phase {
        QUEUE,
        EXECUTION,
        RETRY_BUDGET,
        CONTINUATION_QUEUE
    }

    private final AttemptIdentity attempt;
    private final Phase phase;

    public AttemptTimeoutException(AttemptIdentity attempt, Phase phase) {
        super("Node attempt " + Objects.requireNonNull(phase, "phase") + " deadline exceeded");
        this.attempt = Objects.requireNonNull(attempt, "attempt");
        this.phase = phase;
    }

    public AttemptIdentity attempt() {
        return attempt;
    }

    public Phase phase() {
        return phase;
    }
}
