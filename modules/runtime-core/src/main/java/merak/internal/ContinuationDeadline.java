package merak.internal;

import java.time.Duration;
import java.util.UUID;

/** 完成信号到worker续跑门槛的独立预算；同一尝试每次续跑使用新身份。 */
final class ContinuationDeadline {
    private enum State {
        QUEUED,
        STARTED,
        CANCELLED,
        EXPIRED
    }

    private final UUID id;
    private final DeadlineBudget budget;
    private State state = State.QUEUED;

    ContinuationDeadline(long queuedAt, Duration timeout) {
        this(UUID.randomUUID(), new DeadlineBudget(queuedAt, timeout));
    }

    private ContinuationDeadline(UUID id, DeadlineBudget budget) {
        this.id = id;
        this.budget = budget;
    }

    UUID id() {
        return id;
    }

    boolean limited() {
        return budget.limited();
    }

    synchronized boolean queued() {
        return state == State.QUEUED;
    }

    synchronized boolean expired() {
        return state == State.EXPIRED;
    }

    synchronized void start(long now) {
        expire(now);
        if (state == State.QUEUED) state = State.STARTED;
    }

    synchronized boolean expire(long now) {
        if (state == State.QUEUED && limited() && remaining(now) == 0) state = State.EXPIRED;
        return state == State.EXPIRED;
    }

    synchronized void cancel() {
        if (state == State.QUEUED) state = State.CANCELLED;
    }

    synchronized long remaining(long now) {
        if (state == State.EXPIRED) return 0;
        if (state != State.QUEUED || !limited()) return Long.MAX_VALUE;
        return budget.remainingNanos(now);
    }

    synchronized merak.api.Values checkpoint(java.time.Instant wallNow, long monotonicNow) {
        return merak.api.Values.copyOf(
                java.util.Map.of(
                        "id",
                        id.toString(),
                        "state",
                        state.name(),
                        "deadline",
                        budget.checkpoint(wallNow, monotonicNow).asMap()));
    }

    static ContinuationDeadline restore(
            merak.api.Values data, java.time.Instant wallNow, long monotonicNow) {
        CheckpointValues.fields(data, "id", "state", "deadline");
        var restored =
                new ContinuationDeadline(
                        UUID.fromString(CheckpointValues.text(data, "id")),
                        DeadlineBudget.restore(
                                CheckpointValues.object(CheckpointValues.get(data, "deadline")),
                                wallNow,
                                monotonicNow,
                                System::nanoTime));
        restored.state = State.valueOf(CheckpointValues.text(data, "state"));
        return restored;
    }
}
