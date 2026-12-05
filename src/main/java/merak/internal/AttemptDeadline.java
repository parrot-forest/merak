package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.AttemptTimeoutException;
import merak.graph.NodeExecutionPolicy;
import merak.api.Values;
import merak.api.InvalidCheckpointException;
import java.time.Instant;
import java.time.Duration;
import java.util.*;

/** worker开始/结束和owner超时在同一锁上裁定，避免把Actor收信延迟当成执行超时。 */
final class AttemptDeadline {
    private final AttemptIdentity attempt;
    private final NodeExecutionPolicy policy;
    private final long queuedAt;
    private final DeadlineBudget retryBudget;
    private DeadlineBudget phaseBudget;
    private Long startedAt, finishedAt;
    private AttemptTimeoutException failure;

    AttemptDeadline(AttemptIdentity attempt, NodeExecutionPolicy policy, long queuedAt) {
        this(attempt, policy, queuedAt, new DeadlineBudget(queuedAt, policy.retry().maxElapsed()));
    }

    AttemptDeadline(
            AttemptIdentity attempt,
            NodeExecutionPolicy policy,
            long queuedAt,
            DeadlineBudget retryBudget) {
        this.attempt = attempt;
        this.policy = policy;
        this.queuedAt = queuedAt;
        this.retryBudget = retryBudget;
        phaseBudget = new DeadlineBudget(queuedAt, policy.queueTimeout());
    }

    synchronized AttemptTimeoutException start(long now) {
        if (startedAt != null || finishedAt != null)
            throw new IllegalStateException("Attempt already started or finished");
        expire(now);
        if (failure == null) {
            startedAt = now;
            phaseBudget = new DeadlineBudget(now, policy.attemptTimeout());
        }
        return failure;
    }

    synchronized AttemptTimeoutException resumeStart(long now) {
        return startedAt == null && finishedAt == null ? start(now) : expire(now);
    }

    synchronized AttemptTimeoutException finish(long now) {
        if (finishedAt == null) {
            expire(now);
            finishedAt = now;
        }
        return failure;
    }

    synchronized AttemptTimeoutException expire(long now) {
        if (failure == null && finishedAt == null && remaining(now) == 0)
            failure =
                    new AttemptTimeoutException(
                            attempt,
                            retryBudget.remainingNanos(now) == 0
                                    ? AttemptTimeoutException.Phase.RETRY_BUDGET
                                    : startedAt == null
                                            ? AttemptTimeoutException.Phase.QUEUE
                                            : AttemptTimeoutException.Phase.EXECUTION);
        return failure;
    }

    synchronized AttemptTimeoutException continuationExpired(long now) {
        expire(now);
        if (failure == null && finishedAt == null)
            failure =
                    new AttemptTimeoutException(
                            attempt, AttemptTimeoutException.Phase.CONTINUATION_QUEUE);
        return failure;
    }

    synchronized long remaining(long now) {
        if (failure != null) return 0;
        if (finishedAt != null) return Long.MAX_VALUE;
        return Math.min(phaseBudget.remainingNanos(now), retryBudget.remainingNanos(now));
    }

    synchronized long elapsedNanos(long now) {
        return Math.max(
                0,
                (finishedAt == null ? now : finishedAt)
                        - (startedAt == null ? queuedAt : startedAt));
    }

    synchronized Values checkpoint(Instant wallNow, long monotonicNow) {
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "attempt",
                        CheckpointValues.attempt(attempt),
                        "started",
                        startedAt != null,
                        "finished",
                        finishedAt != null,
                        "elapsedNanos",
                        elapsedNanos(monotonicNow),
                        "savedAt",
                        wallNow.toString(),
                        "phaseDeadline",
                        phaseBudget.checkpoint(wallNow, monotonicNow).asMap(),
                        "failure",
                        Optional.ofNullable(failure).map(value -> value.phase().name()).stream()
                                .toList(),
                        "policy",
                        List.of(
                                policy.queueTimeout().toNanos(),
                                policy.attemptTimeout().toNanos(),
                                policy.retry().maxElapsed().toNanos())));
    }

    static AttemptDeadline restore(
            AttemptIdentity attempt,
            NodeExecutionPolicy policy,
            DeadlineBudget retryBudget,
            Values checkpoint,
            Instant wallNow,
            long monotonicNow) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            CheckpointValues.fields(
                    data,
                    "formatVersion",
                    "attempt",
                    "started",
                    "finished",
                    "elapsedNanos",
                    "savedAt",
                    "phaseDeadline",
                    "failure",
                    "policy");
            if (CheckpointValues.number(data, "formatVersion") != 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            var previous = CheckpointValues.attempt(CheckpointValues.get(data, "attempt"));
            if (attempt.ownerEpoch() <= previous.ownerEpoch()
                    || !CheckpointValues.owned(previous, attempt.ownerEpoch()).equals(attempt))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            if (!CheckpointValues.list(data, "policy")
                    .equals(
                            List.of(
                                    policy.queueTimeout().toNanos(),
                                    policy.attemptTimeout().toNanos(),
                                    policy.retry().maxElapsed().toNanos())))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.GRAPH);
            boolean started = CheckpointValues.flag(data, "started"),
                    finished = CheckpointValues.flag(data, "finished");
            long elapsed = CheckpointValues.number(data, "elapsedNanos");
            Instant savedAt = Instant.parse(CheckpointValues.text(data, "savedAt"));
            var phase = CheckpointValues.object(CheckpointValues.get(data, "phaseDeadline"));
            if (elapsed < 0 || !CheckpointValues.text(phase, "savedAt").equals(savedAt.toString()))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            var restoredBudget =
                    DeadlineBudget.restore(phase, wallNow, monotonicNow, System::nanoTime);
            long duration = (started ? policy.attemptTimeout() : policy.queueTimeout()).toNanos();
            if (restoredBudget.limited() != (duration != 0)
                    || duration != 0 && CheckpointValues.number(phase, "remainingNanos") > duration)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            if (!finished && wallNow.isAfter(savedAt)) {
                try {
                    elapsed = Math.addExact(elapsed, Duration.between(savedAt, wallNow).toNanos());
                } catch (ArithmeticException overflow) {
                    elapsed = Long.MAX_VALUE;
                }
            }
            long origin = monotonicNow - elapsed;
            var result = new AttemptDeadline(attempt, policy, origin, retryBudget);
            result.phaseBudget = restoredBudget;
            if (started) result.startedAt = origin;
            if (finished) result.finishedAt = monotonicNow;
            var failures = CheckpointValues.list(data, "failure");
            if (failures.size() > 1)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
            if (!failures.isEmpty()) {
                var reason = AttemptTimeoutException.Phase.valueOf((String) failures.get(0));
                if (reason == AttemptTimeoutException.Phase.QUEUE && started
                        || reason == AttemptTimeoutException.Phase.EXECUTION && !started
                        || reason == AttemptTimeoutException.Phase.CONTINUATION_QUEUE && !started)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                result.failure = new AttemptTimeoutException(attempt, reason);
            }
            return result;
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | java.time.DateTimeException
                | NullPointerException
                | ClassCastException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}
