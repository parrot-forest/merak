package merak.internal;

import java.time.Duration;
import java.time.Instant;
import merak.api.Values;
import java.util.Objects;
import java.util.function.LongSupplier;

/** 同一运行的单调总预算；0代表无限。使用差值，避免nanoTime基点为负或跨越long边界的问题。 */
final class DeadlineBudget {
    private final long started, timeout;
    private final LongSupplier clock;
    private final boolean limited;
    private Instant absoluteDeadline;
    private long checkpointNanos, checkpointRemaining;
    private boolean checkpointed;

    DeadlineBudget(long started, Duration timeout) {
        this(started, timeout, System::nanoTime);
    }

    DeadlineBudget(long started, Duration timeout, LongSupplier clock) {
        this(started, Durations.checkedNanos(timeout), !timeout.isZero(), clock, null);
    }

    private DeadlineBudget(
            long started,
            long timeout,
            boolean limited,
            LongSupplier clock,
            Instant absoluteDeadline) {
        this.started = started;
        this.timeout = timeout;
        this.limited = limited;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.absoluteDeadline = absoluteDeadline;
    }

    boolean limited() {
        return limited;
    }

    long remainingNanos() {
        return remainingNanos(clock.getAsLong());
    }

    long remainingNanos(long now) {
        if (!limited()) return Long.MAX_VALUE;
        long elapsed = now - started;
        return elapsed < 0 || elapsed >= timeout ? 0 : timeout - elapsed;
    }

    boolean expired() {
        return limited() && remainingNanos() == 0;
    }

    synchronized Values checkpoint(Instant wallNow, long monotonicNow) {
        long remaining = remainingNanos(monotonicNow);
        if (limited) {
            // Live monotonic elapsed time remains authoritative across NTP wall-clock corrections.
            if (checkpointed) {
                long elapsed = monotonicNow - checkpointNanos;
                remaining =
                        Math.min(
                                remaining,
                                elapsed < 0 || elapsed >= checkpointRemaining
                                        ? 0
                                        : checkpointRemaining - elapsed);
            }
            Instant candidate = wallNow.plusNanos(remaining);
            if (absoluteDeadline == null || candidate.isBefore(absoluteDeadline))
                absoluteDeadline = candidate;
            remaining = Math.min(remaining, between(wallNow, absoluteDeadline));
            checkpointed = true;
            checkpointNanos = monotonicNow;
            checkpointRemaining = remaining;
        }
        return Values.copyOf(
                java.util.Map.of(
                        "formatVersion",
                        1,
                        "limited",
                        limited,
                        "savedAt",
                        wallNow.toString(),
                        "remainingNanos",
                        remaining,
                        "expiresAt",
                        limited
                                ? java.util.List.of(absoluteDeadline.toString())
                                : java.util.List.of()));
    }

    static DeadlineBudget restore(
            Values checkpoint, Instant wallNow, long monotonicNow, LongSupplier clock) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            CheckpointValues.fields(
                    data, "formatVersion", "limited", "savedAt", "remainingNanos", "expiresAt");
            if (CheckpointValues.number(data, "formatVersion") != 1)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
            boolean limited = CheckpointValues.flag(data, "limited");
            Instant savedAt = Instant.parse(CheckpointValues.text(data, "savedAt"));
            long remaining = CheckpointValues.number(data, "remainingNanos");
            var expiry = CheckpointValues.list(data, "expiresAt");
            if (remaining < 0
                    || expiry.size() != (limited ? 1 : 0)
                    || !limited && remaining != Long.MAX_VALUE)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            Instant absolute = limited ? Instant.parse((String) expiry.get(0)) : null;
            if (limited
                    && (remaining > between(savedAt, absolute)
                            || remaining == 0 && absolute.isAfter(savedAt)))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            // 墙钟回拨不能增加预算；有限deadline直接到期，交由原owner处理超时。
            long restored =
                    !limited
                            ? 0
                            : wallNow.isBefore(savedAt)
                                    ? 0
                                    : Math.min(remaining, between(wallNow, absolute));
            return new DeadlineBudget(monotonicNow, restored, limited, clock, absolute);
        } catch (merak.api.InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | java.time.DateTimeException
                | NullPointerException
                | ClassCastException failure) {
            throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
        }
    }

    private static long between(Instant start, Instant end) {
        if (!end.isAfter(start)) return 0;
        try {
            return Duration.between(start, end).toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }
}
