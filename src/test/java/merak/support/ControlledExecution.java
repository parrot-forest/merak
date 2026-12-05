package merak.support;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

/** 测试手动推进调度与时间，异常直接回到测试线程。 */
public final class ControlledExecution implements Executor {
    private final ArrayDeque<Runnable> ready = new ArrayDeque<>();
    private final AtomicLong nanos = new AtomicLong();
    private RuntimeException nextFailure;

    @Override
    public synchronized void execute(Runnable command) {
        if (nextFailure != null) {
            RuntimeException failure = nextFailure;
            nextFailure = null;
            throw failure;
        }
        ready.add(Objects.requireNonNull(command));
    }

    public synchronized void rejectNext(RuntimeException failure) {
        nextFailure = Objects.requireNonNull(failure);
    }

    public synchronized int queued() {
        return ready.size();
    }

    public boolean step() {
        Runnable command;
        synchronized (this) {
            command = ready.poll();
        }
        if (command == null) return false;
        command.run();
        return true;
    }

    public void drain() {
        while (step()) {}
    }

    public long nanoTime() {
        return nanos.get();
    }

    public void advance(java.time.Duration duration) {
        if (duration.isNegative()) throw new IllegalArgumentException("Time cannot move backwards");
        nanos.updateAndGet(value -> Math.addExact(value, duration.toNanos()));
    }

    public Clock clock() {
        return clock(ZoneId.of("UTC"));
    }

    private Clock clock(ZoneId zone) {
        return new Clock() {
            @Override
            public ZoneId getZone() {
                return zone;
            }

            @Override
            public Clock withZone(ZoneId newZone) {
                return clock(Objects.requireNonNull(newZone));
            }

            @Override
            public Instant instant() {
                return Instant.EPOCH.plusNanos(nanoTime());
            }
        };
    }
}
