package merak.runtime.control;

import merak.runtime.spi.ScheduledSignal;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** 注册前预留通知的共享具名定时器；触发不竞争新容量，代际替换不能误交付旧消息。 */
public final class ControlTimers<T> implements AutoCloseable {
    @FunctionalInterface
    public interface Carrier {
        /** 只登记定时回调；回调允许同步发生，登记失败应抛出异常。 */
        ScheduledSignal schedule(Duration delay, Runnable elapsed);
    }

    public record Snapshot(int registered, boolean closed) {}

    private final ControlAddress<T> address;
    private final Carrier carrier;
    private final Runnable assertOwner;
    private final Map<Object, Timer> timers = new HashMap<>();
    private boolean closed;

    public ControlTimers(ControlAddress<T> address, Carrier carrier, Runnable assertOwner) {
        this.address = Objects.requireNonNull(address, "address");
        this.carrier = Objects.requireNonNull(carrier, "carrier");
        this.assertOwner = Objects.requireNonNull(assertOwner, "assertOwner");
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(timers.size(), closed);
    }

    /** 替换先准入并完成定时登记，再撤回旧代际；登记失败保留旧定时。 */
    public void start(Object key, T message, Duration delay) {
        start(key, message, delay, null);
    }

    public void start(
            Object key, T message, Duration delay, ControlAddress<T>.Notification reserved) {
        assertOwner.run();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(delay, "delay");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("Timer delay cannot be negative");
        }
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("Control timers are closed");
            }
        }
        var next = new Timer(key, message, reserved == null ? address.reserve() : reserved);
        try {
            next.scheduled =
                    Objects.requireNonNull(carrier.schedule(delay, next::elapsed), "scheduled");
        } catch (RuntimeException | Error failure) {
            next.cancel();
            throw failure;
        }
        Timer previous;
        synchronized (this) {
            previous = timers.put(key, next);
        }
        try {
            if (previous != null) {
                previous.cancel();
            }
        } finally {
            next.arm();
        }
    }

    public boolean cancel(Object key) {
        assertOwner.run();
        Timer selected;
        synchronized (this) {
            selected = timers.remove(key);
        }
        if (selected != null) {
            selected.cancel();
            return true;
        }
        return false;
    }

    public void cancelAll() {
        assertOwner.run();
        java.util.List<Timer> selected;
        synchronized (this) {
            selected = java.util.List.copyOf(timers.values());
            timers.clear();
        }
        RuntimeException failure = null;
        for (var timer : selected) {
            try {
                timer.cancel();
            } catch (RuntimeException rejected) {
                if (failure == null) {
                    failure = rejected;
                } else {
                    failure.addSuppressed(rejected);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public void close() {
        assertOwner.run();
        synchronized (this) {
            closed = true;
        }
        cancelAll();
    }

    private final class Timer {
        private final Object key;
        private final T message;
        private final ControlAddress<T>.Notification notification;
        private ScheduledSignal scheduled;
        private boolean armed;
        private boolean elapsed;
        private boolean cancelled;
        private boolean published;

        private Timer(Object key, T message, ControlAddress<T>.Notification notification) {
            this.key = key;
            this.message = message;
            this.notification = notification;
        }

        private void arm() {
            boolean publish;
            synchronized (this) {
                armed = true;
                publish = claimPublication();
            }
            if (publish) {
                notification.publish(message, this::claimDelivery);
            }
        }

        private void elapsed() {
            boolean publish;
            synchronized (this) {
                elapsed = true;
                publish = claimPublication();
            }
            if (publish) {
                notification.publish(message, this::claimDelivery);
            }
        }

        private boolean claimPublication() {
            if (!armed || !elapsed || cancelled || published) {
                return false;
            }
            published = true;
            return true;
        }

        private boolean claimDelivery() {
            synchronized (ControlTimers.this) {
                if (timers.get(key) != this) {
                    return false;
                }
                timers.remove(key);
                return true;
            }
        }

        private void cancel() {
            ScheduledSignal selected;
            synchronized (this) {
                if (cancelled) {
                    return;
                }
                cancelled = true;
                selected = scheduled;
            }
            notification.cancel();
            if (selected != null) {
                selected.cancel();
            }
        }
    }
}
