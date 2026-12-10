package merak.runtime.dispatch;

import merak.runtime.spi.TaskDispatcher;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * 创建线程前领取总额度，并在真实执行包装退出后归还。等待并发额度的任务同样有界。
 * 虚拟线程实现由可选模块提供ThreadFactory；本类可以在Java17加载，不引用Java21类型。
 */
public final class BoundedThreadTaskDispatcher implements TaskDispatcher {
    public record Capacity(int maximum, int allocated, boolean closed) {}

    private final Object lifecycle = new Object();
    private final ThreadFactory factory;
    private final Semaphore concurrency;
    private final int capacity;
    private final Set<Entry> entries = new HashSet<>();
    private final DispatchCounters counters = new DispatchCounters();
    private boolean closed;

    public BoundedThreadTaskDispatcher(ThreadFactory factory, int concurrency, int queueCapacity) {
        this.factory = Objects.requireNonNull(factory, "factory");
        if (concurrency < 1
                || queueCapacity < 0
                || (long) concurrency + queueCapacity > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid bounded thread capacity");
        }
        this.concurrency = new Semaphore(concurrency, true);
        capacity = concurrency + queueCapacity;
    }

    @Override
    public Future<?> submit(
            Runnable action,
            BooleanSupplier allowedToStart,
            Consumer<Future<?>> registered,
            Consumer<Future<?>> detached,
            Runnable exited) {
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(allowedToStart, "allowedToStart");
        Objects.requireNonNull(registered, "registered");
        Objects.requireNonNull(detached, "detached");
        Objects.requireNonNull(exited, "exited");
        var entry = new Entry();
        synchronized (lifecycle) {
            if (closed || entries.size() == capacity) {
                throw new RejectedExecutionException("Task thread capacity unavailable");
            }
            entries.add(entry);
        }
        try {
            return TaskSubmission.submit(
                    action,
                    () -> !isShutdown() && allowedToStart.getAsBoolean(),
                    registered,
                    detached,
                    () -> {
                        try {
                            exited.run();
                        } finally {
                            entry.withdrawUnstarted();
                        }
                    },
                    counters,
                    entry::launch,
                    entry::evict);
        } catch (RuntimeException | Error failure) {
            entry.withdrawUnstarted();
            throw failure;
        }
    }

    @Override
    public Statistics statistics() {
        synchronized (lifecycle) {
            var observed = counters.snapshot();
            return new Statistics(observed.queued(), observed.running(), entries.size());
        }
    }

    public Capacity capacity() {
        synchronized (lifecycle) {
            return new Capacity(capacity, entries.size(), closed);
        }
    }

    @Override
    public boolean isShutdown() {
        synchronized (lifecycle) {
            return closed;
        }
    }

    @Override
    public void close() {
        List<Entry> pending;
        synchronized (lifecycle) {
            if (closed) return;
            closed = true;
            pending = List.copyOf(entries);
        }
        for (var entry : pending) entry.cancel();
    }

    @Override
    public boolean awaitTermination(long nanos) throws InterruptedException {
        long started = System.nanoTime();
        synchronized (lifecycle) {
            while (!entries.isEmpty()) {
                long remaining = nanos - (System.nanoTime() - started);
                if (remaining <= 0) return false;
                TimeUnit.NANOSECONDS.timedWait(lifecycle, remaining);
            }
            return true;
        }
    }

    private final class Entry {
        private Thread thread;
        private RunnableFuture<?> ticket;
        private boolean launched;

        private void launch(RunnableFuture<?> accepted) {
            synchronized (lifecycle) {
                ticket = accepted;
                if (!entries.contains(this) || closed || accepted.isCancelled()) {
                    accepted.cancel(false);
                    withdrawUnstarted();
                    return;
                }
                var created =
                        Objects.requireNonNull(
                                factory.newThread(this::run), "Thread factory returned null");
                if (created.getState() != Thread.State.NEW) {
                    throw new IllegalArgumentException(
                            "Thread factory must return an unstarted thread");
                }
                if (!entries.contains(this) || accepted.isCancelled()) return;
                thread = created;
                // start失败仍在原submit调用链内报告；不把已接受任务留给以后再创建线程。
                try {
                    thread.start();
                } finally {
                    launched = thread.getState() != Thread.State.NEW;
                }
                if (!launched) throw new RejectedExecutionException("Task thread did not start");
            }
        }

        private void run() {
            boolean acquired = false;
            try {
                if (ticket.isCancelled()) return;
                concurrency.acquire();
                acquired = true;
                ticket.run();
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                ticket.cancel(false);
            } finally {
                if (acquired) concurrency.release();
                synchronized (lifecycle) {
                    entries.remove(this);
                    lifecycle.notifyAll();
                }
            }
        }

        private void evict(RunnableFuture<?> accepted) {
            Thread pending;
            synchronized (lifecycle) {
                pending = accepted.isCancelled() ? thread : null;
            }
            if (pending != null) pending.interrupt();
        }

        private void withdrawUnstarted() {
            synchronized (lifecycle) {
                if (!launched) {
                    entries.remove(this);
                    lifecycle.notifyAll();
                }
            }
        }

        private void cancel() {
            RunnableFuture<?> pending;
            synchronized (lifecycle) {
                pending = ticket;
                if (pending == null) {
                    entries.remove(this);
                    lifecycle.notifyAll();
                }
            }
            if (pending != null) pending.cancel(true);
        }
    }
}
