package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.runtime.dispatch.TaskSubmission;

import java.util.Objects;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** 平台线程资源，登记和真实退出使用共享TaskSubmission；借入池的生命周期仍属于宿主。 */
final class ThreadPoolTaskDispatcher implements TaskDispatcher {
    private final ThreadPoolExecutor executor;
    private final DispatchCounters counters;
    private final boolean owned;
    private final java.util.concurrent.atomic.AtomicBoolean closed =
            new java.util.concurrent.atomic.AtomicBoolean();

    ThreadPoolTaskDispatcher(
            ThreadPoolExecutor executor, DispatchCounters counters, boolean owned) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.counters = Objects.requireNonNull(counters, "counters");
        this.owned = owned;
    }

    @Override
    public Future<?> submit(
            Runnable action,
            BooleanSupplier allowedToStart,
            Consumer<Future<?>> registered,
            Consumer<Future<?>> detached,
            Runnable exited) {
        Objects.requireNonNull(allowedToStart, "allowedToStart");
        if (closed.get())
            throw new java.util.concurrent.RejectedExecutionException("Task dispatcher is closed");
        return TaskSubmission.submit(
                action,
                () -> !closed.get() && allowedToStart.getAsBoolean(),
                registered,
                detached,
                exited,
                counters,
                executor::execute,
                executor::remove);
    }

    long lastRegistration() {
        return counters.lastRegistration();
    }

    boolean awaitingHandoff(long registration) {
        return TaskSubmission.registeredBy(executor.getQueue().peek(), counters, registration);
    }

    @Override
    public Statistics statistics() {
        return counters.snapshot();
    }

    @Override
    public boolean isShutdown() {
        return closed.get() || executor.isShutdown();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true) && owned) {
            for (var dropped : executor.shutdownNow()) {
                if (dropped instanceof Future<?> pending) pending.cancel(false);
            }
        }
    }

    @Override
    public boolean awaitTermination(long nanos) throws InterruptedException {
        return !owned || executor.awaitTermination(nanos, TimeUnit.NANOSECONDS);
    }
}
