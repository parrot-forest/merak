package merak.internal;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;

/** 登记与取消使用同一把锁，确保终态发布后不能再提交这个 Job 的工作。 */
final class WorkScope implements AutoCloseable {
    private final ThreadPoolExecutor workers;
    private final WorkCounters counters;
    private final CancellationDispatcher cancellations;
    private final AsyncContinuations asynchronous;
    private final AsyncOperations operations;
    private final Set<AsyncContinuations.Ticket> continuations = new HashSet<>();
    private final Set<CancellationScope> attempts = new HashSet<>();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Set<FutureTask<Void>> tasks = new HashSet<>();

    WorkScope(ThreadPoolExecutor workers) {
        this(workers, new WorkCounters());
    }

    WorkScope(ThreadPoolExecutor workers, WorkCounters counters) {
        this(workers, counters, null);
    }

    WorkScope(
            ThreadPoolExecutor workers,
            WorkCounters counters,
            CancellationDispatcher cancellations) {
        this(workers, counters, cancellations, null);
    }

    WorkScope(
            ThreadPoolExecutor workers,
            WorkCounters counters,
            CancellationDispatcher cancellations,
            AsyncContinuations asynchronous) {
        this(workers, counters, cancellations, asynchronous, null);
    }

    WorkScope(
            ThreadPoolExecutor workers,
            WorkCounters counters,
            CancellationDispatcher cancellations,
            AsyncContinuations asynchronous,
            AsyncOperations operations) {
        this.workers = workers;
        this.counters = counters;
        this.cancellations = cancellations;
        this.asynchronous = asynchronous;
        this.operations = operations;
    }

    synchronized AsyncOperations.Lease openOperation(String category) {
        if (cancelled.get())
            throw new java.util.concurrent.CancellationException("Run already closed");
        if (operations == null)
            throw new IllegalStateException("Async operations require the unified resource budget");
        return operations.acquire(category);
    }

    synchronized CancellationScope newCancellationScope(merak.api.AttemptIdentity attempt) {
        var scope = new CancellationScope(cancellations, attempt, cancelled::get, this::detach);
        if (cancelled.get()) scope.cancel();
        else attempts.add(scope);
        return scope;
    }

    private synchronized void detach(CancellationScope scope) {
        attempts.remove(scope);
    }

    synchronized AsyncContinuations.Ticket continuation(
            Runnable driver, java.util.function.Consumer<Throwable> failure) {
        return continuation(driver, failure, ignored -> null);
    }

    synchronized AsyncContinuations.Ticket continuation(
            Runnable driver,
            java.util.function.Consumer<Throwable> failure,
            java.util.function.LongFunction<ContinuationDeadline> queued) {
        if (cancelled.get())
            throw new java.util.concurrent.CancellationException("Run already closed");
        if (asynchronous == null)
            throw new IllegalStateException("Async execution requires the unified runtime");
        var ticket = asynchronous.open(this, driver, failure, this::detach, queued);
        continuations.add(ticket);
        return ticket;
    }

    private synchronized void detach(AsyncContinuations.Ticket ticket) {
        continuations.remove(ticket);
    }

    boolean workersStopped() {
        return workers.isShutdown();
    }

    CancellationDispatcher cancellationDispatcher() {
        return cancellations;
    }

    synchronized Future<?> submit(Runnable action) {
        return submit(action, false);
    }

    synchronized Future<?> submitContinuation(Runnable action) {
        return submit(action, true);
    }

    private Future<?> submit(Runnable action, boolean continuation) {
        var phase = new java.util.concurrent.atomic.AtomicInteger(-1);
        FutureTask<Void> task =
                new FutureTask<>(action, null) {
                    @Override
                    public void run() {
                        // close可能刚中断上个任务，worker已取走下个任务；先与关闭锁对齐再进入业务。
                        synchronized (WorkScope.this) {
                            if (cancelled.get() && !continuation) {
                                cancel(false);
                                return;
                            }
                        }
                        if (!phase.compareAndSet(0, 1)) return;
                        counters.queued.decrementAndGet();
                        counters.running.incrementAndGet();
                        try {
                            super.run();
                        } finally {
                            phase.set(2);
                            counters.running.decrementAndGet();
                        }
                    }

                    @Override
                    protected void done() {
                        if (phase.compareAndSet(0, 2)) counters.queued.decrementAndGet();
                        synchronized (WorkScope.this) {
                            tasks.remove(this);
                            protectedTasks.remove(this);
                        }
                        workers.remove(this);
                    }
                };
        if (cancelled.get() && !continuation) {
            task.cancel(false);
            return task;
        }
        phase.set(0);
        counters.queued.incrementAndGet();
        tasks.add(task);
        if (continuation) protectedTasks.add(task);
        try {
            workers.execute(task);
        } catch (RuntimeException | Error failure) {
            tasks.remove(task);
            protectedTasks.remove(task);
            task.cancel(false);
            workers.remove(task);
            throw failure;
        }
        return task;
    }

    boolean isCancelled() {
        return cancelled.get();
    }

    private final Set<FutureTask<Void>> protectedTasks = new HashSet<>();

    @Override
    public void close() {
        List<CancellationScope> children;
        List<FutureTask<Void>> pending;
        List<AsyncContinuations.Ticket> suspended;
        synchronized (this) {
            if (!cancelled.compareAndSet(false, true)) return;
            children = List.copyOf(attempts);
            attempts.clear();
            pending = tasks.stream().filter(task -> !protectedTasks.contains(task)).toList();
            tasks.removeAll(pending);
            suspended = List.copyOf(continuations);
        }
        for (var scope : children) scope.cancel();
        for (FutureTask<Void> task : pending) {
            task.cancel(true);
            workers.remove(task);
        }
        suspended.forEach(AsyncContinuations.Ticket::cancel);
    }
}
