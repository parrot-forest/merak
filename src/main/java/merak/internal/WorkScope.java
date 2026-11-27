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
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Set<FutureTask<Void>> tasks = new HashSet<>();

    WorkScope(ThreadPoolExecutor workers) { this.workers = workers; }

    synchronized Future<?> submit(Runnable action) {
        FutureTask<Void> task = new FutureTask<>(action, null) {
            @Override protected void done() {
                synchronized (WorkScope.this) { tasks.remove(this); }
                workers.remove(this);
            }
        };
        if (cancelled.get()) {
            task.cancel(false);
            return task;
        }
        tasks.add(task);
        try { workers.execute(task); }
        catch (RuntimeException failure) {
            tasks.remove(task);
            throw failure;
        }
        return task;
    }

    boolean isCancelled() { return cancelled.get(); }

    @Override public synchronized void close() {
        if (!cancelled.compareAndSet(false, true)) return;
        List<FutureTask<Void>> pending = List.copyOf(tasks);
        tasks.clear();
        for (FutureTask<Void> task : pending) {
            task.cancel(true);
            workers.remove(task);
        }
    }
}
