package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/** 登记与取消使用同一把锁，确保终态发布后不能再提交这个 Job 的工作。 */
final class WorkScope implements AutoCloseable {
    private final TaskDispatcher dispatcher;
    private final java.util.Map<String, TaskDispatcher> profiles;
    private final java.util.Map<String, WorkScope> executionScopes = new java.util.HashMap<>();
    private final CancellationDispatcher cancellations;
    private final AsyncContinuations asynchronous;
    private final AsyncOperations operations;
    private final Set<AsyncContinuations.Ticket> continuations = new HashSet<>();
    private final Set<CancellationScope> attempts = new HashSet<>();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Set<Future<?>> tasks = new HashSet<>();

    /** 编译作用域不使用attempt服务；执行作用域必须传入对应共享服务。 */
    WorkScope(
            TaskDispatcher dispatcher,
            java.util.Map<String, TaskDispatcher> profiles,
            CancellationDispatcher cancellations,
            AsyncContinuations asynchronous,
            AsyncOperations operations) {
        this.dispatcher = java.util.Objects.requireNonNull(dispatcher, "dispatcher");
        this.profiles =
                java.util.Map.copyOf(java.util.Objects.requireNonNull(profiles, "profiles"));
        this.cancellations = cancellations;
        this.asynchronous = asynchronous;
        this.operations = operations;
    }

    synchronized WorkScope executionProfile(String id) {
        if (id == null) return this;
        var selected = profiles.get(id);
        if (selected == null)
            throw new IllegalArgumentException("Unknown execution profile: " + id);
        if (selected == dispatcher) return this;
        if (cancelled.get())
            throw new java.util.concurrent.CancellationException("Run already closed");
        return executionScopes.computeIfAbsent(
                id,
                key -> new WorkScope(selected, profiles, cancellations, asynchronous, operations));
    }

    TaskDispatcher dispatcher() {
        return dispatcher;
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

    // A completed node can notify its owner before its worker takes the next queued task.
    // Never retain another run's task after it leaves the executor queue.
    private volatile java.lang.ref.WeakReference<Runnable> handoff;

    void noteWorkerCompletion() {
        if (dispatcher instanceof ThreadPoolTaskDispatcher pool) {
            Runnable head = pool.queueHead();
            handoff = head == null ? null : new java.lang.ref.WeakReference<>(head);
        }
    }

    boolean awaitingWorkerHandoff() {
        var previous = handoff;
        if (previous == null) return false;
        Runnable head = previous.get();
        return head != null && ((ThreadPoolTaskDispatcher) dispatcher).queueHead() == head;
    }

    boolean dispatcherStopped() {
        return dispatcher.isShutdown();
    }

    long continuationPressureGeneration() {
        return asynchronous == null ? 0 : asynchronous.pressureGeneration(dispatcher);
    }

    boolean hadContinuationPressureSince(long generation) {
        return asynchronous != null && asynchronous.hadPressureSince(dispatcher, generation);
    }

    CancellationDispatcher cancellationDispatcher() {
        return cancellations;
    }

    synchronized Future<?> submit(Runnable action) {
        return submit(action, false, () -> {});
    }

    /** exited在未开始即撤回或真实调用栈退出时执行，不能由Future取消视图提前触发。 */
    synchronized Future<?> submit(Runnable action, Runnable exited) {
        return submit(action, false, exited);
    }

    <T> Future<?> submitNotification(
            merak.runtime.spi.CellRef<T> recipient, java.util.function.Supplier<T> operation) {
        java.util.Objects.requireNonNull(operation, "operation");
        var notification = recipient.reserve();
        return submitReserved(notification, operation);
    }

    <T> Future<?> submitReserved(
            merak.runtime.spi.CellNotification<T> notification,
            java.util.function.Supplier<T> operation) {
        java.util.Objects.requireNonNull(notification, "notification");
        java.util.Objects.requireNonNull(operation, "operation");
        try {
            return submit(() -> notification.publish(operation.get()), notification::close);
        } catch (RuntimeException | Error failure) {
            notification.close();
            throw failure;
        }
    }

    synchronized Future<?> submitContinuation(Runnable action) {
        return submit(action, true, () -> {});
    }

    private Future<?> submit(Runnable action, boolean continuation, Runnable exited) {
        java.util.Objects.requireNonNull(action, "action");
        java.util.Objects.requireNonNull(exited, "exited");
        if (cancelled.get() && !continuation) {
            var rejected = new java.util.concurrent.CompletableFuture<Void>();
            rejected.cancel(false);
            exited.run();
            return rejected;
        }
        return dispatcher.submit(
                action,
                () -> {
                    synchronized (WorkScope.this) {
                        return !cancelled.get() || continuation;
                    }
                },
                ticket -> {
                    tasks.add(ticket);
                    if (continuation) protectedTasks.add(ticket);
                },
                this::detach,
                exited);
    }

    private synchronized void detach(Future<?> ticket) {
        tasks.remove(ticket);
        protectedTasks.remove(ticket);
    }

    boolean isCancelled() {
        return cancelled.get();
    }

    private final Set<Future<?>> protectedTasks = new HashSet<>();

    @Override
    public void close() {
        List<CancellationScope> children;
        List<WorkScope> executionChildren;
        List<Future<?>> pending;
        List<AsyncContinuations.Ticket> suspended;
        synchronized (this) {
            if (!cancelled.compareAndSet(false, true)) return;
            executionChildren = List.copyOf(executionScopes.values());
            executionScopes.clear();
            children = List.copyOf(attempts);
            attempts.clear();
            pending = tasks.stream().filter(task -> !protectedTasks.contains(task)).toList();
            tasks.removeAll(pending);
            suspended = List.copyOf(continuations);
        }
        for (var scope : executionChildren) scope.close();
        for (var scope : children) scope.cancel();
        for (Future<?> task : pending) {
            task.cancel(true);
        }
        suspended.forEach(AsyncContinuations.Ticket::cancel);
    }
}
