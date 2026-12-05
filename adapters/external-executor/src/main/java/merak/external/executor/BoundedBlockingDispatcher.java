package merak.external.executor;

import merak.external.*;
import java.util.*;
import java.util.concurrent.*;

/** Shared admission protocol. Implementations supply owned platform or task-per-thread executors. */
public final class BoundedBlockingDispatcher implements BlockingDispatcher {
    private final ExecutorService executor;
    private final ScheduledThreadPoolExecutor timer;
    private final int concurrency, capacity;
    private final ArrayDeque<Entry<?>> queue = new ArrayDeque<>();
    private final Set<Entry<?>> active = new HashSet<>();
    private final CompletableFuture<Void> termination = new CompletableFuture<>();
    private boolean closed;
    private boolean shutdownStarted;

    private BoundedBlockingDispatcher(
            ExecutorService executor, int concurrency, int queueCapacity) {
        if (concurrency < 1 || queueCapacity < 0)
            throw new IllegalArgumentException("Invalid dispatcher capacity");
        this.executor = Objects.requireNonNull(executor);
        this.concurrency = concurrency;
        capacity = queueCapacity;
        timer =
                new ScheduledThreadPoolExecutor(
                        1,
                        r -> {
                            var t = new Thread(r, "merak-external-deadline");
                            t.setDaemon(true);
                            return t;
                        });
        timer.setRemoveOnCancelPolicy(true);
    }

    public static BoundedBlockingDispatcher platform(int concurrency, int queueCapacity) {
        if (concurrency < 1 || queueCapacity < 0)
            throw new IllegalArgumentException("Invalid dispatcher capacity");
        return owned(
                Executors.newFixedThreadPool(
                        concurrency,
                        r -> {
                            var t = new Thread(r, "merak-external-platform");
                            t.setDaemon(true);
                            return t;
                        }),
                concurrency,
                queueCapacity);
    }

    /** Transfers executor ownership. Executor execution must be asynchronous; callers must not submit other work to it. */
    public static BoundedBlockingDispatcher owned(
            ExecutorService executor, int concurrency, int queueCapacity) {
        return new BoundedBlockingDispatcher(executor, concurrency, queueCapacity);
    }

    @Override
    public <T> ExternalCall<T> submit(BlockingCall<T> operation, CallOptions options) {
        Objects.requireNonNull(operation);
        Objects.requireNonNull(options);
        var entry = new Entry<T>(operation);
        synchronized (this) {
            if (closed || (long) active.size() + queue.size() >= (long) concurrency + capacity)
                throw new RejectedExecutionException("External call capacity unavailable");
            queue.addLast(entry);
            entry.timeout =
                    timer.schedule(
                            () ->
                                    entry.stop(
                                            new TimeoutException(
                                                    "External call deadline exceeded")),
                            options.timeout().toNanos(),
                            TimeUnit.NANOSECONDS);
        }
        drain();
        return entry;
    }

    private void drain() {
        List<Entry<?>> dispatch = new ArrayList<>();
        synchronized (this) {
            while (!closed && active.size() < concurrency && !queue.isEmpty()) {
                var entry = queue.removeFirst();
                active.add(entry);
                dispatch.add(entry);
            }
        }
        for (var entry : dispatch) {
            try {
                executor.execute(entry::run);
            } catch (RuntimeException rejected) {
                entry.finish(null, rejected);
            }
        }
    }

    private void release(Entry<?> entry) {
        boolean shutdown;
        synchronized (this) {
            active.remove(entry);
            queue.remove(entry);
            shutdown = closed && active.isEmpty() && queue.isEmpty();
        }
        if (shutdown) shutdownOwnedExecutors();
        else drain();
    }

    private synchronized void shutdownOwnedExecutors() {
        if (shutdownStarted) return;
        shutdownStarted = true;
        executor.shutdown();
        timer.shutdown();
        // A completion callback may still be running on an owned thread after the operation exits.
        var watcher =
                new Thread(
                        () -> {
                            try {
                                while (!executor.awaitTermination(1, TimeUnit.DAYS)) {}
                                while (!timer.awaitTermination(1, TimeUnit.DAYS)) {}
                                termination.complete(null);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                termination.completeExceptionally(interrupted);
                            }
                        },
                        "merak-external-termination");
        watcher.setDaemon(true);
        watcher.start();
    }

    @Override
    public synchronized DispatchSnapshot snapshot() {
        return new DispatchSnapshot(active.size(), queue.size(), concurrency, capacity, closed);
    }

    @Override
    public CompletionStage<Void> termination() {
        return termination.minimalCompletionStage();
    }

    @Override
    public void close() {
        List<Entry<?>> calls;
        synchronized (this) {
            if (closed) return;
            closed = true;
            calls = new ArrayList<>(active);
            calls.addAll(queue);
        }
        calls.forEach(call -> call.stop(new CancellationException("External dispatcher closed")));
        boolean empty;
        synchronized (this) {
            empty = active.isEmpty() && queue.isEmpty();
        }
        if (empty) shutdownOwnedExecutors();
    }

    private final class Entry<T> implements ExternalCall<T> {
        private BlockingCall<T> operation;
        private final CompletableFuture<T> result = new CompletableFuture<>();
        private final CompletableFuture<T> completion = new CompletableFuture<>();
        private final CompletableFuture<Void> settled = new CompletableFuture<>();
        private ScheduledFuture<?> timeout;
        private Thread thread;
        private boolean stopped, ended;
        private Throwable stopReason;

        Entry(BlockingCall<T> operation) {
            this.operation = operation;
        }

        void run() {
            BlockingCall<T> action;
            synchronized (this) {
                if (ended) return;
                thread = Thread.currentThread();
                action = stopped ? null : operation;
            }
            T value = null;
            Throwable failure = null;
            try {
                if (action != null) value = action.call();
                else {
                    synchronized (this) {
                        failure = stopReason;
                    }
                }
            } catch (Throwable error) {
                failure = error;
            } finally {
                finish(value, failure);
            }
        }

        void finish(T value, Throwable error) {
            Throwable resultError;
            synchronized (this) {
                if (ended) return;
                ended = true;
                resultError = stopped ? stopReason : error;
                thread = null;
                operation = null;
                if (timeout != null) timeout.cancel(false);
            }
            release(this);
            if (resultError == null) result.complete(value);
            else result.completeExceptionally(resultError);
            if (error == null) completion.complete(value);
            else completion.completeExceptionally(error);
            settled.complete(null);
        }

        boolean stop(Throwable reason) {
            boolean queued;
            synchronized (BoundedBlockingDispatcher.this) {
                queued = queue.remove(this);
            }
            synchronized (this) {
                if (ended || stopped) return false;
                stopped = true;
                stopReason = reason;
                if (thread != null) thread.interrupt();
            }
            result.completeExceptionally(reason);
            if (queued) finish(null, reason);
            return true;
        }

        @Override
        public CompletionStage<T> result() {
            return result.minimalCompletionStage();
        }

        @Override
        public CompletionStage<T> completion() {
            return completion.minimalCompletionStage();
        }

        @Override
        public CompletionStage<Void> settled() {
            return settled.minimalCompletionStage();
        }

        @Override
        public boolean cancel() {
            return stop(new CancellationException("External call cancelled"));
        }
    }
}
