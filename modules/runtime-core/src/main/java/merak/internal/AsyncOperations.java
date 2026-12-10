package merak.internal;

import merak.api.AsyncOperationStatistics;
import merak.api.AsyncTask;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.RejectedExecutionException;

/** 仅保留有界额度和类别，不持有运行、Task、上下文或业务载荷。 */
final class AsyncOperations implements AutoCloseable {
    private final int capacity;
    private final Map<String, Integer> limits, counts = new HashMap<>();
    private final Set<Lease> live = new HashSet<>();
    private long accepted, rejected, completed, acknowledged, abandoned;
    private int pending;
    private boolean closed;

    AsyncOperations(int capacity, Map<String, Integer> limits) {
        if (capacity < 1) throw new IllegalArgumentException("Async capacity must be positive");
        this.capacity = capacity;
        this.limits = Map.copyOf(limits);
        this.limits.forEach(
                (category, limit) -> {
                    AsyncTask.validateOperationCategory(category);
                    if (limit < 1)
                        throw new IllegalArgumentException("Async category limit must be positive");
                });
    }

    synchronized Lease acquire(String category) {
        AsyncTask.validateOperationCategory(category);
        int count = counts.getOrDefault(category, 0);
        if (closed || live.size() >= capacity || count >= limits.getOrDefault(category, capacity)) {
            rejected++;
            throw new RejectedExecutionException(
                    "Async in-flight operation limit reached: " + category);
        }
        var lease = new Lease(category);
        live.add(lease);
        counts.put(category, count + 1);
        accepted++;
        return lease;
    }

    synchronized AsyncOperationStatistics snapshot() {
        return new AsyncOperationStatistics(
                capacity,
                live.size(),
                pending,
                limits,
                counts,
                accepted,
                rejected,
                completed,
                acknowledged,
                abandoned,
                closed);
    }

    private boolean release(Lease lease) {
        if (!live.remove(lease)) return false;
        lease.confirmed = true;
        counts.compute(lease.category, (key, count) -> count == 1 ? null : count - 1);
        if (lease.cancellationPending) pending--;
        return true;
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        abandoned += live.size();
        live.clear();
        counts.clear();
        pending = 0;
    }

    record Confirmation(boolean completed, boolean cancellationAcknowledged) {}

    final class Lease {
        private final String category;
        private boolean cancellationPending;
        private boolean confirmed;

        Lease(String category) {
            this.category = category;
        }

        private boolean cancellationAcknowledged;

        boolean confirmed() {
            synchronized (AsyncOperations.this) {
                return confirmed;
            }
        }

        boolean cancellationAcknowledged() {
            synchronized (AsyncOperations.this) {
                return cancellationAcknowledged;
            }
        }

        Confirmation confirmation() {
            synchronized (AsyncOperations.this) {
                return new Confirmation(confirmed, cancellationAcknowledged);
            }
        }

        void requestCancellation() {
            synchronized (AsyncOperations.this) {
                if (live.contains(this) && !cancellationPending) {
                    cancellationPending = true;
                    pending++;
                }
            }
        }

        boolean acknowledgeCancellation() {
            synchronized (AsyncOperations.this) {
                if (!release(this)) return false;
                cancellationAcknowledged = true;
                acknowledged++;
                return true;
            }
        }

        void complete(Throwable failure) {
            var seen =
                    java.util.Collections.newSetFromMap(
                            new java.util.IdentityHashMap<Throwable, Boolean>());
            while ((failure instanceof java.util.concurrent.CompletionException
                            || failure instanceof java.util.concurrent.ExecutionException)
                    && seen.add(failure)
                    && failure.getCause() != null) failure = failure.getCause();
            if (failure instanceof CancellationException
                    || failure instanceof merak.api.UncertainAsyncOperationException) {
                requestCancellation();
                return;
            }
            synchronized (AsyncOperations.this) {
                if (release(this)) completed++;
            }
        }
    }
}
