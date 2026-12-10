package merak.internal;

import merak.MerakConfigurator;
import merak.api.ResourceStatistics;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** 共享资源账本，仅做准入与框架唤醒，不执行任务或用户函数。 */
final class RuntimeResourceBudget implements AutoCloseable {
    private static final class Waiter {
        private final Runnable signal;
        private final Runnable retired;
        private boolean notified;

        Waiter(Runnable signal, Runnable retired) {
            this.signal = signal;
            this.retired = retired;
        }
    }

    private final int maxPerRun,
            maxNodes,
            maxNodeCells,
            maxJobs,
            maxWaiters,
            maxAttemptsPerRun,
            maxAttemptRecords;
    private final LinkedHashMap<UUID, Waiter> waiters = new LinkedHashMap<>();
    private final Set<UUID> runCells = new HashSet<>();
    private int nodes, nodeCells;
    private int attemptRecords;
    private long attemptRejections;
    private long nodeRejections, waitingRejections, waits, grants, releases;
    private boolean closed;
    private final AsyncOperations operations;
    private final int maxEventWaitsPerRun, maxEventWaits;
    private int eventWaits;
    private long eventWaitRejections;

    RuntimeResourceBudget(MerakConfigurator configuration) {
        operations =
                new AsyncOperations(
                        configuration.maxInFlightAsyncOperations(),
                        configuration.asyncCategoryLimits());
        maxPerRun = configuration.maxNodesPerRun();
        maxNodes = configuration.maxAdmittedNodes();
        maxNodeCells = configuration.maxMaterializedNodes();
        maxJobs = configuration.maxActiveJobs();
        maxWaiters = configuration.maxResourceWaiters();
        maxAttemptsPerRun = configuration.maxAttemptsPerRun();
        maxAttemptRecords = configuration.maxRetainedAttemptRecords();
        maxEventWaitsPerRun = configuration.maxEventWaitsPerRun();
        maxEventWaits = configuration.maxEventWaits();
    }

    RunResources run(UUID id) {
        return new RunResources(id, this);
    }

    AsyncOperations operations() {
        return operations;
    }

    synchronized void resizeEventWaits(int previous, long next) {
        if (next < 0 || previous < 0 || previous > eventWaits)
            throw new IllegalArgumentException("Invalid event wait reservation");
        if (next > previous
                && (closed
                        || next > maxEventWaitsPerRun
                        || (long) eventWaits - previous + next > maxEventWaits)) {
            eventWaitRejections++;
            throw new RejectedExecutionException("Run or total event wait limit reached");
        }
        eventWaits = (int) (eventWaits - previous + next);
    }

    synchronized void resizeAttemptRecords(int previous, long next) {
        resizeAttemptRecords(previous, next, true);
    }

    synchronized void resizeRecoveryRecords(int previous, long next) {
        resizeAttemptRecords(previous, next, false);
    }

    private void resizeAttemptRecords(int previous, long next, boolean logical) {
        if (next < 0 || previous < 0 || previous > attemptRecords)
            throw new IllegalArgumentException("Invalid attempt record reservation");
        if (next > previous
                && (closed
                        || logical && next > maxAttemptsPerRun
                        || (long) attemptRecords - previous + next > maxAttemptRecords)) {
            attemptRejections++;
            throw new RejectedExecutionException(
                    "Run or total retained attempt record limit reached");
        }
        attemptRecords = (int) (attemptRecords - previous + next);
    }

    synchronized void resizeNodes(int previous, long next) {
        if (next < 0 || previous < 0 || previous > nodes)
            throw new IllegalArgumentException("Invalid node reservation");
        if (next > previous
                && (closed || next > maxPerRun || (long) nodes - previous + next > maxNodes)) {
            nodeRejections++;
            throw new RejectedExecutionException("Run or total admitted node limit reached");
        }
        nodes = (int) (nodes - previous + next);
    }

    synchronized void startRunCell(UUID id) {
        if (closed || runCells.size() >= maxJobs)
            throw new RejectedExecutionException("Run cell limit reached");
        if (!runCells.add(id)) throw new IllegalStateException("Run cell already registered");
    }

    synchronized void stopRunCell(UUID id) {
        runCells.remove(id);
    }

    Lease acquire(
            UUID id,
            Runnable signal,
            Runnable retired,
            java.util.function.Consumer<Lease> detached) {
        java.util.Objects.requireNonNull(signal, "signal");
        java.util.Objects.requireNonNull(retired, "retired");
        Lease lease = null;
        Waiter previous = null;
        boolean retained = false;
        try {
            Runnable notify;
            synchronized (this) {
                if (closed) return null;
                UUID first = waiters.isEmpty() ? null : waiters.keySet().iterator().next();
                if (nodeCells < maxNodeCells && (first == null || first.equals(id))) {
                    previous = waiters.remove(id);
                    nodeCells++;
                    grants++;
                    lease = new Lease(detached);
                } else {
                    if (!waiters.containsKey(id) && waiters.size() >= maxWaiters) {
                        waitingRejections++;
                        throw new RejectedExecutionException(
                                "Node cell resource wait limit reached");
                    }
                    previous = waiters.put(id, new Waiter(signal, retired));
                    retained = true;
                    if (previous == null) waits++;
                }
                notify = notifyHead();
            }
            if (previous != null) previous.retired.run();
            if (notify != null) notify.run();
            return lease;
        } finally {
            if (!retained) retired.run();
        }
    }

    void cancelWaiting(UUID id) {
        Runnable notify;
        Waiter previous;
        synchronized (this) {
            previous = waiters.remove(id);
            notify = notifyHead();
        }
        if (previous != null) previous.retired.run();
        if (notify != null) notify.run();
    }

    private Runnable notifyHead() {
        if (closed || nodeCells >= maxNodeCells || waiters.isEmpty()) return null;
        var first = waiters.values().iterator().next();
        if (first.notified) return null;
        first.notified = true;
        return first.signal;
    }

    private void released() {
        Runnable notify;
        synchronized (this) {
            if (nodeCells < 1)
                throw new IllegalStateException("Unbalanced node cell resource release");
            nodeCells--;
            releases++;
            notify = notifyHead();
        }
        if (notify != null) notify.run();
    }

    synchronized ResourceStatistics snapshot(int materialized) {
        return new ResourceStatistics(
                nodes,
                nodeCells,
                materialized,
                runCells.size(),
                waiters.size(),
                maxPerRun,
                maxNodes,
                maxNodeCells,
                maxJobs,
                maxWaiters,
                nodeRejections,
                waitingRejections,
                waits,
                grants,
                releases,
                closed,
                attemptRecords,
                maxAttemptsPerRun,
                maxAttemptRecords,
                attemptRejections,
                eventWaits,
                maxEventWaitsPerRun,
                maxEventWaits,
                eventWaitRejections);
    }

    @Override
    public void close() {
        java.util.List<Waiter> pending;
        synchronized (this) {
            closed = true;
            pending = java.util.List.copyOf(waiters.values());
            waiters.clear();
            operations.close();
        }
        pending.forEach(waiter -> waiter.retired.run());
    }

    void systemTerminated() {
        close();
        synchronized (this) {
            runCells.clear();
        }
    }

    final class Lease implements AutoCloseable {
        private final AtomicBoolean closed = new AtomicBoolean();
        private final java.util.function.Consumer<Lease> detached;

        Lease(java.util.function.Consumer<Lease> detached) {
            this.detached = detached;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                released();
                detached.accept(this);
            }
        }
    }
}
