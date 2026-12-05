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
        private boolean notified;

        Waiter(Runnable signal) {
            this.signal = signal;
        }
    }

    private final int maxPerRun,
            maxNodes,
            maxActors,
            maxJobs,
            maxWaiters,
            maxAttemptsPerRun,
            maxAttemptRecords;
    private final LinkedHashMap<UUID, Waiter> waiters = new LinkedHashMap<>();
    private final Set<UUID> jobActors = new HashSet<>();
    private int nodes, actors;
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
        maxActors = configuration.maxMaterializedNodes();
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

    synchronized void startJobActor(UUID id) {
        if (closed || jobActors.size() >= maxJobs)
            throw new RejectedExecutionException("Job actor limit reached");
        if (!jobActors.add(id)) throw new IllegalStateException("Job actor already registered");
    }

    synchronized void stopJobActor(UUID id) {
        jobActors.remove(id);
    }

    Lease acquire(UUID id, Runnable signal, java.util.function.Consumer<Lease> detached) {
        Lease lease = null;
        Runnable notify;
        synchronized (this) {
            if (closed) return null;
            var existing = waiters.get(id);
            if (existing != null) existing.notified = false;
            UUID first = waiters.isEmpty() ? null : waiters.keySet().iterator().next();
            if (actors < maxActors && (first == null || first.equals(id))) {
                waiters.remove(id);
                actors++;
                grants++;
                lease = new Lease(detached);
            } else if (existing == null) {
                if (waiters.size() >= maxWaiters) {
                    waitingRejections++;
                    throw new RejectedExecutionException("Actor resource wait limit reached");
                }
                waiters.put(id, new Waiter(signal));
                waits++;
            }
            notify = notifyHead();
        }
        if (notify != null) notify.run();
        return lease;
    }

    void cancelWaiting(UUID id) {
        Runnable notify;
        synchronized (this) {
            waiters.remove(id);
            notify = notifyHead();
        }
        if (notify != null) notify.run();
    }

    private Runnable notifyHead() {
        if (closed || actors >= maxActors || waiters.isEmpty()) return null;
        var first = waiters.values().iterator().next();
        if (first.notified) return null;
        first.notified = true;
        return first.signal;
    }

    private void released() {
        Runnable notify;
        synchronized (this) {
            if (actors < 1) throw new IllegalStateException("Unbalanced actor resource release");
            actors--;
            releases++;
            notify = notifyHead();
        }
        if (notify != null) notify.run();
    }

    synchronized ResourceStatistics snapshot(int materialized) {
        return new ResourceStatistics(
                nodes,
                actors,
                materialized,
                jobActors.size(),
                waiters.size(),
                maxPerRun,
                maxNodes,
                maxActors,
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
    public synchronized void close() {
        closed = true;
        waiters.clear();
        operations.close();
    }

    synchronized void systemTerminated() {
        close();
        jobActors.clear();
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
