package merak.internal;

import merak.api.AsyncStatistics;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** 每异步尝试预留一个续跑登记；控制线程只尝试投递，业务始终在原worker执行。 */
final class AsyncContinuations implements AutoCloseable {
    private enum Phase {
        BUSY,
        IDLE,
        PENDING,
        QUEUED,
        CLOSED
    }

    private final int capacity;
    private final ScheduledThreadPoolExecutor scheduler;
    private final Set<Ticket> tickets = new HashSet<>();
    private final ArrayDeque<Ticket> pending = new ArrayDeque<>();
    private boolean scheduled, closing;
    private long accepted, rejected, resumptions, abandoned;
    private final java.util.Map<merak.runtime.spi.TaskDispatcher, Long> pressureGenerations =
            new java.util.IdentityHashMap<>();

    AsyncContinuations(int capacity, String name) {
        if (capacity < 1) throw new IllegalArgumentException("Async capacity must be positive");
        this.capacity = capacity;
        scheduler =
                new ScheduledThreadPoolExecutor(
                        1,
                        runnable -> {
                            Thread thread = new Thread(runnable, name);
                            thread.setDaemon(true);
                            return thread;
                        });
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    synchronized Ticket open(
            WorkScope scope,
            Runnable driver,
            Consumer<Throwable> failure,
            Consumer<Ticket> detached) {
        return open(scope, driver, failure, detached, ignored -> null);
    }

    synchronized Ticket open(
            WorkScope scope,
            Runnable driver,
            Consumer<Throwable> failure,
            Consumer<Ticket> detached,
            java.util.function.LongFunction<ContinuationDeadline> queued) {
        if (closing || tickets.size() >= capacity) {
            rejected++;
            throw new RejectedExecutionException(
                    "Async operation limit reached or runtime closing");
        }
        var ticket = new Ticket(scope, driver, failure, detached, queued);
        tickets.add(ticket);
        accepted++;
        return ticket;
    }

    private void schedule(long millis) {
        if (scheduled || pending.isEmpty()) return;
        scheduled = true;
        scheduler.schedule(this::drain, millis, TimeUnit.MILLISECONDS);
    }

    private void drain() {
        Ticket ticket;
        synchronized (this) {
            scheduled = false;
            do {
                ticket = pending.poll();
            } while (ticket != null && ticket.phase != Phase.PENDING);
            if (ticket == null) {
                stopIfDrained();
                return;
            }
            ticket.phase = Phase.QUEUED;
        }
        try {
            Ticket selected = ticket;
            ticket.scope.submitContinuation(() -> run(selected));
        } catch (RejectedExecutionException full) {
            if (ticket.scope.dispatcherStopped())
                ticket.abandon(
                        new IllegalStateException(
                                "Worker executor stopped before asynchronous cleanup", full));
            else
                synchronized (this) {
                    if (ticket.phase == Phase.QUEUED) {
                        ticket.phase = Phase.PENDING;
                        pending.add(ticket);
                    }
                    schedule(5);
                }
        } catch (RuntimeException | Error failure) {
            ticket.abandon(failure);
        }
        synchronized (this) {
            schedule(0);
        }
    }

    private void run(Ticket ticket) {
        var deadline = ticket.deadline;
        if (deadline != null) deadline.start(System.nanoTime());
        Runnable driver;
        synchronized (this) {
            if (ticket.phase != Phase.QUEUED) return;
            pressure(ticket.scope.dispatcher());
            ticket.phase = Phase.BUSY;
            ticket.ready = false;
            resumptions++;
            driver = ticket.driver;
        }
        try {
            driver.run();
        } catch (Throwable failure) {
            ticket.abandon(failure);
        } finally {
            ticket.yield();
        }
    }

    private void stopIfDrained() {
        if (closing && tickets.isEmpty()) {
            pending.clear();
            scheduler.shutdown();
            notifyAll();
        }
    }

    synchronized AsyncStatistics snapshot() {
        int waiting = 0, queued = 0;
        for (var ticket : tickets) {
            if (ticket.phase == Phase.IDLE) waiting++;
            if (ticket.phase == Phase.PENDING || ticket.phase == Phase.QUEUED) queued++;
        }
        return new AsyncStatistics(
                capacity,
                tickets.size(),
                waiting,
                queued,
                accepted,
                rejected,
                resumptions,
                abandoned,
                closing);
    }

    private void pressure(merak.runtime.spi.TaskDispatcher dispatcher) {
        pressureGenerations.merge(dispatcher, 1L, Long::sum);
    }

    synchronized long pressureGeneration(merak.runtime.spi.TaskDispatcher dispatcher) {
        return pressureGenerations.getOrDefault(dispatcher, 0L);
    }

    /** 记录整个派发期间的续跑压力；拒绝返回前已退出的续跑也不能丢失。 */
    synchronized boolean hadPressureSince(
            merak.runtime.spi.TaskDispatcher dispatcher, long generation) {
        if (pressureGeneration(dispatcher) != generation) return true;
        for (var ticket : tickets) {
            if (ticket.scope.dispatcher() == dispatcher
                    && (ticket.phase == Phase.PENDING || ticket.phase == Phase.QUEUED)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() {
        List<Ticket> active;
        synchronized (this) {
            closing = true;
            active = List.copyOf(tickets);
            stopIfDrained();
        }
        active.forEach(Ticket::cancel);
    }

    synchronized boolean awaitDrained(long nanos) throws InterruptedException {
        long start = System.nanoTime();
        while (!tickets.isEmpty()) {
            long elapsed = System.nanoTime() - start;
            if (elapsed < 0 || elapsed >= nanos) return false;
            TimeUnit.NANOSECONDS.timedWait(this, nanos - elapsed);
        }
        return true;
    }

    void forceClose() {
        List<Ticket> active;
        synchronized (this) {
            closing = true;
            active = List.copyOf(tickets);
        }
        active.forEach(
                ticket ->
                        ticket.abandon(
                                new IllegalStateException(
                                        "Async cleanup did not drain within the close budget")));
        scheduler.shutdownNow();
    }

    boolean awaitTermination(long nanos) throws InterruptedException {
        return scheduler.awaitTermination(nanos, TimeUnit.NANOSECONDS);
    }

    final class Ticket implements AutoCloseable {
        private final WorkScope scope;
        private Runnable driver;
        private Consumer<Throwable> failure;
        private Consumer<Ticket> detached;
        private java.util.function.LongFunction<ContinuationDeadline> queued;
        private volatile ContinuationDeadline deadline;
        private Phase phase = Phase.BUSY;
        private boolean ready, cancelled, abandoning;

        Ticket(
                WorkScope scope,
                Runnable driver,
                Consumer<Throwable> failure,
                Consumer<Ticket> detached,
                java.util.function.LongFunction<ContinuationDeadline> queued) {
            this.scope = scope;
            this.driver = driver;
            this.failure = failure;
            this.detached = detached;
            this.queued = queued;
        }

        void wake() {
            synchronized (AsyncContinuations.this) {
                if (phase == Phase.CLOSED) return;
                if (!ready && !cancelled) deadline = queued.apply(System.nanoTime());
                ready = true;
                enqueue();
            }
        }

        void cancel() {
            synchronized (AsyncContinuations.this) {
                if (phase == Phase.CLOSED) return;
                var waiting = deadline;
                if (waiting != null) waiting.cancel();
                cancelled = true;
                ready = true;
                enqueue();
            }
        }

        boolean cancelled() {
            synchronized (AsyncContinuations.this) {
                return cancelled;
            }
        }

        ContinuationDeadline deadline() {
            return deadline;
        }

        void yield() {
            synchronized (AsyncContinuations.this) {
                if (phase != Phase.BUSY) return;
                phase = Phase.IDLE;
                enqueue();
            }
        }

        private void enqueue() {
            if (phase == Phase.IDLE && ready) {
                phase = Phase.PENDING;
                pressure(scope.dispatcher());
                pending.add(this);
                schedule(0);
            }
        }

        private void abandon(Throwable cause) {
            Consumer<Throwable> recipient;
            synchronized (AsyncContinuations.this) {
                if (phase == Phase.CLOSED || abandoning) return;
                abandoning = true;
                abandoned++;
                recipient = failure;
            }
            try {
                recipient.accept(cause);
            } finally {
                close();
            }
        }

        @Override
        public void close() {
            Consumer<Ticket> recipient;
            synchronized (AsyncContinuations.this) {
                if (phase == Phase.CLOSED) return;
                if (phase == Phase.PENDING || phase == Phase.QUEUED) pressure(scope.dispatcher());
                phase = Phase.CLOSED;
                tickets.remove(this);
                pending.remove(this);
                var waiting = deadline;
                if (waiting != null) waiting.cancel();
                driver = null;
                failure = null;
                queued = null;
                deadline = null;
                recipient = detached;
                detached = null;
                stopIfDrained();
                AsyncContinuations.this.notifyAll();
            }
            recipient.accept(this);
        }
    }
}
