package merak.runtime.dispatch;

import java.util.Objects;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** 平台与虚拟派发共用的单次执行登记，物理执行栈退出与Future完成分别结算。 */
public final class TaskSubmission {
    private TaskSubmission() {}

    public static Future<?> submit(
            Runnable action,
            BooleanSupplier allowedToStart,
            Consumer<Future<?>> registered,
            Consumer<Future<?>> detached,
            Runnable exited,
            DispatchCounters counters,
            Consumer<RunnableFuture<?>> launcher,
            Consumer<RunnableFuture<?>> evict) {
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(allowedToStart, "allowedToStart");
        Objects.requireNonNull(registered, "registered");
        Objects.requireNonNull(detached, "detached");
        Objects.requireNonNull(exited, "exited");
        Objects.requireNonNull(counters, "counters");
        Objects.requireNonNull(launcher, "launcher");
        Objects.requireNonNull(evict, "evict");
        var ticket = new Ticket(action, allowedToStart, detached, exited, counters, evict);
        counters.enqueued();
        try {
            registered.accept(ticket);
            ticket.submittingThread = Thread.currentThread();
            launcher.accept(ticket);
            if (ticket.inlineAttempted) {
                throw new RejectedExecutionException(
                        "Task executor attempted caller-thread execution");
            }
            return ticket;
        } catch (RuntimeException | Error failure) {
            try {
                ticket.cancel(false);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        } finally {
            ticket.submittingThread = null;
        }
    }

    /** Only queued tickets from this dispatcher can participate in a worker handoff. */
    public static boolean registeredBy(Runnable task, DispatchCounters counters, long registration) {
        return task instanceof Ticket ticket
                && ticket.counters == counters
                && ticket.registration <= registration;
    }

    private static final class Ticket extends FutureTask<Void> {
        private static final int QUEUED = 0;
        private static final int RUNNING = 1;
        private static final int FINISHED = 2;
        private final AtomicInteger phase = new AtomicInteger(QUEUED);
        private final BooleanSupplier allowedToStart;
        private final Consumer<Future<?>> detached;
        private final Runnable exited;
        private final DispatchCounters counters;
        private final long registration;
        private final Consumer<RunnableFuture<?>> evict;
        private volatile Thread submittingThread;
        private volatile boolean inlineAttempted;

        private Ticket(
                Runnable action,
                BooleanSupplier allowedToStart,
                Consumer<Future<?>> detached,
                Runnable exited,
                DispatchCounters counters,
                Consumer<RunnableFuture<?>> evict) {
            super(action, null);
            this.allowedToStart = allowedToStart;
            this.detached = detached;
            this.exited = exited;
            this.counters = counters;
            this.registration = counters.register();
            this.evict = evict;
        }

        @Override
        public void run() {
            if (Thread.currentThread() == submittingThread) {
                inlineAttempted = true;
                cancel(false);
                return;
            }
            try {
                if (!allowedToStart.getAsBoolean()) {
                    cancel(false);
                    return;
                }
            } catch (RuntimeException | Error failure) {
                setException(failure);
                return;
            }
            if (!phase.compareAndSet(QUEUED, RUNNING)) return;
            counters.started();
            try {
                super.run();
            } finally {
                phase.set(FINISHED);
                counters.exited();
                exited.run();
            }
        }

        @Override
        protected void done() {
            boolean neverStarted = phase.compareAndSet(QUEUED, FINISHED);
            if (neverStarted) counters.withdrawn();
            try {
                detached.accept(this);
            } finally {
                try {
                    evict.accept(this);
                } finally {
                    if (neverStarted) exited.run();
                }
            }
        }
    }
}
