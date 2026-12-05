package merak.internal;

import merak.api.ObservationStatistics;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/** 在登记时预留容量，完成后只做非阻塞入队；关闭后排空已有登记。 */
final class BoundedDispatcher implements AutoCloseable {
    private final ThreadPoolExecutor executor;
    private final int capacity;
    private int reserved;
    private boolean closing;
    private final ThreadLocal<Boolean> executing = ThreadLocal.withInitial(() -> false);
    private final LongAdder accepted = new LongAdder(),
            rejected = new LongAdder(),
            completed = new LongAdder(),
            failed = new LongAdder();

    BoundedDispatcher(int threads, int capacity, String name) {
        if (threads < 1 || capacity < 1)
            throw new IllegalArgumentException("Dispatcher limits must be positive");
        this.capacity = capacity;
        var number = new AtomicInteger();
        executor =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(capacity),
                        action -> {
                            var thread = new Thread(action, name + "-" + number.incrementAndGet());
                            thread.setDaemon(true);
                            return thread;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
    }

    synchronized Reservation reserve(UUID runId, String phase) {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(phase, "phase");
        if (closing || reserved >= capacity) {
            rejected.increment();
            throw new RejectedExecutionException(
                    "Observation capacity reached or dispatcher closed");
        }
        reserved++;
        accepted.increment();
        return new Reservation(runId, phase);
    }

    void execute(UUID runId, String phase, Runnable action) {
        Objects.requireNonNull(action, "action");
        reserve(runId, phase).execute(action);
    }

    private synchronized void release() {
        reserved--;
        if (closing && reserved == 0) executor.shutdown();
    }

    synchronized ObservationStatistics.Dispatch snapshot() {
        return new ObservationStatistics.Dispatch(
                accepted.sum(),
                rejected.sum(),
                completed.sum(),
                failed.sum(),
                reserved,
                executor.getActiveCount(),
                executor.getQueue().size());
    }

    @Override
    public synchronized void close() {
        closing = true;
        if (reserved == 0) executor.shutdown();
        else {
            executor.setKeepAliveTime(1, TimeUnit.SECONDS);
            executor.allowCoreThreadTimeOut(true);
        }
    }

    boolean awaitTermination(long nanos) throws InterruptedException {
        return !executing.get() && executor.awaitTermination(nanos, TimeUnit.NANOSECONDS);
    }

    final class Reservation implements Executor {
        private final AtomicInteger state = new AtomicInteger();
        private final UUID runId;
        private final String phase;

        Reservation(UUID runId, String phase) {
            this.runId = runId;
            this.phase = phase;
        }

        void dismiss() {
            if (state.compareAndSet(0, 3)) release();
        }

        @Override
        public void execute(Runnable action) {
            Objects.requireNonNull(action, "action");
            if (!state.compareAndSet(0, 1)) return;
            try {
                executor.execute(
                        () -> {
                            executing.set(true);
                            try (var scope = DiagnosticScope.enter(runId, phase)) {
                                action.run();
                                completed.increment();
                            } catch (Throwable failure) {
                                failed.increment();
                            } finally {
                                state.set(2);
                                release();
                                executing.remove();
                            }
                        });
            } catch (RuntimeException | Error failure) {
                failed.increment();
                state.set(2);
                release();
                throw failure;
            }
        }
    }
}
