package merak.internal;

import merak.api.CancellationStatistics;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/** 登记时预留整个动作生命周期容量，取消提交不会转到Actor线程执行。 */
final class CancellationDispatcher implements AutoCloseable {
    private final ThreadPoolExecutor executor;
    private final int capacity;
    private int live;
    private boolean closing;
    private final LongAdder registrations = new LongAdder(),
            rejected = new LongAdder(),
            dispatched = new LongAdder();
    private final LongAdder completed = new LongAdder(), failures = new LongAdder();

    CancellationDispatcher(int threads, int queueCapacity, String name) {
        if (threads < 1 || queueCapacity < 1)
            throw new IllegalArgumentException("Cancellation limits must be positive");
        // 容量不加worker数：动作释放登记后到worker真正退场之间，仍需保证预留的排队空间。
        capacity = queueCapacity;
        var number = new AtomicInteger();
        executor =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(queueCapacity),
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, name + "-" + number.incrementAndGet());
                            thread.setDaemon(true);
                            return thread;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
    }

    synchronized Slot register(Runnable action, UUID runId, String nodeId) {
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(nodeId, "nodeId");
        if (closing || live >= capacity) {
            rejected.increment();
            throw new RejectedExecutionException(
                    "Cancellation registration limit reached or dispatcher closed");
        }
        live++;
        registrations.increment();
        return new Slot(action, runId, nodeId);
    }

    private synchronized void release() {
        live--;
        if (closing && live == 0) executor.shutdown();
    }

    synchronized CancellationStatistics snapshot() {
        return new CancellationStatistics(
                registrations.sum(),
                rejected.sum(),
                dispatched.sum(),
                completed.sum(),
                failures.sum(),
                live,
                executor.getActiveCount(),
                executor.getQueue().size());
    }

    @Override
    public synchronized void close() {
        closing = true;
        if (live == 0) executor.shutdown();
    }

    boolean awaitTermination(long nanos) throws InterruptedException {
        return executor.awaitTermination(nanos, TimeUnit.NANOSECONDS);
    }

    final class Slot {
        private final AtomicInteger phase = new AtomicInteger();
        private final AtomicReference<Runnable> action;
        private final UUID runId;
        private final String nodeId;

        Slot(Runnable action, UUID runId, String nodeId) {
            this.action = new AtomicReference<>(action);
            this.runId = runId;
            this.nodeId = nodeId;
        }

        void dismiss() {
            if (phase.compareAndSet(0, 3)) {
                action.set(null);
                release();
            }
        }

        void cancel() {
            if (!phase.compareAndSet(0, 1)) return;
            dispatched.increment();
            try {
                executor.execute(
                        () -> {
                            try (var scope = DiagnosticScope.enter(runId, nodeId)) {
                                action.getAndSet(null).run();
                                completed.increment();
                            } catch (Throwable failure) {
                                failures.increment();
                            } finally {
                                phase.set(2);
                                release();
                            }
                        });
            } catch (RuntimeException | Error failure) {
                action.set(null);
                failures.increment();
                phase.set(2);
                release();
            }
        }
    }
}
