package merak.internal;

import merak.api.*;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/** 每订阅独立有界邮箱；控制线程只登记/入队，业务观察者始终在专用执行面。 */
final class EventHub implements AutoCloseable {
    private final ThreadPoolExecutor executor;
    private final merak.metrics.Metrics metrics;
    private final int capacity, bufferCapacity;
    private int active;
    private boolean closing;
    private final ThreadLocal<Boolean> executing = ThreadLocal.withInitial(() -> false);
    private final LongAdder published = new LongAdder(),
            historyDrops = new LongAdder(),
            deliveryDrops = new LongAdder(),
            failures = new LongAdder(),
            rejected = new LongAdder();

    EventHub(int threads, int capacity, int bufferCapacity, String name) {
        this(threads, capacity, bufferCapacity, name, merak.metrics.Metrics.create());
    }

    EventHub(
            int threads,
            int capacity,
            int bufferCapacity,
            String name,
            merak.metrics.Metrics metrics) {
        if (threads < 1 || capacity < 1 || bufferCapacity < 1)
            throw new IllegalArgumentException("Observer limits must be positive");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.capacity = capacity;
        this.bufferCapacity = bufferCapacity;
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

    synchronized Mailbox register(
            UUID runId,
            Consumer<RunEvent> observer,
            LongConsumer drops,
            Runnable failure,
            Consumer<Mailbox> detached) {
        Objects.requireNonNull(observer, "observer");
        if (closing || active >= capacity) {
            rejected.increment();
            throw new RejectedExecutionException(
                    "Observer registration limit reached or hub closed");
        }
        active++;
        return new Mailbox(runId, observer, drops, failure, detached);
    }

    void published(boolean droppedHistory) {
        published.increment();
        if (droppedHistory) historyDrops.increment();
    }

    void published(RunEvent event, boolean droppedHistory) {
        published(droppedHistory);
        metrics.onPublishedEvent(event);
    }

    private synchronized void released() {
        active--;
        if (closing && active == 0) executor.shutdown();
    }

    synchronized ObservationStatistics.Events snapshot() {
        return new ObservationStatistics.Events(
                published.sum(),
                historyDrops.sum(),
                deliveryDrops.sum(),
                failures.sum(),
                rejected.sum(),
                active,
                executor.getActiveCount(),
                executor.getQueue().size());
    }

    @Override
    public synchronized void close() {
        closing = true;
        if (active == 0) executor.shutdown();
        else {
            executor.setKeepAliveTime(1, TimeUnit.SECONDS);
            executor.allowCoreThreadTimeOut(true);
        }
    }

    boolean awaitTermination(long nanos) throws InterruptedException {
        return !executing.get() && executor.awaitTermination(nanos, TimeUnit.NANOSECONDS);
    }

    final class Mailbox implements EventSubscription, Runnable {
        private final UUID runId;
        private final Consumer<RunEvent> observer;
        private final LongConsumer onDrops;
        private final Runnable onFailure;
        private final Consumer<Mailbox> detached;
        private final ArrayDeque<RunEvent> queue = new ArrayDeque<>();
        private final AtomicBoolean released = new AtomicBoolean();
        private final LongAdder drops = new LongAdder();
        private boolean ending, stopped, scheduled;

        Mailbox(
                UUID runId,
                Consumer<RunEvent> observer,
                LongConsumer onDrops,
                Runnable onFailure,
                Consumer<Mailbox> detached) {
            this.runId = runId;
            this.observer = observer;
            this.onDrops = onDrops;
            this.onFailure = onFailure;
            this.detached = detached;
        }

        void offer(RunEvent event) {
            boolean failed = false;
            synchronized (this) {
                if (stopped || ending || released.get()) return;
                if (queue.size() == bufferCapacity) {
                    queue.removeFirst();
                    dropped(1);
                }
                queue.addLast(event);
                if (!scheduled) {
                    scheduled = true;
                    try {
                        executor.execute(this);
                    } catch (RuntimeException | Error error) {
                        scheduled = false;
                        stopped = true;
                        dropped(queue.size());
                        queue.clear();
                        failed = true;
                    }
                }
            }
            if (failed) {
                failure();
                release();
            }
        }

        void end() {
            boolean release;
            synchronized (this) {
                ending = true;
                release = !scheduled;
            }
            if (release) release();
        }

        @Override
        public synchronized boolean isClosed() {
            return stopped || released.get();
        }

        @Override
        public long droppedEvents() {
            return drops.sum();
        }

        private void dropped(int count) {
            if (count > 0) {
                drops.add(count);
                deliveryDrops.add(count);
                onDrops.accept(count);
            }
        }

        private void failure() {
            failures.increment();
            onFailure.run();
        }

        private void release() {
            if (released.compareAndSet(false, true)) {
                EventHub.this.released();
                detached.accept(this);
            }
        }

        @Override
        public void close() {
            boolean release;
            synchronized (this) {
                if (stopped || released.get()) return;
                stopped = true;
                dropped(queue.size());
                queue.clear();
                if (scheduled && executor.remove(this)) scheduled = false;
                release = !scheduled;
            }
            if (release) release();
        }

        @Override
        public void run() {
            executing.set(true);
            try (var scope = DiagnosticScope.enter(runId, "observer")) {
                while (true) {
                    RunEvent event;
                    boolean release;
                    synchronized (this) {
                        event = stopped ? null : queue.pollFirst();
                        if (event == null) scheduled = false;
                        release = event == null && (stopped || ending);
                    }
                    if (event == null) {
                        if (release) release();
                        return;
                    }
                    try {
                        observer.accept(event);
                    } catch (Throwable error) {
                        failure();
                    }
                }
            } catch (Throwable error) {
                failure();
                synchronized (this) {
                    stopped = true;
                    scheduled = false;
                    dropped(queue.size());
                    queue.clear();
                }
                release();
            } finally {
                executing.remove();
            }
        }
    }
}
