package merak.runtime.dispatch;

import merak.runtime.spi.TaskDispatcher;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** 只计经本派发器登记的任务，借入执行器时不混入宿主其它任务。 */
public final class DispatchCounters {
    private final AtomicInteger queued = new AtomicInteger();
    private final AtomicInteger running = new AtomicInteger();

    public int queuedCount() {
        return queued.get();
    }

    public int runningCount() {
        return running.get();
    }

    public TaskDispatcher.Statistics snapshot() {
        int observedQueued = queued.get();
        int observedRunning = running.get();
        return new TaskDispatcher.Statistics(
                observedQueued, observedRunning, Math.addExact(observedQueued, observedRunning));
    }

    private final AtomicLong registrations = new AtomicLong();

    long register() {
        return registrations.incrementAndGet();
    }

    public long lastRegistration() {
        return registrations.get();
    }

    void enqueued() {
        queued.incrementAndGet();
    }

    void started() {
        queued.decrementAndGet();
        running.incrementAndGet();
    }

    void withdrawn() {
        queued.decrementAndGet();
    }

    void exited() {
        running.decrementAndGet();
    }
}
