package merak.internal;

import merak.store.DurabilityOptions;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/** Capacity is reserved before enqueueing; store implementations never run on actor threads. */
final class StorageDispatcher implements AutoCloseable {
    final DurabilityOptions options;
    private final BoundedDispatcher dispatcher;
    private final merak.metrics.Metrics metrics;

    StorageDispatcher(DurabilityOptions options, String name, merak.metrics.Metrics metrics) {
        this.options = options;
        this.metrics = metrics;
        dispatcher = new BoundedDispatcher(options.threads(), options.queueCapacity(), name);
    }

    <T> void execute(UUID runId, Supplier<T> operation, BiConsumer<T, Throwable> completed) {
        long queued = System.nanoTime();
        try {
            dispatcher.execute(
                    runId,
                    "storage",
                    () -> {
                        long started = System.nanoTime();
                        metrics.onStorageStart(started - queued);
                        T value = null;
                        Throwable failure = null;
                        try {
                            value = operation.get();
                        } catch (Throwable error) {
                            failure = error;
                        }
                        metrics.onStorageFinish(System.nanoTime() - started, failure);
                        completed.accept(value, failure);
                    });
            metrics.onStorageAccepted();
        } catch (java.util.concurrent.RejectedExecutionException full) {
            metrics.onStorageRejected();
            throw full;
        }
    }

    merak.api.ObservationStatistics.Dispatch snapshot() {
        return dispatcher.snapshot();
    }

    boolean awaitTermination(long nanos) throws InterruptedException {
        return dispatcher.awaitTermination(nanos);
    }

    @Override
    public void close() {
        dispatcher.close();
    }
}
