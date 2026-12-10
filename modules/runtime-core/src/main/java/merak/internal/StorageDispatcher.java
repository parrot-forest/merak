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

    /** 存储写入/读取前取得结果通知，迟到回执发布不再竞争控制容量。 */
    <T, M> void executeNotification(
            UUID runId,
            Supplier<T> operation,
            merak.runtime.spi.CellRef<M> recipient,
            java.util.function.BiFunction<T, Throwable, M> response) {
        java.util.Objects.requireNonNull(operation, "operation");
        java.util.Objects.requireNonNull(response, "response");
        var notification = recipient.reserve();
        try {
            execute(
                    runId,
                    operation,
                    (value, failure) -> {
                        try {
                            notification.publish(response.apply(value, failure));
                        } finally {
                            notification.close();
                        }
                    });
        } catch (RuntimeException | Error failure) {
            notification.close();
            throw failure;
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
