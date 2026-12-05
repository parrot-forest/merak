package merak.internal;

import merak.metrics.Metrics;
import java.util.UUID;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** 每运行预留首个结果视图；后续观察者另行准入，内部结果始终独立保存。 */
final class CompletionViews<T> implements Supplier<CompletionStage<T>> {
    private final CompletableFuture<T> canonical;
    private final BoundedDispatcher publications, callbacks;
    private final UUID runId;
    private final Metrics metrics;
    private final CallbackFuture<T> first;
    private final AtomicBoolean claimed = new AtomicBoolean();

    CompletionViews(
            CompletableFuture<T> canonical,
            UUID runId,
            BoundedDispatcher publications,
            BoundedDispatcher callbacks,
            Metrics metrics) {
        this.canonical = Objects.requireNonNull(canonical, "canonical");
        this.runId = Objects.requireNonNull(runId, "runId");
        this.publications = Objects.requireNonNull(publications, "publications");
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        first = create(false);
    }

    @Override
    public CompletionStage<T> get() {
        return claimed.compareAndSet(false, true) ? first : create(true);
    }

    private CallbackFuture<T> create(boolean directIfReady) {
        var view = new CallbackFuture<T>(callbacks, runId, metrics);
        if (directIfReady && canonical.isDone()) {
            canonical.whenComplete(
                    (value, failure) -> {
                        if (failure == null) view.complete(value);
                        else view.completeExceptionally(failure);
                    });
            return view;
        }
        var slot = publications.reserve(runId, "completion");
        canonical.whenComplete(
                (value, failure) ->
                        slot.execute(
                                () -> {
                                    if (failure == null) view.complete(value);
                                    else view.completeExceptionally(failure);
                                }));
        return view;
    }
}
