package merak.api;

import java.util.UUID;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;

/** Handle for cooperative cancellation and waiting; completion stages cannot mutate engine state. */
public final class JobHandle {
    private final UUID id;
    private final CompletableFuture<MerakJobResult> future;
    private final BooleanSupplier cancel;

    public JobHandle(UUID id, CompletableFuture<MerakJobResult> future, BooleanSupplier cancel) {
        this.id = Objects.requireNonNull(id, "id");
        this.future = Objects.requireNonNull(future, "future");
        this.cancel = Objects.requireNonNull(cancel, "cancel");
    }
    public UUID id() { return id; }
    public CompletionStage<MerakJobResult> completion() { return future.minimalCompletionStage(); }
    public boolean cancel() { return cancel.getAsBoolean(); }
    public MerakJobResult await() throws InterruptedException {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("Engine completion failed", e.getCause());
        }
    }
}
