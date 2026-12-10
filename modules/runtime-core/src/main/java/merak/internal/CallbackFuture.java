package merak.internal;

import merak.metrics.Metrics;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.*;

/** 公共视图自己的Future；默认延续均在有界业务回调面执行，不能改写内部结果。 */
final class CallbackFuture<T> extends CompletableFuture<T> {
    private final BoundedDispatcher callbacks;
    private final UUID runId;
    private final Metrics metrics;

    CallbackFuture(BoundedDispatcher callbacks, UUID runId, Metrics metrics) {
        this.callbacks = callbacks;
        this.runId = runId;
        this.metrics = metrics;
    }

    @Override
    public Executor defaultExecutor() {
        return action -> callbacks.execute(runId, "callback", action);
    }

    @Override
    public <U> CompletableFuture<U> newIncompleteFuture() {
        return new CallbackFuture<>(callbacks, runId, metrics);
    }

    private <U> CompletableFuture<U> reserved(Function<Executor, CompletableFuture<U>> operation) {
        var slot = callbacks.reserve(runId, "callback");
        try {
            var child = operation.apply(slot);
            if (child instanceof CallbackFuture<?> isolated) {
                isolated.internalWhenComplete((value, error) -> slot.dismiss());
                return child;
            }
            // Either等JDK优化路径可能用另一输入的newIncompleteFuture，需重新包装普通Future。
            var isolated = new CallbackFuture<U>(callbacks, runId, metrics);
            child.whenComplete(
                    (value, error) -> {
                        slot.dismiss();
                        if (error == null) isolated.complete(value);
                        else isolated.completeExceptionally(error);
                    });
            return isolated;
        } catch (RuntimeException | Error failure) {
            slot.dismiss();
            throw failure;
        }
    }

    void internalWhenComplete(BiConsumer<? super T, ? super Throwable> action) {
        super.whenComplete(action);
    }

    private <R> R invoke(Supplier<R> action) {
        try (var scope = DiagnosticScope.enter(runId, "callback")) {
            return action.get();
        } catch (RuntimeException | Error failure) {
            metrics.onCallbackFailure();
            throw failure;
        }
    }

    private <A, R> Function<A, R> function(Function<? super A, ? extends R> fn) {
        Objects.requireNonNull(fn, "function");
        return value -> invoke(() -> fn.apply(value));
    }

    private <A> Consumer<A> consumer(Consumer<? super A> action) {
        Objects.requireNonNull(action, "action");
        return value ->
                invoke(
                        () -> {
                            action.accept(value);
                            return null;
                        });
    }

    private Runnable action(Runnable action) {
        Objects.requireNonNull(action, "action");
        return () ->
                invoke(
                        () -> {
                            action.run();
                            return null;
                        });
    }

    private <A, B, R> BiFunction<A, B, R> biFunction(
            BiFunction<? super A, ? super B, ? extends R> fn) {
        Objects.requireNonNull(fn, "function");
        return (a, b) -> invoke(() -> fn.apply(a, b));
    }

    private <A, B> BiConsumer<A, B> biConsumer(BiConsumer<? super A, ? super B> action) {
        Objects.requireNonNull(action, "action");
        return (a, b) ->
                invoke(
                        () -> {
                            action.accept(a, b);
                            return null;
                        });
    }

    @Override
    public <U> CompletableFuture<U> thenApply(Function<? super T, ? extends U> fn) {
        return reserved(executor -> super.thenApplyAsync(function(fn), executor));
    }

    @Override
    public <U> CompletableFuture<U> thenApplyAsync(Function<? super T, ? extends U> fn) {
        return thenApply(fn);
    }

    @Override
    public CompletableFuture<Void> thenAccept(Consumer<? super T> action) {
        return reserved(executor -> super.thenAcceptAsync(consumer(action), executor));
    }

    @Override
    public CompletableFuture<Void> thenAcceptAsync(Consumer<? super T> action) {
        return thenAccept(action);
    }

    @Override
    public CompletableFuture<Void> thenRun(Runnable action) {
        return reserved(executor -> super.thenRunAsync(action(action), executor));
    }

    @Override
    public CompletableFuture<Void> thenRunAsync(Runnable action) {
        return thenRun(action);
    }

    @Override
    public <U, V> CompletableFuture<V> thenCombine(
            CompletionStage<? extends U> other, BiFunction<? super T, ? super U, ? extends V> fn) {
        return reserved(executor -> super.thenCombineAsync(other, biFunction(fn), executor));
    }

    @Override
    public <U, V> CompletableFuture<V> thenCombineAsync(
            CompletionStage<? extends U> other, BiFunction<? super T, ? super U, ? extends V> fn) {
        return thenCombine(other, fn);
    }

    @Override
    public <U> CompletableFuture<Void> thenAcceptBoth(
            CompletionStage<? extends U> other, BiConsumer<? super T, ? super U> action) {
        return reserved(executor -> super.thenAcceptBothAsync(other, biConsumer(action), executor));
    }

    @Override
    public <U> CompletableFuture<Void> thenAcceptBothAsync(
            CompletionStage<? extends U> other, BiConsumer<? super T, ? super U> action) {
        return thenAcceptBoth(other, action);
    }

    @Override
    public CompletableFuture<Void> runAfterBoth(CompletionStage<?> other, Runnable action) {
        return reserved(executor -> super.runAfterBothAsync(other, action(action), executor));
    }

    @Override
    public CompletableFuture<Void> runAfterBothAsync(CompletionStage<?> other, Runnable action) {
        return runAfterBoth(other, action);
    }

    @Override
    public <U> CompletableFuture<U> applyToEither(
            CompletionStage<? extends T> other, Function<? super T, U> fn) {
        return reserved(executor -> super.applyToEitherAsync(other, function(fn), executor));
    }

    @Override
    public <U> CompletableFuture<U> applyToEitherAsync(
            CompletionStage<? extends T> other, Function<? super T, U> fn) {
        return applyToEither(other, fn);
    }

    @Override
    public CompletableFuture<Void> acceptEither(
            CompletionStage<? extends T> other, Consumer<? super T> action) {
        return reserved(executor -> super.acceptEitherAsync(other, consumer(action), executor));
    }

    @Override
    public CompletableFuture<Void> acceptEitherAsync(
            CompletionStage<? extends T> other, Consumer<? super T> action) {
        return acceptEither(other, action);
    }

    @Override
    public CompletableFuture<Void> runAfterEither(CompletionStage<?> other, Runnable action) {
        return reserved(executor -> super.runAfterEitherAsync(other, action(action), executor));
    }

    @Override
    public CompletableFuture<Void> runAfterEitherAsync(CompletionStage<?> other, Runnable action) {
        return runAfterEither(other, action);
    }

    @Override
    public <U> CompletableFuture<U> thenCompose(
            Function<? super T, ? extends CompletionStage<U>> fn) {
        return reserved(executor -> super.thenComposeAsync(function(fn), executor));
    }

    @Override
    public <U> CompletableFuture<U> thenComposeAsync(
            Function<? super T, ? extends CompletionStage<U>> fn) {
        return thenCompose(fn);
    }

    @Override
    public <U> CompletableFuture<U> handle(BiFunction<? super T, Throwable, ? extends U> fn) {
        return reserved(executor -> super.handleAsync(biFunction(fn), executor));
    }

    @Override
    public <U> CompletableFuture<U> handleAsync(BiFunction<? super T, Throwable, ? extends U> fn) {
        return handle(fn);
    }

    @Override
    public CompletableFuture<T> whenComplete(BiConsumer<? super T, ? super Throwable> action) {
        return reserved(executor -> super.whenCompleteAsync(biConsumer(action), executor));
    }

    @Override
    public CompletableFuture<T> whenCompleteAsync(BiConsumer<? super T, ? super Throwable> action) {
        return whenComplete(action);
    }

    @Override
    public CompletableFuture<T> exceptionally(Function<Throwable, ? extends T> fn) {
        return reserved(executor -> super.exceptionallyAsync(function(fn), executor));
    }

    @Override
    public CompletableFuture<T> exceptionallyAsync(Function<Throwable, ? extends T> fn) {
        return exceptionally(fn);
    }

    @Override
    public CompletableFuture<T> exceptionallyCompose(
            Function<Throwable, ? extends CompletionStage<T>> fn) {
        return reserved(executor -> super.exceptionallyComposeAsync(function(fn), executor));
    }

    @Override
    public CompletableFuture<T> exceptionallyComposeAsync(
            Function<Throwable, ? extends CompletionStage<T>> fn) {
        return exceptionallyCompose(fn);
    }

    @Override
    public CompletableFuture<T> copy() {
        return thenApply(Function.identity());
    }

    @Override
    public CompletionStage<T> minimalCompletionStage() {
        return copy();
    }
}
