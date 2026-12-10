package merak.internal;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** 显式共享单例的整段调用串行化；工厂实例只允许使用一次，不调用业务对象的equals/hashCode。 */
public final class CompilationExtension<T> {
    private final Supplier<? extends T> factory;
    private final T singleton;
    private final java.util.concurrent.locks.ReentrantLock lock;

    private CompilationExtension(Supplier<? extends T> factory, T singleton) {
        this.factory = factory;
        this.singleton = singleton;
        lock = singleton == null ? null : FactoryInstances.sharedLock(singleton);
    }

    public static <T> CompilationExtension<T> factory(Supplier<? extends T> factory) {
        return new CompilationExtension<>(Objects.requireNonNull(factory, "factory"), null);
    }

    public static <T> CompilationExtension<T> singleton(T singleton) {
        return new CompilationExtension<>(null, Objects.requireNonNull(singleton, "singleton"));
    }

    public T instance() {
        if (singleton != null) return singleton;
        T value = Objects.requireNonNull(factory.get(), "Extension factory returned null");
        if (!FactoryInstances.claim(value))
            throw new IllegalStateException("Extension factory reused an instance");
        return value;
    }

    public <R> R use(Function<? super T, ? extends R> operation) {
        if (singleton == null) return operation.apply(instance());
        try {
            lock.lockInterruptibly();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new java.util.concurrent.CancellationException(
                    "Interrupted while waiting for shared compilation extension");
        }
        try {
            return operation.apply(singleton);
        } finally {
            lock.unlock();
        }
    }
}
