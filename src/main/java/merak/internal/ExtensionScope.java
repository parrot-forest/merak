package merak.internal;

import merak.ExtensionRegistry;
import java.util.Objects;

/** 仅当前同步调用栈可见，不向宿主自行创建的线程传播。 */
public final class ExtensionScope implements AutoCloseable {
    private static final ThreadLocal<ExtensionRegistry> CURRENT = new ThreadLocal<>();
    private final ExtensionRegistry previous;
    private boolean closed;

    private ExtensionScope(ExtensionRegistry registry) {
        previous = CURRENT.get();
        CURRENT.set(Objects.requireNonNull(registry, "registry"));
    }

    public static ExtensionScope enter(ExtensionRegistry registry) {
        return new ExtensionScope(registry);
    }

    public static ExtensionRegistry current() {
        return CURRENT.get();
    }

    public static void requireGlobalMutation() {
        if (CURRENT.get() != null)
            throw new IllegalStateException(
                    "Global extension registration is not allowed during engine execution");
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        if (previous == null) CURRENT.remove();
        else CURRENT.set(previous);
    }
}
