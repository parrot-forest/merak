package merak.runtime.virtual;

import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.spi.TaskDispatcher;
import merak.runtime.spi.TaskDispatcherProvider;

import java.lang.reflect.InvocationTargetException;
import java.util.Objects;

/** Java17可安全发现的入口；仅在明确选择虚拟配置且完成JDK检查后加载Java21实现。 */
public final class VirtualTaskDispatcherProvider implements TaskDispatcherProvider {
    @Override
    public Descriptor descriptor() {
        return new Descriptor(SPI_VERSION, ExecutionMode.VIRTUAL, 21);
    }

    @Override
    public TaskDispatcher create(ExecutionProfile profile, String threadName) {
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(threadName, "threadName");
        if (profile.mode() != ExecutionMode.VIRTUAL) {
            throw new IllegalArgumentException(
                    "Virtual provider requires a VIRTUAL execution profile");
        }
        if (Runtime.version().feature() < 21) {
            throw new IllegalStateException("VIRTUAL execution requires Java21 or newer");
        }
        try {
            Class<?> implementation =
                    Class.forName(
                            "merak.runtime.virtual.VirtualThreadImplementation",
                            true,
                            VirtualTaskDispatcherProvider.class.getClassLoader());
            return (TaskDispatcher)
                    implementation
                            .getMethod("create", ExecutionProfile.class, String.class)
                            .invoke(null, profile, threadName);
        } catch (InvocationTargetException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof RuntimeException runtime) throw runtime;
            if (cause instanceof Error error) throw error;
            throw new IllegalStateException("Cannot initialize virtual task dispatcher", cause);
        } catch (ReflectiveOperationException | LinkageError failed) {
            throw new IllegalStateException(
                    "Virtual execution implementation is unavailable", failed);
        }
    }
}
