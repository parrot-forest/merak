package merak.graph;

import merak.api.Task;
import merak.api.Values;

import java.util.Map;
import java.util.Objects;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** Explicit engine-independent task registry. Factories receive immutable node task configuration. */
public final class TaskRegistry {
    public enum ResolutionFailure {
        UNKNOWN_TYPE,
        UNKNOWN_VERSION
    }

    public static final class ResolutionException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;
        private final ResolutionFailure reason;

        ResolutionException(ResolutionFailure reason) {
            super("Task resolution failed: " + reason);
            this.reason = reason;
        }

        public ResolutionFailure reason() {
            return reason;
        }
    }

    private record Registration(
            TaskDescriptor descriptor,
            Function<Values, ? extends Task> factory,
            FanOutDefinition composition) {}

    private final AtomicReference<Map<TaskReference, Registration>> registrations;
    private final boolean readOnly;

    public TaskRegistry() {
        this(Map.of(), false);
    }

    private TaskRegistry(Map<TaskReference, Registration> state, boolean readOnly) {
        registrations = new AtomicReference<>(state);
        this.readOnly = readOnly;
    }

    private void writable() {
        if (readOnly) throw new UnsupportedOperationException("Registry snapshot is read-only");
    }

    public TaskRegistry registerVersion(
            TaskDescriptor descriptor, Function<Values, ? extends Task> factory) {
        return register(descriptor, factory, null);
    }

    /**
     * 注册一个宿主冻结的组合能力。工厂通过原FanOutRequest启动内部图；模型只需引用
     * 此公开任务及配置，不获得内部任务的直接调用权限。注册/编译均不执行工厂。
     */
    public TaskRegistry registerComposedVersion(
            TaskDescriptor descriptor,
            FanOutDefinition composition,
            Function<Values, ? extends Task> factory) {
        Objects.requireNonNull(composition, "composition");
        TaskComposition.validate(Objects.requireNonNull(descriptor, "descriptor"), composition);
        return register(descriptor, factory, composition);
    }

    private TaskRegistry register(
            TaskDescriptor descriptor,
            Function<Values, ? extends Task> factory,
            FanOutDefinition composition) {
        writable();
        Objects.requireNonNull(descriptor, "descriptor");
        Objects.requireNonNull(factory, "factory");
        registrations.updateAndGet(
                state -> {
                    var updated = new LinkedHashMap<>(state);
                    if (updated.putIfAbsent(
                                    descriptor.reference(),
                                    new Registration(descriptor, factory, composition))
                            != null)
                        throw new IllegalArgumentException("Task version already registered");
                    return Collections.unmodifiableMap(updated);
                });
        return this;
    }

    public TaskRegistry snapshot() {
        return new TaskRegistry(registrations.get(), true);
    }

    /** 返回合并确切版本后的只读快照；重名版本拒绝，原注册表不改变。 */
    public TaskRegistry withVersionsFrom(TaskRegistry additions) {
        var source = registrations.get();
        var versions = new LinkedHashMap<>(source);
        Objects.requireNonNull(additions, "additions")
                .registrations
                .get()
                .forEach(
                        (reference, registration) -> {
                            if (versions.putIfAbsent(reference, registration) != null)
                                throw new IllegalArgumentException(
                                        "Task version already registered");
                        });
        return new TaskRegistry(Collections.unmodifiableMap(versions), true);
    }

    public List<TaskDescriptor> descriptors() {
        return registrations.get().values().stream().map(Registration::descriptor).toList();
    }

    java.util.Optional<FanOutDefinition> composition(TaskReference reference) {
        var registration = registrations.get().get(reference);
        return registration == null
                ? java.util.Optional.empty()
                : java.util.Optional.ofNullable(registration.composition());
    }

    public TaskBinding bind(TaskReference reference, Values configuration) {
        Objects.requireNonNull(reference, "reference");
        var state = registrations.get();
        Registration registration = state.get(reference);
        if (registration == null)
            throw new ResolutionException(
                    state.keySet().stream().anyMatch(ref -> ref.type().equals(reference.type()))
                            ? ResolutionFailure.UNKNOWN_VERSION
                            : ResolutionFailure.UNKNOWN_TYPE);
        Values frozen =
                registration.descriptor().configurationSchema().validateAndFreeze(configuration);
        return new TaskBinding(
                registration.descriptor(),
                frozen,
                registration.factory(),
                registration.composition());
    }
}
