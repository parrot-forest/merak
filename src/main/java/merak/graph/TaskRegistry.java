package merak.graph;

import merak.api.Task;
import merak.api.Values;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/** Explicit engine-independent task registry. Factories receive immutable node task configuration. */
public final class TaskRegistry {
    private final Map<String, Function<Values, ? extends Task>> factories = new ConcurrentHashMap<>();

    public TaskRegistry register(String type, Function<Values, ? extends Task> factory) {
        if (type == null || type.isBlank()) throw new IllegalArgumentException("Task type must not be blank");
        if (factories.putIfAbsent(type, Objects.requireNonNull(factory, "factory")) != null) {
            throw new IllegalArgumentException("Task already registered: " + type);
        }
        return this;
    }

    public Supplier<Task> resolve(String type, Values configuration) {
        Function<Values, ? extends Task> factory = factories.get(Objects.requireNonNull(type, "type"));
        if (factory == null) throw new IllegalArgumentException("Unknown task type: " + type);
        Objects.requireNonNull(configuration, "configuration");
        return () -> Objects.requireNonNull(factory.apply(configuration), "Task factory returned null");
    }
}
