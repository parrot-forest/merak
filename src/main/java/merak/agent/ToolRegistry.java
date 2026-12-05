package merak.agent;

import merak.graph.TaskReference;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/** 精确版本、有限快照；不执行工具、不隐式选择latest或允许模型新增登记。 */
public final class ToolRegistry {
    public record Binding(ToolDescriptor descriptor, ToolClient client) {
        public Binding {
            Objects.requireNonNull(descriptor, "descriptor");
            Objects.requireNonNull(client, "client");
        }
    }

    private final AtomicReference<Map<TaskReference, Binding>> tools;
    private final boolean readOnly;

    public ToolRegistry() {
        this(Map.of(), false);
    }

    private ToolRegistry(Map<TaskReference, Binding> tools, boolean readOnly) {
        this.tools = new AtomicReference<>(tools);
        this.readOnly = readOnly;
    }

    public ToolRegistry register(ToolDescriptor descriptor, ToolClient client) {
        if (readOnly)
            throw new UnsupportedOperationException("Tool registry snapshot is read-only");
        var binding = new Binding(descriptor, client);
        tools.updateAndGet(
                current -> {
                    if (current.size() >= 10000)
                        throw new IllegalStateException("Tool registry capacity exceeded");
                    var copy = new LinkedHashMap<>(current);
                    if (copy.putIfAbsent(descriptor.reference(), binding) != null)
                        throw new IllegalArgumentException("Tool version already registered");
                    return Collections.unmodifiableMap(copy);
                });
        return this;
    }

    public Binding resolve(TaskReference reference) {
        var binding = tools.get().get(Objects.requireNonNull(reference, "reference"));
        if (binding == null) throw new IllegalArgumentException("Unknown exact tool version");
        return binding;
    }

    public List<ToolDescriptor> descriptors() {
        return tools.get().values().stream().map(Binding::descriptor).toList();
    }

    public ToolRegistry snapshot() {
        return new ToolRegistry(tools.get(), true);
    }

    @Override
    public String toString() {
        return "ToolRegistry{versions=" + tools.get().size() + "}";
    }
}
