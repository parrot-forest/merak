package merak.graph;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** 冻结的节点输入绑定、输出投影及可选JSON数据合同。 */
public final class NodeBindings {
    private static final NodeBindings NONE = builder().build();
    private final Map<String, ValueBinding> inputs, outputs;
    private final boolean projectOutput;
    private final ConfigurationSchema inputSchema, outputSchema;

    private NodeBindings(Builder builder) {
        inputs = freeze(builder.inputs);
        outputs = freeze(builder.outputs);
        projectOutput = builder.projectOutput;
        inputSchema = builder.inputSchema;
        outputSchema = builder.outputSchema;
    }

    static Map<String, ValueBinding> freeze(Map<String, ValueBinding> source) {
        Map<String, ValueBinding> copy = new LinkedHashMap<>();
        source.forEach(
                (name, binding) -> {
                    if (name == null || name.isBlank() || name.length() > 256)
                        throw new IllegalArgumentException("Invalid binding target");
                    copy.put(name, Objects.requireNonNull(binding, "binding"));
                });
        return Collections.unmodifiableMap(copy);
    }

    public static NodeBindings none() {
        return NONE;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Map<String, ValueBinding> inputs() {
        return inputs;
    }

    public Map<String, ValueBinding> outputs() {
        return outputs;
    }

    public boolean projectsOutput() {
        return projectOutput;
    }

    public Optional<ConfigurationSchema> inputSchema() {
        return Optional.ofNullable(inputSchema);
    }

    public Optional<ConfigurationSchema> outputSchema() {
        return Optional.ofNullable(outputSchema);
    }

    public static final class Builder {
        private final Map<String, ValueBinding> inputs = new LinkedHashMap<>(),
                outputs = new LinkedHashMap<>();
        private boolean projectOutput;
        private ConfigurationSchema inputSchema, outputSchema;

        private Builder() {}

        public Builder input(String name, ValueBinding binding) {
            if (inputs.putIfAbsent(
                            Objects.requireNonNull(name, "name"),
                            Objects.requireNonNull(binding, "binding"))
                    != null) throw new IllegalArgumentException("Duplicate input binding");
            return this;
        }

        public Builder output(String name, ValueBinding binding) {
            projectOutput = true;
            if (outputs.putIfAbsent(
                            Objects.requireNonNull(name, "name"),
                            Objects.requireNonNull(binding, "binding"))
                    != null) throw new IllegalArgumentException("Duplicate output binding");
            return this;
        }

        public Builder projectOutput() {
            projectOutput = true;
            return this;
        }

        public Builder inputSchema(ConfigurationSchema schema) {
            inputSchema = Objects.requireNonNull(schema, "schema");
            return this;
        }

        public Builder outputSchema(ConfigurationSchema schema) {
            outputSchema = Objects.requireNonNull(schema, "schema");
            return this;
        }

        public NodeBindings build() {
            return new NodeBindings(this);
        }
    }
}
