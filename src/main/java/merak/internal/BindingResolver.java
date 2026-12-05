package merak.internal;

import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.NodeBindings;
import merak.graph.ValueBinding;
import merak.graph.ValueReference;
import java.util.LinkedHashMap;
import java.util.Map;

/** 值选择只读已冻结容器；JSON校验单独由编译/工作线程调用。 */
public final class BindingResolver {
    private BindingResolver() {}

    public static final class MissingValue extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        MissingValue() {
            super("Required binding source is unavailable");
        }
    }

    public record Projection(Values values, MissingValue missing) {}

    public static Projection project(
            Map<String, ValueBinding> bindings,
            Values parameters,
            Map<String, Values> outputs,
            Map<String, Values> results,
            Values localOutput,
            Values localResult,
            boolean enforceRequired) {
        Map<String, Object> selected = new LinkedHashMap<>();
        MissingValue missing = null;
        for (var entry : bindings.entrySet()) {
            ValueReference reference = entry.getValue().from();
            Values values =
                    switch (reference.source()) {
                        case PARAMETER -> parameters;
                        case NODE_OUTPUT -> outputs.get(reference.node());
                        case NODE_RESULT -> results.get(reference.node());
                        case LOCAL_OUTPUT -> localOutput;
                        case LOCAL_RESULT -> localResult;
                    };
            Object value =
                    values == null
                            ? null
                            : reference.key() == null
                                    ? values.defaultValue()
                                    : values.get(reference.key()).orElse(null);
            if (value != null) selected.put(entry.getKey(), value);
            else if (enforceRequired && entry.getValue().required() && missing == null)
                missing = new MissingValue();
        }
        return new Projection(
                selected.isEmpty() ? Values.empty() : Values.copyOf(selected), missing);
    }

    private static Values require(Projection projection) {
        if (projection.missing() != null) throw projection.missing();
        return projection.values();
    }

    public static Values inputs(
            NodeBindings bindings,
            Values parameters,
            Map<String, Values> outputs,
            Map<String, Values> results) {
        if (bindings.inputs().isEmpty() && bindings.inputSchema().isEmpty()) return Values.empty();
        Values selected =
                require(
                        project(
                                bindings.inputs(),
                                parameters,
                                outputs,
                                results,
                                Values.empty(),
                                Values.empty(),
                                true));
        return bindings.inputSchema()
                .map(schema -> schema.validateAndFreeze(selected))
                .orElse(selected);
    }

    public static Values output(
            NodeBindings bindings,
            Values parameters,
            Map<String, Values> outputs,
            Map<String, Values> results,
            Values localOutput,
            Values localResult) {
        if (!bindings.projectsOutput() && bindings.outputSchema().isEmpty()) return localOutput;
        Values selected =
                bindings.projectsOutput()
                        ? require(
                                project(
                                        bindings.outputs(),
                                        parameters,
                                        outputs,
                                        results,
                                        localOutput,
                                        localResult,
                                        true))
                        : localOutput;
        return bindings.outputSchema()
                .map(schema -> schema.validateAndFreeze(selected))
                .orElse(selected);
    }

    public static void validateParameters(ActorAgentGraph graph, Values parameters) {
        for (var node : graph.nodes().values()) {
            validateParameters(node.bindings().inputs(), parameters);
            validateParameters(node.bindings().outputs(), parameters);
        }
        if (graph.projectsOutput()) validateParameters(graph.outputMapping(), parameters);
    }

    private static void validateParameters(Map<String, ValueBinding> bindings, Values parameters) {
        for (var binding : bindings.values())
            if (binding.required() && binding.from().source() == ValueReference.Source.PARAMETER) {
                String key = binding.from().key();
                if ((key == null ? parameters.defaultValue() : parameters.get(key).orElse(null))
                        == null) throw new MissingValue();
            }
    }
}
