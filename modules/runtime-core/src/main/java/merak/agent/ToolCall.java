package merak.agent;

import merak.api.Values;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.util.Map;
import java.util.Objects;

/** 确切工具版本及深冻结参数；id仅为有界业务关联标识。 */
public record ToolCall(String id, TaskReference tool, Values arguments) {
    public ToolCall {
        AgentData.identifier(id, "tool call id");
        Objects.requireNonNull(tool, "tool");
        arguments = JsonConfiguration.freeze(arguments);
    }

    public String contentHash() {
        return AgentData.hash(
                Values.copyOf(
                        Map.of(
                                "id",
                                id,
                                "type",
                                tool.type(),
                                "version",
                                tool.version(),
                                "arguments",
                                arguments.asMap())));
    }

    @Override
    public String toString() {
        return "ToolCall{id=" + id + ", tool=" + tool + "}";
    }
}
