package merak.graph;

import java.util.Objects;

/** 固定轮次模板；终止动作由成功子图的LoopStep数据给出，不在owner调用用户谓词。 */
public record LoopDefinition(String name, ActorAgentGraph graph, LoopLimits limits) {
    public LoopDefinition {
        if (name == null || name.length() > 256 || !name.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid loop name");
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(limits, "limits");
    }
}
