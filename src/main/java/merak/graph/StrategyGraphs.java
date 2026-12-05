package merak.graph;

import merak.core.dag.Dag;
import java.util.Objects;

/** 将已有策略定义显式编译成同一不可变图，不提交运行、不创建任务或节点运行实例。 */
public final class StrategyGraphs {
    private StrategyGraphs() {}

    public static ActorAgentGraph compile(String name, Dag dag) {
        return compile(name, dag, GraphLimits.defaults());
    }

    public static ActorAgentGraph compile(String name, Dag dag, GraphLimits limits) {
        return merak.internal.TaskGraphCompiler.compileStrategyDefinition(
                name, dag, Objects.requireNonNull(limits, "limits"));
    }
}
