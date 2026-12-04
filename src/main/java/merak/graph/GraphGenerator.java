package merak.graph;

import merak.api.Values;

/** 每次运行在编译池根据参数快照生成完整图；返回后不得改写其拓扑。 */
@FunctionalInterface
public interface GraphGenerator {
    ActorAgentGraph generate(Values parameters);
}
