package merak.graph;

import java.util.Objects;

/** 宿主声明的冻结子图；请求只能引用名称，不能携带工厂或修改运行拓扑。 */
public record FanOutDefinition(
        String name,
        ActorAgentGraph graph,
        FanOutLimits limits,
        FailurePolicy failurePolicy,
        ResultMode resultMode) {
    public enum FailurePolicy {
        FAIL_FAST,
        COLLECT_ALL
    }

    public enum ResultMode {
        AGGREGATE,
        SINGLE_CHILD
    }

    public FanOutDefinition(
            String name, ActorAgentGraph graph, FanOutLimits limits, FailurePolicy failurePolicy) {
        this(name, graph, limits, failurePolicy, ResultMode.AGGREGATE);
    }

    public FanOutDefinition {
        if (name == null || name.length() > 256 || !name.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid fan-out name");
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(failurePolicy, "failurePolicy");
        Objects.requireNonNull(resultMode, "resultMode");
        if (resultMode == ResultMode.SINGLE_CHILD
                && (limits.maxChildren() != 1
                        || failurePolicy != FailurePolicy.FAIL_FAST
                        || !graph.projectsOutput()))
            throw new IllegalArgumentException(
                    "Single-child result requires one child, explicit graph outputs and fail-fast semantics");
    }

    /** 省略原默认值，保留已有计划的字节和摘要。 */
    public static final class DefaultResultMode {
        @Override
        public boolean equals(Object value) {
            return value == ResultMode.AGGREGATE;
        }

        @Override
        public int hashCode() {
            return ResultMode.AGGREGATE.hashCode();
        }
    }
}
