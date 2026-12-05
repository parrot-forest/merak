package merak.internal;

import merak.api.Task;
import merak.graph.GraphPlan;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** 保留原节点整段执行，仅把冻结的逻辑流水线描述提供给公共计划。 */
public final class StrategyNodeBinding implements Supplier<Task> {
    private final Supplier<? extends Task> factory;
    private final List<GraphPlan.TaskPlan> tasks;
    private final GraphPlan.StrategyPlan strategy;

    StrategyNodeBinding(
            Supplier<? extends Task> factory,
            List<GraphPlan.TaskPlan> tasks,
            GraphPlan.StrategyPlan strategy) {
        this.factory = Objects.requireNonNull(factory, "factory");
        this.tasks = List.copyOf(tasks);
        this.strategy = Objects.requireNonNull(strategy, "strategy");
    }

    public List<GraphPlan.TaskPlan> taskPlans() {
        return tasks;
    }

    public GraphPlan.StrategyPlan strategyPlan() {
        return strategy;
    }

    @Override
    public Task get() {
        return Objects.requireNonNull(factory.get(), "Strategy execution factory returned null");
    }
}
