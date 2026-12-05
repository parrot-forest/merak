package merak.core.dag;

import java.util.List;

/** 节点钩子版本及有序任务声明；实际实例仍由原Dag节点工厂提供。 */
public record StrategyNodeDeclaration(
        String handlerVersion,
        List<StrategyTaskDeclaration> tasks,
        StrategyControlDeclaration control) {
    public StrategyNodeDeclaration(String handlerVersion, List<StrategyTaskDeclaration> tasks) {
        this(handlerVersion, tasks, StrategyControlDeclaration.defaults());
    }

    public StrategyNodeDeclaration {
        if (handlerVersion == null || handlerVersion.isBlank() || handlerVersion.length() > 256)
            throw new IllegalArgumentException("Invalid strategy node handler version");
        tasks = List.copyOf(tasks);
        if (tasks.isEmpty())
            throw new IllegalArgumentException("Strategy declaration must contain tasks");
        java.util.Objects.requireNonNull(control, "control");
    }
}
