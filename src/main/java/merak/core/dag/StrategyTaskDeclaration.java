package merak.core.dag;

import merak.api.Values;
import merak.core.task.Task;
import merak.graph.TaskDescriptor;
import java.util.Objects;

/** 宿主对旧Task实现和配置的显式声明，不反射提取Task业务字段。 */
public record StrategyTaskDeclaration(
        Class<? extends Task> implementation, TaskDescriptor descriptor, Values configuration) {
    public StrategyTaskDeclaration {
        Objects.requireNonNull(implementation, "implementation");
        Objects.requireNonNull(descriptor, "descriptor");
        configuration = descriptor.configurationSchema().validateAndFreeze(configuration);
    }
}
