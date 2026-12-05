package merak.api;

import java.util.Objects;

/** 创建子scope的原控制尝试及确切定义；不包含任务、工厂或可执行权限。 */
public record TaskScopeParent(AttemptIdentity attempt, String definition) {
    public TaskScopeParent {
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(definition, "definition");
        if (definition.isBlank() || definition.length() > 256)
            throw new IllegalArgumentException("Invalid scope definition");
    }
}
