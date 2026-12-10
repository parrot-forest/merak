package merak.runtime;

import java.util.Objects;
import java.util.Set;

/**
 * 不可变协调资源合同；同一引擎的节点和外部操作额度由共享服务另行管理。
 *
 * <p>mailboxCapacity包含未发布预留、排队、处理中消息及一个生命周期停止信用。
 * controlCellCapacity限制含未来通知义务的全局cell数量，不是仅限制当前ready队列长度。
 */
public record RuntimeConfiguration(
        BackendId defaultBackend,
        Set<BackendId> allowedBackends,
        int coordinationThreads,
        int mailboxCapacity,
        int controlCellCapacity,
        int eventsPerTurn) {

    public RuntimeConfiguration {
        Objects.requireNonNull(defaultBackend, "defaultBackend");
        allowedBackends = Set.copyOf(Objects.requireNonNull(allowedBackends, "allowedBackends"));
        if (!allowedBackends.contains(defaultBackend)) {
            throw new IllegalArgumentException("Default backend must be allowed");
        }
        if (coordinationThreads < 1
                || mailboxCapacity < 1
                || controlCellCapacity < 1
                || eventsPerTurn < 1) {
            throw new IllegalArgumentException("Coordination limits must be positive");
        }
    }

    public static RuntimeConfiguration defaults() {
        return new RuntimeConfiguration(BackendId.AKKA, Set.of(BackendId.AKKA), 4, 4096, 4096, 64);
    }
}
