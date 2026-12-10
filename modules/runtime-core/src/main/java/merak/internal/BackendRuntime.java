package merak.internal;

import merak.runtime.BackendId;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellSystem;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** 单个协调后端的承载与关闭信用；不持有引擎级执行、存储或业务预算。 */
final class BackendRuntime {
    final BackendId id;
    final CellSystem<ExecutionProtocol.Command> system;
    final CellNotification<ExecutionProtocol.Command> shutdown;
    final CompletableFuture<Void> termination;

    BackendRuntime(BackendId id, CellSystem<ExecutionProtocol.Command> system) {
        this.id = Objects.requireNonNull(id, "backendId");
        this.system = Objects.requireNonNull(system, "cellSystem");
        shutdown = Objects.requireNonNull(system.reserve(), "shutdownNotification");
        termination =
                Objects.requireNonNull(system.termination(), "termination").toCompletableFuture();
    }
}
