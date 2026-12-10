package merak.internal;

import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellPlacement;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.CellSystem;

import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** 宿主效果前取得两级消息及生命周期额度；同一份准入从准备阶段转交给运行。 */
final class RunAdmission implements AutoCloseable {
    private final UUID id;
    private final merak.runtime.BackendId backend;
    private final CellNotification<ExecutionProtocol.Command> submission;
    private final CellNotification<ExecutionProtocol.Command> completion;
    private final CellPlacement<ExecutionProtocol.JobCommand> placement;
    private final CellNotification<ExecutionProtocol.JobCommand> cancellation;
    private final CellNotification<ExecutionProtocol.JobCommand> suspension;
    private final RunNotifications notifications;
    private final AtomicBoolean cancelRequested = new AtomicBoolean();
    private final AtomicBoolean suspendRequested = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    RunAdmission(
            merak.runtime.BackendId backend,
            CellSystem<ExecutionProtocol.Command> system,
            UUID id) {
        this.backend = java.util.Objects.requireNonNull(backend, "backend");
        this.id = java.util.Objects.requireNonNull(id, "runId");
        var root = system.reserve(2);
        submission = root.get(0);
        completion = root.get(1);
        CellPlacement<ExecutionProtocol.JobCommand> child = null;
        try {
            child = system.prepareChild(new ExecutionProtocol.Stopped(id));
            var controls = child.reference().reserve(4);
            cancellation = controls.get(0);
            suspension = controls.get(1);
            notifications =
                    new RunNotifications(child.reference(), controls.get(3), controls.get(2));
            placement = child;
        } catch (RuntimeException | Error failure) {
            if (child != null) child.close();
            root.forEach(CellNotification::close);
            throw failure;
        }
    }

    merak.runtime.BackendId backend() {
        return backend;
    }

    UUID id() {
        return id;
    }

    void submit(ExecutionProtocol.Submit request) {
        if (!id.equals(request.id()))
            throw new IllegalArgumentException("Run admission identity mismatch");
        notifications.prepareRecovery(request.recovery(), request.durability() != null, 0);
        if (closed.get() || !submission.publish(new ExecutionProtocol.AdmitRun(request, this))) {
            throw new RejectedExecutionException("Run admission has closed");
        }
    }

    CellRef<ExecutionProtocol.JobCommand> start(
            CellFactory<ExecutionProtocol.JobCommand> factory, String name) {
        return placement.start(factory, name);
    }

    CellRef<ExecutionProtocol.JobCommand> reference() {
        return placement.reference();
    }

    CellNotification<ExecutionProtocol.Command> completion() {
        return completion;
    }

    RunNotifications notifications() {
        return notifications;
    }

    boolean cancel() {
        return !closed.get()
                && cancelRequested.compareAndSet(false, true)
                && cancellation.publish(ExecutionProtocol.CancelJob.INSTANCE);
    }

    void suspend() {
        if (!closed.get() && suspendRequested.compareAndSet(false, true)) {
            suspension.publish(ExecutionProtocol.SuspendJob.INSTANCE);
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        submission.close();
        completion.close();
        cancellation.close();
        suspension.close();
        notifications.close();
        placement.close();
    }
}
