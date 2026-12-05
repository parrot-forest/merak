package merak.api;

import java.util.concurrent.atomic.AtomicReference;

/** 有界JSON的最新诊断单元；不保存回调、SDK或任务。晚到计量可更新，不改运行终态。 */
public final class TaskDiagnostic {
    private final String namespace;

    private record Snapshot(long sourceRevision, Values value) {}

    private final AtomicReference<Snapshot> value = new AtomicReference<>();

    public TaskDiagnostic(String namespace, Values initial) {
        new TaskEvent(namespace, "DIAGNOSTIC", Values.empty());
        this.namespace = namespace;
        update(initial);
    }

    public String namespace() {
        return namespace;
    }

    public void update(Values next) {
        var frozen = freeze(next);
        value.updateAndGet(
                previous ->
                        new Snapshot(previous == null ? -1 : previous.sourceRevision(), frozen));
    }

    /** 同一个状态源的修订单调展示；普通update不重置已接纳的修订门槛。 */
    public boolean updateIfNewer(long sourceRevision, Values next) {
        if (sourceRevision < 0)
            throw new IllegalArgumentException("Negative diagnostic source revision");
        var frozen = freeze(next);
        for (; ; ) {
            var previous = value.get();
            if (sourceRevision <= previous.sourceRevision()) return false;
            if (value.compareAndSet(previous, new Snapshot(sourceRevision, frozen))) return true;
        }
    }

    private static Values freeze(Values next) {
        var frozen = merak.internal.JsonConfiguration.freeze(next);
        merak.internal.ExpansionValues.bytes(frozen.asMap(), 8192);
        return frozen;
    }

    public Values snapshot() {
        return value.get().value();
    }

    @Override
    public String toString() {
        return "TaskDiagnostic{namespace=" + namespace + "}";
    }
}
