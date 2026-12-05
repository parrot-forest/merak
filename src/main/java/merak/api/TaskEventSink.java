package merak.api;

/** true仅表示有界入队；owner仍校验当前attempt。false表示封闭或容量不足。 */
public interface TaskEventSink {
    default TaskStateAccess state() {
        return TaskStateAccess.unavailable();
    }

    default GraphEvolutionAccess evolution() {
        return GraphEvolutionAccess.unavailable();
    }

    boolean emit(TaskEvent event);

    boolean registerDiagnostic(String key, TaskDiagnostic diagnostic);

    /** 原owner确认后返回本run同名共享诊断；恢复时可从显式状态重建，首次登记的收尾保留。 */
    default java.util.concurrent.CompletionStage<TaskDiagnostic> acquireDiagnostic(
            String key, TaskDiagnostic initial, Runnable onRunTermination) {
        java.util.Objects.requireNonNull(key);
        java.util.Objects.requireNonNull(initial);
        java.util.Objects.requireNonNull(onRunTermination);
        return java.util.concurrent.CompletableFuture.failedStage(
                new UnsupportedOperationException("Run diagnostic acquisition is not available"));
    }

    /** 登记运行终止收尾；使用有界取消执行器。收尾须幂等，登记与终止竞争时可先于返回执行。 */
    default boolean registerDiagnostic(
            String key, TaskDiagnostic diagnostic, Runnable onRunTermination) {
        java.util.Objects.requireNonNull(key);
        java.util.Objects.requireNonNull(diagnostic);
        java.util.Objects.requireNonNull(onRunTermination);
        return false;
    }

    static TaskEventSink unavailable() {
        return Unavailable.INSTANCE;
    }

    enum Unavailable implements TaskEventSink {
        INSTANCE;

        @Override
        public boolean emit(TaskEvent event) {
            java.util.Objects.requireNonNull(event);
            return false;
        }

        @Override
        public boolean registerDiagnostic(String key, TaskDiagnostic diagnostic) {
            java.util.Objects.requireNonNull(key);
            java.util.Objects.requireNonNull(diagnostic);
            return false;
        }
    }
}
