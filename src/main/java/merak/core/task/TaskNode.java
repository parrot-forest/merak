package merak.core.task;

import merak.algorithm.graph.Tricolor;
import merak.exception.CheckException;
import merak.exception.TaskpipelineCheckException;
import merak.core.task.systemtask.EndTask;
import merak.core.task.systemtask.StartTask;
import io.vavr.control.Try;

import java.util.List;
import java.util.Objects;

public interface TaskNode<T> {
    int START_TASK_ID = 0;
    int END_TASK_ID = -1;
    int NULL_TASK_ID = -2;

    void setTaskNodeName(String name);

    String getTaskNodeName();

    TaskNode<T> setTaskNodeIndex(int taskNodeIndex);

    int getTaskNodeIndex();

    // TaskNode(TaskPipeline) in edge indexes
    TaskNode<T> setInEdgeIndexes(int[] ids);

    // out TaskPipeline ids
    TaskNode<T> getOutEdgeIndexes(int[] ids);

    TaskNode<T> setTaskNode(List<Task> task);

    TaskNode<T> setReadyDetector(ReadyDetector readyDetector);

    ReadyDetector getReadyDetector();

    int[] getOutEdgeIndexes();

    int[] getInEdgeIndexes();

    Try<Void> addTask(Task task);

    int taskCount();

    List<Task> getTaskPipeline();

    Try<Void> executeTaskPipeline(TaskContext ctx);

    void setMarkColor(Tricolor color);

    Tricolor getMarkColor();

    TaskNode<T> setStart();

    TaskNode<T> setEnd();

    boolean isStart();

    boolean isEnd();

    void setMonitor(boolean monitor);

    boolean isMonitor();

    /**
     * A basic taskNode processer ready(completion) detector is provided, and individual execute can
     * implement themselves
     */
    void resetInput();

    boolean isAllInputComplete();

    void addInput(int inputIdx, T input);

    TaskInputs<T> getInputs();

    /*
     * handler
     */
    void onStart(TaskContext ctx);

    void onEnd(TaskContext ctx);

    void onInput(int inputIdx, T input);

    boolean onReady();

    /** @deprecated 静态图不调用此路由钩子，覆写会在编译期拒绝；使用图依赖。 */
    @Deprecated(since = "1.0", forRemoval = false)
    <E> List<TaskNodeEdge<E>> onToOutNode(List<TaskNodeEdge<E>> outNodeRefs);

    /** @deprecated 静态图不发送monitor消息；启用monitor会在业务执行前拒绝。 */
    @Deprecated(since = "1.0", forRemoval = false)
    <E, M> boolean onExecuteTaskMonitor(TaskNodeEdge<E> supervise, M msg);

    void onSendTaskOutput(TaskContext ctx, TaskOutput<T> output);

    void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs);

    default void checkAddTaskNode(Task task) {
        task.verifyBeforeAddPipeline()
                .orElseRun(
                        e -> {
                            throw (RuntimeException) e;
                        });
        getTaskPipeline()
                .forEach(
                        t -> {
                            if (Objects.equals(t.taskId(), task.taskId())) {
                                throw new TaskpipelineCheckException
                                        .TaskpipelineAlreadyExistException(
                                        t.taskId(), task.taskId());
                            }
                        });
    }

    default void checkAddTaskToJobInfo() {
        if (isStart()) {
            if (getTaskPipeline().size() != 1) {
                throw new CheckException("start task node task count need is one");
            }
            if (!(getTaskPipeline().get(0) instanceof StartTask)) {
                throw new CheckException("start task node must inherit from StartTask");
            }
        }
        if (isEnd()) {
            if (getTaskPipeline().size() != 1) {
                throw new CheckException("end task node task count need is one");
            }
            if (!(getTaskPipeline().get(0) instanceof EndTask)) {
                throw new CheckException("end task node must inherit from EndTask");
            }
        }
        getTaskPipeline()
                .forEach(
                        task -> {
                            task.verifyBeforeAddJobInfo()
                                    .orElseRun(
                                            e -> {
                                                throw (RuntimeException) e;
                                            });
                        });
    }
}
