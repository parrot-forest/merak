package merak.core.task;

import merak.api.MerakTaskContext;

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

    int[] getOutEdgeIndexes();

    int[] getInEdgeIndexes();

    Try<Void> addTask(Task task);

    int taskCount();

    List<Task> getTaskPipeline();

    Try<Void> executeTaskPipeline(MerakTaskContext ctx);

    void setMarkColor(Tricolor color);

    Tricolor getMarkColor();

    TaskNode<T> setStart();

    TaskNode<T> setEnd();

    boolean isStart();

    boolean isEnd();

    /** 当前运行节点的输入容器；调度就绪由图的NodeControls.join裁定。 */
    void resetInput();

    boolean isAllInputComplete();

    void addInput(int inputIdx, T input);

    TaskInputs<T> getInputs();

    /*
     * handler
     */
    void onStart(MerakTaskContext ctx);

    void onEnd(MerakTaskContext ctx);

    void onInput(int inputIdx, T input);

    void onSendTaskOutput(MerakTaskContext ctx, TaskOutput<T> output);

    void onReceiveTaskInputs(MerakTaskContext ctx, TaskInputs<T> inputs);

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
