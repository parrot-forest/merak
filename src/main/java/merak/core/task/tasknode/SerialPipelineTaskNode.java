package merak.core.task.tasknode;

import merak.core.task.*;
import merak.core.task.systemtask.EndTask;
import merak.core.task.systemtask.StartTask;
import io.vavr.control.Try;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.List;

@Slf4j
public class SerialPipelineTaskNode<T> extends AbstractTaskNode<T> {
    private int taskNodeIndex;
    private int[] inEdgeIndexes;
    private int[] outEdgeIndexes;
    private List<Task> pipeline = new java.util.LinkedList<>();
    private final java.util.concurrent.atomic.AtomicBoolean runtimeClaimed =
            new java.util.concurrent.atomic.AtomicBoolean();

    /** 运行时专用：工厂不得把同一个可变节点用于多次运行。 */
    public final void claimRuntimeInstance() {
        if (!runtimeClaimed.compareAndSet(false, true))
            throw new IllegalArgumentException(
                    "Node run factory reused a mutable runtime instance");
    }

    public static <T> SerialPipelineTaskNode<T> create() {
        return new SerialPipelineTaskNode<>();
    }

    public static <T> SerialPipelineTaskNode<T> create(String name) {
        return new SerialPipelineTaskNode<>(name);
    }

    protected SerialPipelineTaskNode() {}

    protected SerialPipelineTaskNode(String name) {
        setTaskNodeName(name);
    }

    @Override
    public TaskNode<T> setTaskNodeIndex(int taskNodeIndex) {
        this.taskNodeIndex = taskNodeIndex;
        return this;
    }

    @Override
    public TaskNode<T> setInEdgeIndexes(int[] ids) {
        this.inEdgeIndexes = ids;
        return this;
    }

    @Override
    public TaskNode<T> getOutEdgeIndexes(int[] ids) {
        this.outEdgeIndexes = ids;
        return this;
    }

    @Override
    public TaskNode<T> setTaskNode(List<Task> task) {
        this.pipeline = task;
        return this;
    }

    @Override
    public int getTaskNodeIndex() {
        return taskNodeIndex;
    }

    @Override
    public int[] getInEdgeIndexes() {
        return inEdgeIndexes;
    }

    @Override
    public int[] getOutEdgeIndexes() {
        return outEdgeIndexes;
    }

    @Override
    public Try<Void> addTask(Task task) {
        return Try.run(
                () -> {
                    checkAddTaskNode(task);
                    pipeline.add(task);
                });
    }

    @Override
    public int taskCount() {
        return pipeline.size();
    }

    @Override
    public List<Task> getTaskPipeline() {
        return pipeline;
    }

    @Override
    public Try<Void> executeTaskPipeline(TaskContext ctx) {
        return Try.run(
                () -> {
                    pipeline.forEach(task -> task.executeWithLifecycle(ctx));
                });
    }

    /*
     * handler
     */

    @Override
    public void onStart(TaskContext ctx) {
        assert isStart() && pipeline.size() == 1;
        ((StartTask) pipeline.get(0)).onStart(ctx);
    }

    @Override
    public void onEnd(TaskContext ctx) {
        assert isEnd() && pipeline.size() == 1;
        ((EndTask) pipeline.get(0)).onEnd(ctx);
    }

    @Override
    public void onInput(int inputIdx, T input) {}

    @Override
    public boolean onReady() {
        log.debug("onReady ReadyDetector: {}", getReadyDetector());
        return true;
    }

    @Override
    public <E> List<TaskNodeEdge<E>> onToOutNode(List<TaskNodeEdge<E>> outNodeRefs) {
        return outNodeRefs;
    }

    @Override
    public <E, M> boolean onExecuteTaskMonitor(TaskNodeEdge<E> supervise, M msg) {
        return false;
    }

    @Override
    public void onSendTaskOutput(TaskContext ctx, TaskOutput<T> output) {}

    @Override
    public void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs) {}

    @Override
    public String toString() {
        return "SerialPipelineTaskNode{"
                + "taskNodeName="
                + getTaskNodeName()
                + ", taskNodeIndex="
                + taskNodeIndex
                + ", inEdgeIndexes="
                + Arrays.toString(inEdgeIndexes)
                + ", outEdgeIndexes="
                + Arrays.toString(outEdgeIndexes)
                + "} "
                + super.toString();
    }
}
