package merak.core.task;

import io.vavr.control.Option;

public class SimpleReadyDetector implements ReadyDetector {
    private TaskNode<?> taskNode;

    @Override
    public ReadyDetector setTaskNode(TaskNode<?> taskNode) {
        this.taskNode = taskNode;
        return this;
    }

    @Override
    public ReadyDetector setReadyDetectConditions() {
        return this;
    }

    @Override
    public void initOrReset() {
        taskNode.resetInput();
    }

    @Override
    public boolean isReady() {
        return taskNode.isAllInputComplete();
    }

    @Override
    public <T> void receiveInput(int taskPipelineId, T input) {}

    @Override
    public void detectorComplete() {
        initOrReset();
    }

    public String toString() {
        return String.format(
                "<SimpleReadyDetector: all input:(%s), ready input:(%s)>",
                Option.of(taskNode.getInEdgeIndexes())
                        .map(inEdge -> String.valueOf(inEdge.length))
                        .getOrElse("null"),
                Option.of(taskNode.getInputs())
                        .map(in -> String.valueOf(in.size()))
                        .getOrElse("null"));
    }
}
