package merak.core.task;

import merak.algorithm.graph.Tricolor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public abstract class AbstractTaskNode<T> implements TaskNode<T> {
    private static final int[] NULL_TASK_IDS = new int[] {NULL_TASK_ID};
    private String taskNodeName;
    private Tricolor markColor = Tricolor.White;
    private int inputComplete = 0;
    private TaskInputs<T> inputs = null;

    public void setTaskNodeName(String name) {
        this.taskNodeName = name;
    }

    public String getTaskNodeName() {
        return this.taskNodeName;
    }

    public void setMarkColor(Tricolor color) {
        this.markColor = color;
    }

    public Tricolor getMarkColor() {
        return this.markColor;
    }

    public TaskNode<T> setStart() {
        setTaskNodeIndex(START_TASK_ID).setInEdgeIndexes(NULL_TASK_IDS);
        return this;
    }

    public TaskNode<T> setEnd() {
        setTaskNodeIndex(END_TASK_ID).getOutEdgeIndexes(NULL_TASK_IDS);
        return this;
    }

    public boolean isStart() {
        return getTaskNodeIndex() == START_TASK_ID;
    }

    public boolean isEnd() {
        return getTaskNodeIndex() == END_TASK_ID;
    }

    public void resetInput() {
        if (inputs == null) {
            inputs = new TaskInputs<>(getInEdgeIndexes().length);
        } else {
            inputs.reset();
            inputComplete = 0;
        }
    }

    public boolean isAllInputComplete() {
        return inputComplete == getInEdgeIndexes().length;
    }

    public void addInput(int taskPipelineId, T input) {
        if (inputs.containsInput(taskPipelineId)) {
            log.warn("taskid:{} duplicate input taskid:{}", getTaskNodeIndex(), taskPipelineId);
            return;
        }
        if (java.util.Arrays.stream(getInEdgeIndexes()).noneMatch(id -> id == taskPipelineId)) {
            throw new IllegalArgumentException("Unexpected predecessor: " + taskPipelineId);
        }
        inputs.addInput(taskPipelineId, input);
        inputComplete++;
    }

    public TaskInputs<T> getInputs() {
        return inputs;
    }

    @Override
    public String toString() {
        return "AbstractTaskNode{"
                + "taskNodeName='"
                + taskNodeName
                + '\''
                + ", markColor="
                + markColor
                + ", inputComplete="
                + inputComplete
                + '}';
    }
}
