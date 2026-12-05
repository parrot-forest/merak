package merak.core.task;

public interface ReadyDetector {
    ReadyDetector setTaskNode(TaskNode<?> taskNode);

    ReadyDetector setReadyDetectConditions();

    void initOrReset();

    boolean isReady();

    <T> void receiveInput(int taskPipelineId, T input);

    void detectorComplete();
}
