package merak.core.task;

import java.util.HashMap;
import java.util.Map;

public class TaskInputs<T> {
    private final Map<Integer, T> inputDataMap;

    public TaskInputs(int size) {
        this.inputDataMap = new HashMap<>(size);
    }

    public boolean containsInput(int taskPipelineId) {
        return inputDataMap.containsKey(taskPipelineId);
    }

    public void addInput(int taskPipelineId, T input) {
        inputDataMap.put(taskPipelineId, input);
    }

    public Map<Integer, T> getInputDataMap() {
        return inputDataMap;
    }

    public int size() {
        return inputDataMap.size();
    }

    public void reset() {
        this.inputDataMap.clear();
    }
}
