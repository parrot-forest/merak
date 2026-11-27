package merak.core.task;

public class TaskOutput<T> {
    private final T outputData;
    public TaskOutput(T inputData) {
        this.outputData = inputData;
    }

    public T getOutputData() {
        return outputData;
    }

}
