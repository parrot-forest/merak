package merak.api;

import merak.ExtData;
import merak.core.job.JobManager;
import merak.core.job.JobParameter;
import merak.core.task.TaskContext;
import io.vavr.control.Option;
import io.vavr.control.Try;

public class MerakTaskContext extends TaskContext {
    TaskContext taskContext;

    public MerakTaskContext(TaskContext taskContext) {
        super(taskContext.getTaskNode(), taskContext.getJobContext());
        this.taskContext = taskContext;
    }

    /*
     * MerakTaskContext Open API
     */

    public JobParameter getJobParameter() {
        return taskContext == null ? super.getJobParameter() : taskContext.getJobParameter();
    }

    public ExtData getExtData() {
        return taskContext == null ? super.getExtData() : taskContext.getExtData();
    }

    public JobManager getJobManager() {
        return taskContext == null ? super.getJobManager() : taskContext.getJobManager();
    }

    public int getTaskIndex() {
        return taskContext == null ? super.getTaskIndex() : taskContext.getTaskIndex();
    }

    public int inputCount() {
        return taskContext == null ? super.inputCount() : taskContext.inputCount();
    }

    public Try<Boolean> inputIsBoolean(int taskIndex, String key) {
        return taskContext == null ? super.inputIsBoolean(taskIndex, key) : taskContext.inputIsBoolean(taskIndex, key);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, boolean defaultValue) {
        return taskContext == null ? super.inputIsBooleanOrDefault(taskIndex, defaultValue) : taskContext.inputIsBooleanOrDefault(taskIndex, defaultValue);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, String key, boolean defaultValue) {
        return taskContext == null ? super.inputIsBooleanOrDefault(taskIndex, key, defaultValue) : taskContext.inputIsBooleanOrDefault(taskIndex, key, defaultValue);
    }

    public Try<Integer> inputIsInteger(int taskIndex, String key) {
        return taskContext == null ? super.inputIsInteger(taskIndex, key) : taskContext.inputIsInteger(taskIndex, key);
    }

    public int inputIsIntegerOrDefault(int taskIndex, int defaultValue) {
        return taskContext == null ? super.inputIsIntegerOrDefault(taskIndex, defaultValue) : taskContext.inputIsIntegerOrDefault(taskIndex, defaultValue);
    }

    public int inputIsIntegerOrDefault(int taskIndex, String key, int defaultValue) {
        return taskContext == null ? super.inputIsIntegerOrDefault(taskIndex, key, defaultValue) : taskContext.inputIsIntegerOrDefault(taskIndex, key, defaultValue);
    }

    public Try<String> inputIsString(int taskIndex, String key) {
        return taskContext == null ? super.inputIsString(taskIndex, key) : taskContext.inputIsString(taskIndex, key);
    }

    public String inputIsStringOrDefault(int taskIndex, String key, String defaultValue) {
        return taskContext == null ? super.inputIsStringOrDefault(taskIndex, key, defaultValue) : taskContext.inputIsStringOrDefault(taskIndex, key, defaultValue);
    }

    public String inputIsStringOrDefault(int taskIndex, String defaultValue) {
        return taskContext == null ? super.inputIsStringOrDefault(taskIndex, defaultValue) : taskContext.inputIsStringOrDefault(taskIndex, defaultValue);
    }

    public Try<Double> inputIsDouble(int taskIndex, String key) {
        return taskContext == null ? super.inputIsDouble(taskIndex, key) : taskContext.inputIsDouble(taskIndex, key);
    }

    public double inputIsDoubleOrDefault(int taskIndex, String key, double defaultValue) {
        return taskContext == null ? super.inputIsDoubleOrDefault(taskIndex, key, defaultValue) : taskContext.inputIsDoubleOrDefault(taskIndex, key, defaultValue);
    }

    public double inputIsDoubleOrDefault(int taskIndex, double defaultValue) {
        return taskContext == null ? super.inputIsDoubleOrDefault(taskIndex, defaultValue) : taskContext.inputIsDoubleOrDefault(taskIndex, defaultValue);
    }

    public Try<Object> inputIsObject(int taskIndex, String key) {
        return taskContext == null ? super.inputIsObject(taskIndex, key) : taskContext.inputIsObject(taskIndex, key);
    }

    public Object inputIsObjectOrDefault(int taskIndex, String key, Object defaultValue) {
        return taskContext == null ? super.inputIsObjectOrDefault(taskIndex, key, defaultValue) : taskContext.inputIsObjectOrDefault(taskIndex, key, defaultValue);
    }

    public Object inputIsObjectOrDefault(int taskIndex, Object defaultValue) {
        return taskContext == null ? super.inputIsObjectOrDefault(taskIndex, defaultValue) : taskContext.inputIsObjectOrDefault(taskIndex, defaultValue);
    }

    public void setOutputBoolean(String key, boolean value) {
        if (taskContext == null) super.setOutputBoolean(key, value); else taskContext.setOutputBoolean(key, value);
    }

    public void setOutputBoolean(boolean value) {
        if (taskContext == null) super.setOutputBoolean(value); else taskContext.setOutputBoolean(value);
    }

    public void setOutputInteger(String key, int value) {
        if (taskContext == null) super.setOutputInteger(key, value); else taskContext.setOutputInteger(key, value);
    }

    public void setOutputInteger(int value) {
        if (taskContext == null) super.setOutputInteger(value); else taskContext.setOutputInteger(value);
    }


    public void setOutputString(String key, String value) {
        if (taskContext == null) super.setOutputString(key, value); else taskContext.setOutputString(key, value);
    }

    public void setOutputString(String value) {
        if (taskContext == null) super.setOutputString(value); else taskContext.setOutputString(value);
    }

    public void setOutputDouble(String key, double value) {
        if (taskContext == null) super.setOutputDouble(key, value); else taskContext.setOutputDouble(key, value);
    }

    public void setOutputDouble(double value) {
        if (taskContext == null) super.setOutputDouble(value); else taskContext.setOutputDouble(value);
    }

    public void setOutputObject(String key, Object value) {
        if (taskContext == null) super.setOutputObject(key, value); else taskContext.setOutputObject(key, value);
    }

    public void setOutputObject(Object value) {
        if (taskContext == null) super.setOutputObject(value); else taskContext.setOutputObject(value);
    }

    public void setResultBoolean(boolean value) {
        if (taskContext == null) super.setResultBoolean(value); else taskContext.setResultBoolean(value);
    }

    public void setResultBoolean(String key, boolean value) {
        if (taskContext == null) super.setResultBoolean(key, value); else taskContext.setResultBoolean(key, value);
    }

    public void setResultInteger(String key, int value) {
        if (taskContext == null) super.setResultInteger(key, value); else taskContext.setResultInteger(key, value);
    }

    public void setResultInteger(int value) {
        if (taskContext == null) super.setResultInteger(value); else taskContext.setResultInteger(value);
    }

    public void setResultString(String key, String value) {
        if (taskContext == null) super.setResultString(key, value); else taskContext.setResultString(key, value);
    }

    public void setResultString(String value) {
        if (taskContext == null) super.setResultString(value); else taskContext.setResultString(value);
    }

    public void setResultDouble(String key, double value) {
        if (taskContext == null) super.setResultDouble(key, value); else taskContext.setResultDouble(key, value);
    }

    public void setResultDouble(double value) {
        if (taskContext == null) super.setResultDouble(value); else taskContext.setResultDouble(value);
    }

    public void setResultObject(String key, Object value) {
        if (taskContext == null) super.setResultObject(key, value); else taskContext.setResultObject(key, value);
    }

    public void setResultObject(Object value) {
        if (taskContext == null) super.setResultObject(value); else taskContext.setResultObject(value);
    }

    public Option<Boolean> getResultBoolean(String key) {
        return taskContext == null ? super.getResultBoolean(key) : taskContext.getResultBoolean(key);
    }

    public Option<Boolean> getResultBoolean() {
        return taskContext == null ? super.getResultBoolean() : taskContext.getResultBoolean();
    }

    public Option<Integer> getResultInteger(String key) {
        return taskContext == null ? super.getResultInteger(key) : taskContext.getResultInteger(key);
    }

    public Option<Integer> getResultInteger() {
        return taskContext == null ? super.getResultInteger() : taskContext.getResultInteger();
    }

    public Option<String> getResultString(String key) {
        return taskContext == null ? super.getResultString(key) : taskContext.getResultString(key);
    }

    public Option<String> getResultString() {
        return taskContext == null ? super.getResultString() : taskContext.getResultString();
    }

    public Option<Double> getResultDouble(String key) {
        return taskContext == null ? super.getResultDouble(key) : taskContext.getResultDouble(key);
    }

    public Option<Double> getResultDouble() {
        return taskContext == null ? super.getResultDouble() : taskContext.getResultDouble();
    }

    public Option<Object> getResultObject(String key) {
        return taskContext == null ? super.getResultObject(key) : taskContext.getResultObject(key);
    }

    public Option<Object> getResultObject() {
        return taskContext == null ? super.getResultObject() : taskContext.getResultObject();
    }

    public Try<Void> outputIsInput(int taskIndex) {
        return taskContext == null ? super.outputIsInput(taskIndex) : taskContext.outputIsInput(taskIndex);
    }

    public Try<Void> CopyInputToOutput(int taskIndex) {
        return taskContext == null ? super.CopyInputToOutput(taskIndex) : taskContext.CopyInputToOutput(taskIndex);
    }

    public void CopyInputToOutput() {
        if (taskContext == null) super.CopyInputToOutput(); else taskContext.CopyInputToOutput();
    }

    public void CopyOutputToResult() {
        if (taskContext == null) super.CopyOutputToResult(); else taskContext.CopyOutputToResult();
    }

    private java.util.UUID executionId;
    private String executionNodeId;
    private Values executionParameters;
    private java.util.Map<String, Values> namedInputs;
    private java.util.function.BooleanSupplier cancelled;
    private Values inherited = Values.empty();

    public MerakTaskContext(java.util.UUID id, String nodeId, Values parameters,
                            java.util.Map<String, Values> inputs, java.util.function.BooleanSupplier cancelled) {
        super(createNode(nodeId, inputs), createJob(parameters));
        this.executionId = java.util.Objects.requireNonNull(id, "jobId");
        this.executionNodeId = java.util.Objects.requireNonNull(nodeId, "nodeId");
        this.executionParameters = java.util.Objects.requireNonNull(parameters, "parameters");
        this.namedInputs = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(inputs));
        this.cancelled = java.util.Objects.requireNonNull(cancelled, "cancelled");
        java.util.Map<Integer, Option<merak.core.base.ValueMap>> numeric = new java.util.LinkedHashMap<>();
        inputs.forEach((name, value) -> numeric.put(numericIndex(name, numeric.size()), Option.of(value.toValueMap())));
        setInputValueMap(numeric);
        setExecutionContext(this);
    }

    private MerakTaskContext current() { return taskContext == null ? this : taskContext.executionContext(); }
    public java.util.UUID jobId() { return current().executionId; }
    public String nodeId() { return current().executionNodeId; }
    public Values parameters() { return current().executionParameters; }
    public java.util.Map<String, Values> inputs() { return current().namedInputs; }
    public Values input(String predecessor) {
        Values value = inputs().get(predecessor);
        if (value == null) throw new java.util.NoSuchElementException("Not a predecessor: " + predecessor);
        return value;
    }
    public boolean isCancelled() { return current().cancelled.getAsBoolean() || Thread.currentThread().isInterrupted(); }
    public void checkCancelled() throws InterruptedException {
        if (isCancelled()) throw new InterruptedException("Job execution cancelled");
    }
    public void setOutput(String key, Object value) { setOutputObject(java.util.Objects.requireNonNull(key, "key"), java.util.Objects.requireNonNull(value, "value")); }
    public void setResult(String key, Object value) { setResultObject(java.util.Objects.requireNonNull(key, "key"), java.util.Objects.requireNonNull(value, "value")); }
    public Values output() { return taskContext == null ? snapshotOutput() : taskContext.snapshotOutput(); }
    public Values result() { return taskContext == null ? snapshotResult() : taskContext.snapshotResult(); }
    public Values inheritedResult() { return current().inherited; }
    public void initializeInheritedResult(Values value) { inherited = java.util.Objects.requireNonNull(value, "value"); }
    public void publishAdaptedValues(Values output, Values result) { importExecutionValues(output, result); }

    private static int numericIndex(String id, int fallback) {
        try { return Integer.parseInt(id.startsWith("node.") ? id.substring(5) : id); }
        catch (NumberFormatException ignored) { return fallback; }
    }
    private static merak.core.task.TaskNode<?> createNode(String id, java.util.Map<String, Values> inputs) {
        java.util.Objects.requireNonNull(id, "nodeId"); java.util.Objects.requireNonNull(inputs, "inputs");
        var node = merak.core.task.tasknode.SerialPipelineTaskNode.create(id);
        java.util.List<Integer> indexes = new java.util.ArrayList<>();
        inputs.keySet().forEach(name -> indexes.add(numericIndex(name, indexes.size())));
        node.setTaskNodeIndex(numericIndex(id, 1)).setInEdgeIndexes(indexes.stream().mapToInt(Integer::intValue).toArray());
        return node;
    }
    private static merak.core.job.JobContext createJob(Values parameters) {
        var job = new merak.core.job.JobContext();
        var param = new JobParameter(); param.replace(java.util.Objects.requireNonNull(parameters, "parameters").toValueMap());
        job.setParam(param); return job;
    }
}
