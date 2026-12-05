package merak.core.task;

import merak.ExtData;
import merak.core.base.ValueMap;
import merak.core.job.*;
import io.vavr.Function2;
import io.vavr.control.Option;
import io.vavr.control.Try;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Map;

@Slf4j
public abstract class TaskContext {
    private merak.api.MerakTaskContext apiView;

    /** 每节点上下文只创建一个API视图；与上下文同生命周期，不使用线程缓存。 */
    public final merak.api.MerakTaskContext asMerakContext() {
        if (this instanceof merak.api.MerakTaskContext context) return context;
        if (apiView == null) apiView = new merak.api.MerakTaskContext(this);
        return apiView;
    }

    private merak.api.MerakTaskContext executionContext;

    public void setExecutionContext(merak.api.MerakTaskContext context) {
        executionContext = context;
    }

    public merak.api.MerakTaskContext executionContext() {
        return java.util.Objects.requireNonNull(executionContext, "Task is not executing");
    }

    private final TaskNode<?> taskNode;
    private final JobContext jobContext;

    private Map<Integer, Option<ValueMap>> inputValueMap;
    private Option<ValueMap> output;
    private Option<JobResult> result;
    private merak.api.Values inheritedResult = merak.api.Values.empty();
    private ValueMap inheritedResultView;

    public TaskContext(TaskNode<?> taskNode, JobContext jobContext) {
        this.taskNode = taskNode;
        this.jobContext = jobContext;
        this.output = Option.none();
        this.result = Option.none();
    }

    public JobContext getJobContext() {
        return this.jobContext;
    }

    public TaskNode<?> getTaskNode() {
        return taskNode;
    }

    public merak.api.Values snapshotOutput() {
        return output.isEmpty() ? merak.api.Values.empty() : merak.api.Values.from(output.get());
    }

    public merak.api.Values snapshotResult() {
        return result.isEmpty() ? merak.api.Values.empty() : merak.api.Values.from(result.get());
    }

    public void initializeInheritedValues(merak.api.Values values) {
        inheritedResult = java.util.Objects.requireNonNull(values, "inheritedResult");
        inheritedResultView = null;
    }

    public merak.api.Values inheritedValues() {
        return inheritedResult;
    }

    public TaskInputs<merak.api.Values> snapshotInputs() {
        TaskInputs<merak.api.Values> snapshot =
                new TaskInputs<>(inputValueMap == null ? 0 : inputValueMap.size());
        if (inputValueMap != null)
            inputValueMap.forEach(
                    (index, value) ->
                            value.forEach(
                                    values ->
                                            snapshot.addInput(
                                                    index, merak.api.Values.from(values))));
        return snapshot;
    }

    private ValueMap inheritedForRead() {
        if (inheritedResultView == null) inheritedResultView = inheritedResult.toValueMap();
        return inheritedResultView;
    }

    private ValueMap resultForRead(String key) {
        return result.isDefined() && result.get().containsKey(key)
                ? result.get()
                : inheritedForRead();
    }

    private ValueMap resultForRead() {
        return result.isDefined() && result.get().defaultValue() != null
                ? result.get()
                : inheritedForRead();
    }

    public void importExecutionValues(merak.api.Values newOutput, merak.api.Values newResult) {
        output = Option.of(newOutput.toValueMap());
        JobResult merged = new JobResult();
        newResult.copyTo(merged);
        result = Option.of(merged);
    }

    /** @deprecated 保留二进制签名，无运行时调用；使用输入/输出公开方法。 */
    @Deprecated(since = "1.0", forRemoval = false)
    protected void updateInOut(TaskNode<?> taskNode) {}

    protected ValueMap getOutput() {
        return output.getOrNull();
    }

    protected JobResult getResult() {
        return result.getOrNull();
    }

    protected Map<Integer, Option<ValueMap>> getInputValueMap() {
        return inputValueMap;
    }

    protected void setInputValueMap(Map<Integer, Option<ValueMap>> inputValueMap) {
        this.inputValueMap = inputValueMap;
    }

    private int[] getInEdgeIndexes() {
        return taskNode.getInEdgeIndexes();
    }

    private Try<Void> verifyInEdgeIndex(int taskIndex) {
        return Try.run(
                () -> {
                    if (Arrays.stream(getInEdgeIndexes()).noneMatch(idx -> idx == taskIndex)) {
                        throw new IndexOutOfBoundsException(
                                String.format(
                                        "verifyInEdgeIndex failed, taskIndex: %s is not "
                                                + "in the in edge:%s range",
                                        taskIndex, Arrays.toString(getInEdgeIndexes())));
                    }
                    if (!inputValueMap.containsKey(taskIndex)) {
                        throw new IndexOutOfBoundsException(
                                String.format(
                                        "verifyInEdgeIndex failed, inputValueMap not "
                                                + "taskIndex key:%s, keys:%s",
                                        taskIndex, inputValueMap.keySet()));
                    }
                });
    }

    private ValueMap createOrGetOutput() {
        return output.orElse(
                        () -> {
                            output = Option.some(new ValueMap());
                            return output;
                        })
                .get();
    }

    protected JobResult createOrGetJobResult() {
        return result.orElse(
                        () -> {
                            result = Option.some(new JobResult());
                            return result;
                        })
                .get();
    }

    public JobParameter getJobParameter() {
        return jobContext.getParam();
    }

    public ExtData getExtData() {
        return jobContext.getExtData();
    }

    public JobManager getJobManager() {
        return jobContext.getJobInfo().getJobManager();
    }

    public int getTaskIndex() {
        if (executionContext != null
                && merak.internal.InputAliases.index(executionContext.nodeId()).isEmpty()) {
            throw new UnsupportedOperationException(
                    "Named node has no integer index; use nodeId()");
        }
        return taskNode.getTaskNodeIndex();
    }

    public int inputCount() {
        return executionContext == null
                ? getInputValueMap().size()
                : executionContext.inputs().size();
    }

    public <R, T extends Try<R>> Try<R> inputIsType(
            int taskIndex, String key, Function2<ValueMap, String, T> f) {
        return verifyInEdgeIndex(taskIndex)
                .flatMap((v) -> inputValueMap.get(taskIndex).map(m -> f.apply(m, key)).get());
    }

    public <R, T extends Option<R>> R inputIsTypeOrDefault(
            int taskIndex, String key, Function2<ValueMap, String, T> f, R defaultValue) {
        return verifyInEdgeIndex(taskIndex)
                .map(
                        (v) ->
                                inputValueMap
                                        .getOrDefault(taskIndex, Option.none())
                                        .flatMap(m -> f.apply(m, key))
                                        .orElse(Option.of(defaultValue))
                                        .get())
                .getOrElse(defaultValue);
    }

    public Try<Boolean> inputIsBoolean(int taskIndex, String key) {
        return inputIsType(taskIndex, key, ValueMap::getBooleanOrElseThrow);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, boolean defaultValue) {
        return inputIsTypeOrDefault(taskIndex, null, (p, k) -> p.getBoolean(), defaultValue);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, String key, boolean defaultValue) {
        return inputIsTypeOrDefault(taskIndex, key, ValueMap::getBoolean, defaultValue);
    }

    public Try<Integer> inputIsInteger(int taskIndex, String key) {
        return inputIsType(taskIndex, key, ValueMap::getIntegerOrElseThrow);
    }

    public int inputIsIntegerOrDefault(int taskIndex, int defaultValue) {
        return inputIsTypeOrDefault(taskIndex, null, (p, k) -> p.getInteger(), defaultValue);
    }

    public int inputIsIntegerOrDefault(int taskIndex, String key, int defaultValue) {
        return inputIsTypeOrDefault(taskIndex, key, ValueMap::getInteger, defaultValue);
    }

    public Try<String> inputIsString(int taskIndex, String key) {
        return inputIsType(taskIndex, key, ValueMap::getStringOrElseThrow);
    }

    public String inputIsStringOrDefault(int taskIndex, String key, String defaultValue) {
        return inputIsTypeOrDefault(taskIndex, key, ValueMap::getString, defaultValue);
    }

    public String inputIsStringOrDefault(int taskIndex, String defaultValue) {
        return inputIsTypeOrDefault(taskIndex, null, (p, k) -> p.getString(), defaultValue);
    }

    public Try<Double> inputIsDouble(int taskIndex, String key) {
        return inputIsType(taskIndex, key, ValueMap::getDoubleOrElseThrow);
    }

    public double inputIsDoubleOrDefault(int taskIndex, String key, double defaultValue) {
        return inputIsTypeOrDefault(taskIndex, key, ValueMap::getDouble, defaultValue);
    }

    public double inputIsDoubleOrDefault(int taskIndex, double defaultValue) {
        return inputIsTypeOrDefault(taskIndex, null, (p, k) -> p.getDouble(), defaultValue);
    }

    public Try<Object> inputIsObject(int taskIndex, String key) {
        return inputIsType(taskIndex, key, ValueMap::getObjectOrElseThrow);
    }

    public Object inputIsObjectOrDefault(int taskIndex, String key, Object defaultValue) {
        return inputIsTypeOrDefault(taskIndex, key, ValueMap::getObject, defaultValue);
    }

    public Object inputIsObjectOrDefault(int taskIndex, Object defaultValue) {
        return inputIsTypeOrDefault(taskIndex, null, (p, k) -> p.getObject(), defaultValue);
    }

    public void setOutputBoolean(String key, boolean value) {
        createOrGetOutput().setBoolean(key, value);
    }

    public void setOutputBoolean(boolean value) {
        createOrGetOutput().setBoolean(value);
    }

    public void setOutputInteger(String key, int value) {
        createOrGetOutput().setInteger(key, value);
    }

    public void setOutputInteger(int value) {
        createOrGetOutput().setInteger(value);
    }

    public void setOutputString(String key, String value) {
        createOrGetOutput().setString(key, value);
    }

    public void setOutputString(String value) {
        createOrGetOutput().setString(value);
    }

    public void setOutputDouble(String key, double value) {
        createOrGetOutput().setDouble(key, value);
    }

    public void setOutputDouble(double value) {
        createOrGetOutput().setDouble(value);
    }

    public void setOutputObject(String key, Object value) {
        createOrGetOutput().setObject(key, value);
    }

    public void setOutputObject(Object value) {
        createOrGetOutput().setObject(value);
    }

    public void setResultBoolean(boolean value) {
        createOrGetJobResult().setBoolean(value);
    }

    public void setResultBoolean(String key, boolean value) {
        createOrGetJobResult().setBoolean(key, value);
    }

    public void setResultInteger(String key, int value) {
        createOrGetJobResult().setInteger(key, value);
    }

    public void setResultInteger(int value) {
        createOrGetJobResult().setInteger(value);
    }

    public void setResultString(String key, String value) {
        createOrGetJobResult().setString(key, value);
    }

    public void setResultString(String value) {
        createOrGetJobResult().setString(value);
    }

    public void setResultDouble(String key, double value) {
        createOrGetJobResult().setDouble(key, value);
    }

    public void setResultDouble(double value) {
        createOrGetJobResult().setDouble(value);
    }

    public void setResultObject(String key, Object value) {
        createOrGetJobResult().setObject(key, value);
    }

    public void setResultObject(Object value) {
        createOrGetJobResult().setObject(value);
    }

    public Option<Boolean> getResultBoolean(String key) {
        return resultForRead(key).getBoolean(key);
    }

    public Option<Boolean> getResultBoolean() {
        return resultForRead().getBoolean();
    }

    public Option<Integer> getResultInteger(String key) {
        return resultForRead(key).getInteger(key);
    }

    public Option<Integer> getResultInteger() {
        return resultForRead().getInteger();
    }

    public Option<String> getResultString(String key) {
        return resultForRead(key).getString(key);
    }

    public Option<String> getResultString() {
        return resultForRead().getString();
    }

    public Option<Double> getResultDouble(String key) {
        return resultForRead(key).getDouble(key);
    }

    public Option<Double> getResultDouble() {
        return resultForRead().getDouble();
    }

    public Option<Object> getResultObject(String key) {
        return resultForRead(key).getObject(key);
    }

    public Option<Object> getResultObject() {
        return resultForRead().getObject();
    }

    public Try<Void> outputIsInput(int taskIndex) {
        return Try.run(
                () ->
                        verifyInEdgeIndex(taskIndex)
                                .map(
                                        (v) -> {
                                            output = inputValueMap.get(taskIndex);
                                            return null;
                                        })
                                .get());
    }

    public Try<Void> CopyInputToOutput(int taskIndex) {
        return Try.run(
                () ->
                        verifyInEdgeIndex(taskIndex)
                                .map(
                                        (v) ->
                                                inputValueMap
                                                        .getOrDefault(taskIndex, Option.none())
                                                        .peek(
                                                                input ->
                                                                        createOrGetOutput()
                                                                                .from(input)))
                                .get());
    }

    public void CopyInputToOutput() {
        inputValueMap.forEach((k, v) -> v.peek(r -> createOrGetOutput().from(r)));
    }

    public void CopyOutputToResult() {
        output.peek(output -> createOrGetJobResult().from(output));
    }
}
