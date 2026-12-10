package merak.api;

import merak.ExtData;
import merak.core.base.ValueMap;
import merak.core.job.*;
import merak.core.task.TaskInputs;
import merak.core.task.TaskNode;
import io.vavr.Function2;
import io.vavr.control.Option;
import io.vavr.control.Try;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Map;

/** 同步任务与策略流水线共用的唯一上下文；每个节点尝试拥有一份数据与控制状态。 */
@Slf4j
public final class MerakTaskContext {
    private TaskNode<?> taskNode;
    private final JobContext jobContext;

    private Map<Integer, Option<ValueMap>> inputValueMap;
    private Option<ValueMap> output;
    private Option<ValueMap> result;
    private merak.api.Values inheritedResult = merak.api.Values.empty();
    private ValueMap inheritedResultView;

    private MerakTaskContext(TaskNode<?> taskNode, JobContext jobContext) {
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

    public void initializeInheritedResult(merak.api.Values values) {
        inheritedResult = java.util.Objects.requireNonNull(values, "inheritedResult");
        inheritedResultView = null;
    }

    public merak.api.Values inheritedResult() {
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
        ValueMap merged = new ValueMap();
        newResult.copyTo(merged);
        result = Option.of(merged);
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

    private ValueMap createOrGetResult() {
        return result.orElse(
                        () -> {
                            result = Option.some(new ValueMap());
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
        if (executionNodeId != null
                && merak.internal.InputAliases.index(executionNodeId).isEmpty()) {
            throw new UnsupportedOperationException(
                    "Named node has no integer index; use nodeId()");
        }
        return taskNode.getTaskNodeIndex();
    }

    public int inputCount() {
        return namedInputs.size();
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
        createOrGetResult().setBoolean(value);
    }

    public void setResultBoolean(String key, boolean value) {
        createOrGetResult().setBoolean(key, value);
    }

    public void setResultInteger(String key, int value) {
        createOrGetResult().setInteger(key, value);
    }

    public void setResultInteger(int value) {
        createOrGetResult().setInteger(value);
    }

    public void setResultString(String key, String value) {
        createOrGetResult().setString(key, value);
    }

    public void setResultString(String value) {
        createOrGetResult().setString(value);
    }

    public void setResultDouble(String key, double value) {
        createOrGetResult().setDouble(key, value);
    }

    public void setResultDouble(double value) {
        createOrGetResult().setDouble(value);
    }

    public void setResultObject(String key, Object value) {
        createOrGetResult().setObject(key, value);
    }

    public void setResultObject(Object value) {
        createOrGetResult().setObject(value);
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
        output.peek(output -> createOrGetResult().from(output));
    }

    /** 构图后的策略节点只补充同一上下文的节点元数据，不创建包装视图。 */
    public void initializeTaskNode(TaskNode<?> node) {
        taskNode = java.util.Objects.requireNonNull(node, "node");
    }

    private java.util.UUID executionId;
    private String executionNodeId;
    private Values executionParameters;
    private java.util.Map<String, Values> namedInputs;
    private Values boundInputs = Values.empty();
    private boolean boundInputsInitialized;
    private java.util.function.BooleanSupplier cancelled;
    private AttemptIdentity executionAttempt;
    private java.util.function.Function<Runnable, CancellationRegistration> cancellationActions;
    private TaskEventSink eventSink = TaskEventSink.unavailable();
    private boolean eventsInitialized;

    public void initializeEvents(TaskEventSink sink) {
        var target = this;
        if (target.eventsInitialized)
            throw new IllegalStateException("Task events already initialized");
        target.eventSink = java.util.Objects.requireNonNull(sink, "sink");
        target.eventsInitialized = true;
    }

    public TaskEventSink events() {
        return this.eventSink;
    }

    public TaskStateAccess state() {
        return events().state();
    }

    public GraphEvolutionAccess evolution() {
        return events().evolution();
    }

    public MerakTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            java.util.Map<String, Values> inputs,
            java.util.function.BooleanSupplier cancelled) {
        this(
                java.util.Objects.requireNonNull(attempt, "attempt").node().runId(),
                attempt.node().nodeId(),
                parameters,
                inputs,
                cancelled);
        executionAttempt = attempt;
    }

    public MerakTaskContext(
            AttemptIdentity attempt,
            Values parameters,
            java.util.Map<String, Values> inputs,
            java.util.function.BooleanSupplier cancelled,
            java.util.function.Function<Runnable, CancellationRegistration> cancellationActions) {
        this(attempt, parameters, inputs, cancelled);
        this.cancellationActions =
                java.util.Objects.requireNonNull(cancellationActions, "cancellationActions");
    }

    /** 在外部操作开始前登记；容量不足会拒绝。动作在取消/失败时异步请求，正常完成会撤销。 */
    public CancellationRegistration onCancellation(Runnable action) {
        java.util.Objects.requireNonNull(action, "action");
        var register = this.cancellationActions;
        if (register == null)
            throw new UnsupportedOperationException(
                    "Manual context has no cancellation action scope");
        return register.apply(action);
    }

    /** 引擎中的上下文提供确切尝试；手工数据上下文可不绑定运行时尝试身份。 */
    public java.util.Optional<AttemptIdentity> attemptIdentity() {
        return java.util.Optional.ofNullable(this.executionAttempt);
    }

    public MerakTaskContext(
            java.util.UUID id,
            String nodeId,
            Values parameters,
            java.util.Map<String, Values> inputs,
            java.util.function.BooleanSupplier cancelled) {
        this(createNode(nodeId, inputs), createJob(parameters));
        this.executionId = java.util.Objects.requireNonNull(id, "jobId");
        this.executionNodeId = java.util.Objects.requireNonNull(nodeId, "nodeId");
        this.executionParameters = java.util.Objects.requireNonNull(parameters, "parameters");
        this.namedInputs =
                java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(inputs));
        this.cancelled = java.util.Objects.requireNonNull(cancelled, "cancelled");
        java.util.Map<Integer, Option<merak.core.base.ValueMap>> numeric =
                new java.util.LinkedHashMap<>();
        merak.internal.InputAliases.indexes(inputs.keySet())
                .forEach(
                        (index, name) ->
                                numeric.put(index, Option.of(inputs.get(name).toValueMap())));
        inputValueMap = numeric;
    }

    public java.util.UUID jobId() {
        return this.executionId;
    }

    public String nodeId() {
        return this.executionNodeId;
    }

    public Values parameters() {
        return this.executionParameters;
    }

    public Values boundInputs() {
        return this.boundInputs;
    }

    public void initializeBoundInputs(Values values) {
        MerakTaskContext context = this;
        if (context.boundInputsInitialized)
            throw new IllegalStateException("Bound inputs already initialized");
        context.boundInputs = java.util.Objects.requireNonNull(values, "boundInputs");
        context.boundInputsInitialized = true;
    }

    public java.util.Map<String, Values> inputs() {
        return this.namedInputs;
    }

    public Values input(String predecessor) {
        Values value = inputs().get(predecessor);
        if (value == null)
            throw new java.util.NoSuchElementException("Not a predecessor: " + predecessor);
        return value;
    }

    public boolean isCancelled() {
        return this.cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    public void checkCancelled() throws InterruptedException {
        if (isCancelled()) throw new InterruptedException("Job execution cancelled");
    }

    public void setOutput(String key, Object value) {
        setOutputObject(
                java.util.Objects.requireNonNull(key, "key"),
                java.util.Objects.requireNonNull(value, "value"));
    }

    public void setResult(String key, Object value) {
        setResultObject(
                java.util.Objects.requireNonNull(key, "key"),
                java.util.Objects.requireNonNull(value, "value"));
    }

    public Values output() {
        return snapshotOutput();
    }

    public Values result() {
        return snapshotResult();
    }

    private merak.graph.NodeControls controls = merak.graph.NodeControls.defaults();
    private java.util.Map<String, InputOutcome> inputOutcomes = java.util.Map.of();
    private java.util.Optional<String> joinWinner = java.util.Optional.empty();
    private java.util.Optional<java.util.Set<String>> selectedBranches = java.util.Optional.empty();
    private boolean controlsInitialized;

    public void initializeControls(
            merak.graph.NodeControls controls,
            java.util.Map<String, InputOutcome> inputs,
            java.util.Optional<String> winner) {
        var target = this;
        if (target.controlsInitialized)
            throw new IllegalStateException("Node controls already initialized");
        target.controls = java.util.Objects.requireNonNull(controls, "controls");
        target.inputOutcomes =
                java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(inputs));
        target.joinWinner = java.util.Objects.requireNonNull(winner, "winner");
        target.controlsInitialized = true;
    }

    public java.util.Set<String> allowedBranches() {
        return this.controls.ports().keySet();
    }

    public java.util.Map<String, InputOutcome> inputOutcomes() {
        return this.inputOutcomes;
    }

    public java.util.Optional<String> joinWinner() {
        return this.joinWinner;
    }

    public void selectBranches(java.util.Set<String> branches) {
        var target = this;
        java.util.Set<String> selected;
        if (target.evolutionRequest.isPresent())
            throw new InvalidBranchSelectionException(
                    "Branch selection cannot be combined with graph evolution");
        try {
            selected = java.util.Set.copyOf(branches);
            target.controls.validateSelection(selected);
        } catch (IllegalArgumentException | NullPointerException invalid) {
            throw new InvalidBranchSelectionException(
                    "Selection must use this node's declared branch ports");
        }
        if (target.selectedBranches.isPresent())
            throw new InvalidBranchSelectionException(
                    "Branch selection already supplied for this node attempt");
        target.selectedBranches = java.util.Optional.of(selected);
    }

    public java.util.Optional<java.util.Set<String>> selectedBranches() {
        return this.selectedBranches;
    }

    private java.util.Set<String> allowedFanOuts = java.util.Set.of();
    private java.util.Optional<FanOutRequest> fanOutRequest = java.util.Optional.empty();
    private boolean fanOutsInitialized;

    public void initializeFanOuts(java.util.Set<String> names) {
        var target = this;
        if (target.fanOutsInitialized)
            throw new IllegalStateException("Fan-out declarations already initialized");
        target.allowedFanOuts = java.util.Set.copyOf(names);
        target.fanOutsInitialized = true;
    }

    public java.util.Set<String> allowedFanOuts() {
        return this.allowedFanOuts;
    }

    /** 节点末尾控制动作；子结果在本节点完成后提供给后继，不阻塞worker等待。 */
    public void requestFanOut(FanOutRequest request) {
        var target = this;
        if (request == null || !target.allowedFanOuts.contains(request.definition()))
            throw new InvalidFanOutRequestException(
                    "Fan-out request must name a declaration allowed by this node");
        if (target.fanOutRequest.isPresent()
                || target.loopRequest.isPresent()
                || target.waitRequest.isPresent()
                || target.evolutionRequest.isPresent())
            throw new InvalidFanOutRequestException(
                    "Dynamic control action already requested for this attempt");
        target.fanOutRequest = java.util.Optional.of(request);
    }

    public java.util.Optional<FanOutRequest> requestedFanOut() {
        return this.fanOutRequest;
    }

    private java.util.Set<String> allowedLoops = java.util.Set.of();
    private java.util.Optional<LoopRequest> loopRequest = java.util.Optional.empty();
    private boolean loopsInitialized;

    public void initializeLoops(java.util.Set<String> names) {
        var target = this;
        if (target.loopsInitialized)
            throw new IllegalStateException("Loop declarations already initialized");
        target.allowedLoops = java.util.Set.copyOf(names);
        target.loopsInitialized = true;
    }

    public java.util.Set<String> allowedLoops() {
        return this.allowedLoops;
    }

    public void requestLoop(LoopRequest request) {
        var target = this;
        if (request == null || !target.allowedLoops.contains(request.definition()))
            throw new InvalidLoopRequestException(
                    "Loop request must name a declaration allowed by this node");
        if (target.loopRequest.isPresent()
                || target.fanOutRequest.isPresent()
                || target.waitRequest.isPresent()
                || target.evolutionRequest.isPresent())
            throw new InvalidLoopRequestException(
                    "Dynamic control action already requested for this attempt");
        target.loopRequest = java.util.Optional.of(request);
    }

    public java.util.Optional<LoopRequest> requestedLoop() {
        return this.loopRequest;
    }

    private java.util.Optional<WaitRequest> waitRequest = java.util.Optional.empty();

    public void requestEventWait(WaitRequest request) {
        var target = this;
        if (target.waitRequest.isPresent()
                || target.loopRequest.isPresent()
                || target.fanOutRequest.isPresent()
                || target.evolutionRequest.isPresent())
            throw new InvalidWaitRequestException(
                    "Dynamic control action already requested for this attempt");
        target.waitRequest =
                java.util.Optional.of(java.util.Objects.requireNonNull(request, "request"));
    }

    public java.util.Optional<WaitRequest> requestedEventWait() {
        return this.waitRequest;
    }

    private java.util.Optional<GraphEvolutionRequest> evolutionRequest = java.util.Optional.empty();
    private java.util.Set<GraphEvolutionMode> evolutionModes = java.util.Set.of();
    private boolean evolutionInitialized;

    public void initializeGraphEvolution(java.util.Set<GraphEvolutionMode> modes) {
        var target = this;
        if (target.evolutionInitialized)
            throw new IllegalStateException("Graph evolution already initialized");
        target.evolutionModes = java.util.Set.copyOf(modes);
        target.evolutionInitialized = true;
    }

    public void requestGraphEvolution(GraphEvolutionRequest request) {
        var target = this;
        java.util.Objects.requireNonNull(request, "request");
        if (!target.evolutionModes.contains(request.mode()))
            throw new GraphEvolutionException(GraphEvolutionException.Reason.DISABLED);
        if (target.evolutionRequest.isPresent()
                || target.waitRequest.isPresent()
                || target.loopRequest.isPresent()
                || target.fanOutRequest.isPresent()
                || target.selectedBranches().isPresent())
            throw new GraphEvolutionException(GraphEvolutionException.Reason.INVALID_BOUNDARY);
        target.evolutionRequest = java.util.Optional.of(request);
    }

    public java.util.Optional<GraphEvolutionRequest> requestedGraphEvolution() {
        return this.evolutionRequest;
    }

    private static merak.core.task.TaskNode<?> createNode(
            String id, java.util.Map<String, Values> inputs) {
        java.util.Objects.requireNonNull(id, "nodeId");
        java.util.Objects.requireNonNull(inputs, "inputs");
        var node = merak.core.task.tasknode.SerialPipelineTaskNode.create(id);
        var indexes = merak.internal.InputAliases.indexes(inputs.keySet());
        node.setTaskNodeIndex(
                        merak.internal.InputAliases.index(id)
                                .orElse(merak.core.task.TaskNode.NULL_TASK_ID))
                .setInEdgeIndexes(indexes.keySet().stream().mapToInt(Integer::intValue).toArray());
        return node;
    }

    private static merak.core.job.JobContext createJob(Values parameters) {
        var job = new merak.core.job.JobContext();
        var param = new JobParameter();
        param.replace(java.util.Objects.requireNonNull(parameters, "parameters").toValueMap());
        job.setParam(param.freeze());
        return job;
    }

    public void initializeJobMetadata(
            String name, merak.MerakConfigurator configuration, ExtData ext) {
        var job = getJobContext();
        job.setConf(configuration.toBuilder().build());
        job.setExtData(ext);
        var info =
                merak.core.job.JobInfo.builder()
                        .jobName(name)
                        .jobManager(new JobManager(configuration, name))
                        .jobContext(job)
                        .build();
        job.setJobInfo(info);
    }
}
