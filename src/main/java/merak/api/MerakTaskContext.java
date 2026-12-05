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
        while (taskContext instanceof MerakTaskContext view && view.taskContext != null)
            taskContext = view.taskContext;
        this.taskContext = taskContext;
    }

    @Override
    public MerakTaskContext executionContext() {
        return taskContext == null ? super.executionContext() : taskContext.executionContext();
    }

    @Override
    public void setExecutionContext(MerakTaskContext context) {
        if (taskContext == null) super.setExecutionContext(context);
        else taskContext.setExecutionContext(context);
    }

    @Override
    public Values snapshotOutput() {
        return taskContext == null ? super.snapshotOutput() : taskContext.snapshotOutput();
    }

    @Override
    public Values snapshotResult() {
        return taskContext == null ? super.snapshotResult() : taskContext.snapshotResult();
    }

    @Override
    public void importExecutionValues(Values output, Values result) {
        if (taskContext == null) super.importExecutionValues(output, result);
        else taskContext.importExecutionValues(output, result);
    }

    @Override
    public void initializeInheritedValues(Values values) {
        if (taskContext == null) super.initializeInheritedValues(values);
        else taskContext.initializeInheritedValues(values);
    }

    @Override
    public Values inheritedValues() {
        return taskContext == null ? super.inheritedValues() : taskContext.inheritedValues();
    }

    @Override
    public merak.core.task.TaskInputs<Values> snapshotInputs() {
        return taskContext == null ? super.snapshotInputs() : taskContext.snapshotInputs();
    }

    @Override
    public <R, T extends Try<R>> Try<R> inputIsType(
            int index, String key, io.vavr.Function2<merak.core.base.ValueMap, String, T> reader) {
        return taskContext == null
                ? super.inputIsType(index, key, reader)
                : taskContext.inputIsType(index, key, reader);
    }

    @Override
    public <R, T extends Option<R>> R inputIsTypeOrDefault(
            int index,
            String key,
            io.vavr.Function2<merak.core.base.ValueMap, String, T> reader,
            R fallback) {
        return taskContext == null
                ? super.inputIsTypeOrDefault(index, key, reader, fallback)
                : taskContext.inputIsTypeOrDefault(index, key, reader, fallback);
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
        return taskContext == null
                ? super.inputIsBoolean(taskIndex, key)
                : taskContext.inputIsBoolean(taskIndex, key);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, boolean defaultValue) {
        return taskContext == null
                ? super.inputIsBooleanOrDefault(taskIndex, defaultValue)
                : taskContext.inputIsBooleanOrDefault(taskIndex, defaultValue);
    }

    public boolean inputIsBooleanOrDefault(int taskIndex, String key, boolean defaultValue) {
        return taskContext == null
                ? super.inputIsBooleanOrDefault(taskIndex, key, defaultValue)
                : taskContext.inputIsBooleanOrDefault(taskIndex, key, defaultValue);
    }

    public Try<Integer> inputIsInteger(int taskIndex, String key) {
        return taskContext == null
                ? super.inputIsInteger(taskIndex, key)
                : taskContext.inputIsInteger(taskIndex, key);
    }

    public int inputIsIntegerOrDefault(int taskIndex, int defaultValue) {
        return taskContext == null
                ? super.inputIsIntegerOrDefault(taskIndex, defaultValue)
                : taskContext.inputIsIntegerOrDefault(taskIndex, defaultValue);
    }

    public int inputIsIntegerOrDefault(int taskIndex, String key, int defaultValue) {
        return taskContext == null
                ? super.inputIsIntegerOrDefault(taskIndex, key, defaultValue)
                : taskContext.inputIsIntegerOrDefault(taskIndex, key, defaultValue);
    }

    public Try<String> inputIsString(int taskIndex, String key) {
        return taskContext == null
                ? super.inputIsString(taskIndex, key)
                : taskContext.inputIsString(taskIndex, key);
    }

    public String inputIsStringOrDefault(int taskIndex, String key, String defaultValue) {
        return taskContext == null
                ? super.inputIsStringOrDefault(taskIndex, key, defaultValue)
                : taskContext.inputIsStringOrDefault(taskIndex, key, defaultValue);
    }

    public String inputIsStringOrDefault(int taskIndex, String defaultValue) {
        return taskContext == null
                ? super.inputIsStringOrDefault(taskIndex, defaultValue)
                : taskContext.inputIsStringOrDefault(taskIndex, defaultValue);
    }

    public Try<Double> inputIsDouble(int taskIndex, String key) {
        return taskContext == null
                ? super.inputIsDouble(taskIndex, key)
                : taskContext.inputIsDouble(taskIndex, key);
    }

    public double inputIsDoubleOrDefault(int taskIndex, String key, double defaultValue) {
        return taskContext == null
                ? super.inputIsDoubleOrDefault(taskIndex, key, defaultValue)
                : taskContext.inputIsDoubleOrDefault(taskIndex, key, defaultValue);
    }

    public double inputIsDoubleOrDefault(int taskIndex, double defaultValue) {
        return taskContext == null
                ? super.inputIsDoubleOrDefault(taskIndex, defaultValue)
                : taskContext.inputIsDoubleOrDefault(taskIndex, defaultValue);
    }

    public Try<Object> inputIsObject(int taskIndex, String key) {
        return taskContext == null
                ? super.inputIsObject(taskIndex, key)
                : taskContext.inputIsObject(taskIndex, key);
    }

    public Object inputIsObjectOrDefault(int taskIndex, String key, Object defaultValue) {
        return taskContext == null
                ? super.inputIsObjectOrDefault(taskIndex, key, defaultValue)
                : taskContext.inputIsObjectOrDefault(taskIndex, key, defaultValue);
    }

    public Object inputIsObjectOrDefault(int taskIndex, Object defaultValue) {
        return taskContext == null
                ? super.inputIsObjectOrDefault(taskIndex, defaultValue)
                : taskContext.inputIsObjectOrDefault(taskIndex, defaultValue);
    }

    public void setOutputBoolean(String key, boolean value) {
        if (taskContext == null) super.setOutputBoolean(key, value);
        else taskContext.setOutputBoolean(key, value);
    }

    public void setOutputBoolean(boolean value) {
        if (taskContext == null) super.setOutputBoolean(value);
        else taskContext.setOutputBoolean(value);
    }

    public void setOutputInteger(String key, int value) {
        if (taskContext == null) super.setOutputInteger(key, value);
        else taskContext.setOutputInteger(key, value);
    }

    public void setOutputInteger(int value) {
        if (taskContext == null) super.setOutputInteger(value);
        else taskContext.setOutputInteger(value);
    }

    public void setOutputString(String key, String value) {
        if (taskContext == null) super.setOutputString(key, value);
        else taskContext.setOutputString(key, value);
    }

    public void setOutputString(String value) {
        if (taskContext == null) super.setOutputString(value);
        else taskContext.setOutputString(value);
    }

    public void setOutputDouble(String key, double value) {
        if (taskContext == null) super.setOutputDouble(key, value);
        else taskContext.setOutputDouble(key, value);
    }

    public void setOutputDouble(double value) {
        if (taskContext == null) super.setOutputDouble(value);
        else taskContext.setOutputDouble(value);
    }

    public void setOutputObject(String key, Object value) {
        if (taskContext == null) super.setOutputObject(key, value);
        else taskContext.setOutputObject(key, value);
    }

    public void setOutputObject(Object value) {
        if (taskContext == null) super.setOutputObject(value);
        else taskContext.setOutputObject(value);
    }

    public void setResultBoolean(boolean value) {
        if (taskContext == null) super.setResultBoolean(value);
        else taskContext.setResultBoolean(value);
    }

    public void setResultBoolean(String key, boolean value) {
        if (taskContext == null) super.setResultBoolean(key, value);
        else taskContext.setResultBoolean(key, value);
    }

    public void setResultInteger(String key, int value) {
        if (taskContext == null) super.setResultInteger(key, value);
        else taskContext.setResultInteger(key, value);
    }

    public void setResultInteger(int value) {
        if (taskContext == null) super.setResultInteger(value);
        else taskContext.setResultInteger(value);
    }

    public void setResultString(String key, String value) {
        if (taskContext == null) super.setResultString(key, value);
        else taskContext.setResultString(key, value);
    }

    public void setResultString(String value) {
        if (taskContext == null) super.setResultString(value);
        else taskContext.setResultString(value);
    }

    public void setResultDouble(String key, double value) {
        if (taskContext == null) super.setResultDouble(key, value);
        else taskContext.setResultDouble(key, value);
    }

    public void setResultDouble(double value) {
        if (taskContext == null) super.setResultDouble(value);
        else taskContext.setResultDouble(value);
    }

    public void setResultObject(String key, Object value) {
        if (taskContext == null) super.setResultObject(key, value);
        else taskContext.setResultObject(key, value);
    }

    public void setResultObject(Object value) {
        if (taskContext == null) super.setResultObject(value);
        else taskContext.setResultObject(value);
    }

    public Option<Boolean> getResultBoolean(String key) {
        return taskContext == null
                ? super.getResultBoolean(key)
                : taskContext.getResultBoolean(key);
    }

    public Option<Boolean> getResultBoolean() {
        return taskContext == null ? super.getResultBoolean() : taskContext.getResultBoolean();
    }

    public Option<Integer> getResultInteger(String key) {
        return taskContext == null
                ? super.getResultInteger(key)
                : taskContext.getResultInteger(key);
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
        return taskContext == null
                ? super.outputIsInput(taskIndex)
                : taskContext.outputIsInput(taskIndex);
    }

    public Try<Void> CopyInputToOutput(int taskIndex) {
        return taskContext == null
                ? super.CopyInputToOutput(taskIndex)
                : taskContext.CopyInputToOutput(taskIndex);
    }

    public void CopyInputToOutput() {
        if (taskContext == null) super.CopyInputToOutput();
        else taskContext.CopyInputToOutput();
    }

    public void CopyOutputToResult() {
        if (taskContext == null) super.CopyOutputToResult();
        else taskContext.CopyOutputToResult();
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
        var target = current();
        if (target.eventsInitialized)
            throw new IllegalStateException("Task events already initialized");
        target.eventSink = java.util.Objects.requireNonNull(sink, "sink");
        target.eventsInitialized = true;
    }

    public TaskEventSink events() {
        return current().eventSink;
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
        var register = current().cancellationActions;
        if (register == null)
            throw new UnsupportedOperationException(
                    "Manual context has no cancellation action scope");
        return register.apply(action);
    }

    /** 引擎中的上下文提供确切尝试；手工构造的兼容上下文可能没有此身份。 */
    public java.util.Optional<AttemptIdentity> attemptIdentity() {
        return java.util.Optional.ofNullable(current().executionAttempt);
    }

    public MerakTaskContext(
            java.util.UUID id,
            String nodeId,
            Values parameters,
            java.util.Map<String, Values> inputs,
            java.util.function.BooleanSupplier cancelled) {
        super(createNode(nodeId, inputs), createJob(parameters));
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
        setInputValueMap(numeric);
        setExecutionContext(this);
    }

    private MerakTaskContext current() {
        return taskContext == null ? this : taskContext.executionContext();
    }

    public java.util.UUID jobId() {
        return current().executionId;
    }

    public String nodeId() {
        return current().executionNodeId;
    }

    public Values parameters() {
        return current().executionParameters;
    }

    public Values boundInputs() {
        return current().boundInputs;
    }

    public void initializeBoundInputs(Values values) {
        MerakTaskContext context = current();
        if (context.boundInputsInitialized)
            throw new IllegalStateException("Bound inputs already initialized");
        context.boundInputs = java.util.Objects.requireNonNull(values, "boundInputs");
        context.boundInputsInitialized = true;
    }

    public java.util.Map<String, Values> inputs() {
        return current().namedInputs;
    }

    public Values input(String predecessor) {
        Values value = inputs().get(predecessor);
        if (value == null)
            throw new java.util.NoSuchElementException("Not a predecessor: " + predecessor);
        return value;
    }

    public boolean isCancelled() {
        return current().cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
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
        return taskContext == null ? snapshotOutput() : taskContext.snapshotOutput();
    }

    public Values result() {
        return taskContext == null ? snapshotResult() : taskContext.snapshotResult();
    }

    public Values inheritedResult() {
        return inheritedValues();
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
        var target = current();
        if (target.controlsInitialized)
            throw new IllegalStateException("Node controls already initialized");
        target.controls = java.util.Objects.requireNonNull(controls, "controls");
        target.inputOutcomes =
                java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(inputs));
        target.joinWinner = java.util.Objects.requireNonNull(winner, "winner");
        target.controlsInitialized = true;
    }

    public java.util.Set<String> allowedBranches() {
        return current().controls.ports().keySet();
    }

    public java.util.Map<String, InputOutcome> inputOutcomes() {
        return current().inputOutcomes;
    }

    public java.util.Optional<String> joinWinner() {
        return current().joinWinner;
    }

    public void selectBranches(java.util.Set<String> branches) {
        var target = current();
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
        return current().selectedBranches;
    }

    private java.util.Set<String> allowedFanOuts = java.util.Set.of();
    private java.util.Optional<FanOutRequest> fanOutRequest = java.util.Optional.empty();
    private boolean fanOutsInitialized;

    public void initializeFanOuts(java.util.Set<String> names) {
        var target = current();
        if (target.fanOutsInitialized)
            throw new IllegalStateException("Fan-out declarations already initialized");
        target.allowedFanOuts = java.util.Set.copyOf(names);
        target.fanOutsInitialized = true;
    }

    public java.util.Set<String> allowedFanOuts() {
        return current().allowedFanOuts;
    }

    /** 节点末尾控制动作；子结果在本节点完成后提供给后继，不阻塞worker等待。 */
    public void requestFanOut(FanOutRequest request) {
        var target = current();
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
        return current().fanOutRequest;
    }

    private java.util.Set<String> allowedLoops = java.util.Set.of();
    private java.util.Optional<LoopRequest> loopRequest = java.util.Optional.empty();
    private boolean loopsInitialized;

    public void initializeLoops(java.util.Set<String> names) {
        var target = current();
        if (target.loopsInitialized)
            throw new IllegalStateException("Loop declarations already initialized");
        target.allowedLoops = java.util.Set.copyOf(names);
        target.loopsInitialized = true;
    }

    public java.util.Set<String> allowedLoops() {
        return current().allowedLoops;
    }

    public void requestLoop(LoopRequest request) {
        var target = current();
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
        return current().loopRequest;
    }

    private java.util.Optional<WaitRequest> waitRequest = java.util.Optional.empty();

    public void requestEventWait(WaitRequest request) {
        var target = current();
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
        return current().waitRequest;
    }

    private java.util.Optional<GraphEvolutionRequest> evolutionRequest = java.util.Optional.empty();
    private java.util.Set<GraphEvolutionMode> evolutionModes = java.util.Set.of();
    private boolean evolutionInitialized;

    public void initializeGraphEvolution(java.util.Set<GraphEvolutionMode> modes) {
        var target = current();
        if (target.evolutionInitialized)
            throw new IllegalStateException("Graph evolution already initialized");
        target.evolutionModes = java.util.Set.copyOf(modes);
        target.evolutionInitialized = true;
    }

    public void requestGraphEvolution(GraphEvolutionRequest request) {
        var target = current();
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
        return current().evolutionRequest;
    }

    public void initializeInheritedResult(Values value) {
        initializeInheritedValues(java.util.Objects.requireNonNull(value, "value"));
    }

    public void publishAdaptedValues(Values output, Values result) {
        importExecutionValues(output, result);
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
