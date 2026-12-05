package merak.internal;

import merak.MerakConfigurator;
import merak.api.MerakJob;
import merak.api.Values;
import merak.core.dag.Dag;
import merak.core.job.JobContext;
import merak.core.job.JobInfo;
import merak.core.job.JobManager;
import merak.core.job.JobParameter;
import merak.core.task.TaskInputs;
import merak.core.task.TaskNode;
import merak.core.task.TaskOutput;
import merak.graph.ActorAgentGraph;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 将策略节点编译成统一任务图；没有第二条调度或执行链。 */
public final class TaskGraphCompiler {
    private TaskGraphCompiler() {}

    public static MerakJob compile(MerakJob job, MerakConfigurator configuration) {
        return compile(job, configuration, count -> {});
    }

    static MerakJob compile(
            MerakJob job,
            MerakConfigurator configuration,
            java.util.function.IntConsumer admission) {
        return compile(
                job, configuration, admission, merak.ExtensionRegistry.compatibilitySnapshot());
    }

    static MerakJob compile(
            MerakJob job,
            MerakConfigurator configuration,
            java.util.function.IntConsumer admission,
            merak.ExtensionRegistry registry) {
        try (var scope = ExtensionScope.enter(registry)) {
            return compileScoped(
                    job,
                    configuration,
                    admission,
                    registry,
                    merak.graph.GraphLimits.defaults().toBuilder()
                            .maxNodes(configuration.maxNodesPerRun())
                            .build());
        }
    }

    public static ActorAgentGraph compileStrategyDefinition(
            String name, Dag dag, merak.graph.GraphLimits limits) {
        var job = new MerakJob();
        job.setJobName(name);
        job.setJobDSL(new merak.api.MerakJobDSL(java.util.Objects.requireNonNull(dag, "dag")));
        var configuration =
                merak.MerakConfigurator.defaultConf().toBuilder()
                        .maxNodesPerRun(limits.maxNodes())
                        .build();
        var registry = new merak.ExtensionRegistry();
        try (var scope = ExtensionScope.enter(registry)) {
            return compileScoped(job.snapshotForRun(), configuration, count -> {}, registry, limits)
                    .graph();
        }
    }

    private static MerakJob compileScoped(
            MerakJob job,
            MerakConfigurator configuration,
            java.util.function.IntConsumer admission,
            merak.ExtensionRegistry registry,
            merak.graph.GraphLimits limits) {
        if (job.name() == null || job.name().isBlank())
            throw new IllegalArgumentException("Job name must not be blank");
        if (!"actor".equalsIgnoreCase(job.getExecutorType()))
            throw new UnsupportedOperationException("Only actor execution is supported");
        if (job.getJobResourceType() != merak.api.MerakJobResourceType.FIXED)
            throw new IllegalArgumentException("Unsupported resource type");
        ActorAgentGraph definition = job.graph();
        if (job.getGraphGenerator() != null) {
            if (definition != null || job.getJobDSL() != null)
                throw new IllegalArgumentException(
                        "Generated jobs must have exactly one graph source");
            definition =
                    java.util.Objects.requireNonNull(
                            job.getGraphGenerator().generate(job.parameters()),
                            "Graph generator returned null");
        }
        if (definition != null) {
            admission.accept(definition.nodes().size());
            validateNodeLimit(definition.nodes().size(), configuration);
            Values parameters =
                    definition
                            .inputSchema()
                            .map(schema -> schema.validateAndFreeze(job.parameters()))
                            .orElseGet(job::parameters);
            BindingResolver.validateParameters(definition, parameters);
            MerakJob compiled = new MerakJob(job.name(), definition, parameters, job.timeout());
            compiled.setExtData(job.getExtData());
            return compiled;
        }
        Dag dag = registry.parse(job.getDslParserType(), job.getJobDSL());
        JobInfo info =
                JobInfo.builder()
                        .jobName(job.name())
                        .jobManager(new JobManager(configuration, job.name()))
                        .build();
        JobContext legacyJob =
                new JobContext(info, configuration, null, null, job.getExtData(), null, null);
        JobParameter parameters = new JobParameter();
        parameters.replace(job.getParam());
        legacyJob.setParam(parameters);
        info.setJobContext(legacyJob);
        registry.schedule(job.getDagSchedulerType(), dag, info, parameters);
        admission.accept(info.taskNodeSize());
        validateNodeLimit(info.taskNodeSize(), configuration);
        parameters.freeze();
        validate(info, dag);
        long taskCount = 0;
        Map<merak.graph.TaskReference, merak.core.dag.StrategyTaskDeclaration> taskDeclarations =
                new LinkedHashMap<>();
        for (var node : info.taskNodeIterable()) {
            taskCount += node.getTaskPipeline().size();
            if (node.getTaskPipeline().size() > limits.maxTasksPerNode()
                    || taskCount > limits.maxTasks())
                throw new IllegalArgumentException("Graph task limit exceeded");
            var declaration = dag.declaration(node);
            if (declaration.isPresent())
                for (var task : declaration.get().tasks()) {
                    var previous =
                            taskDeclarations.putIfAbsent(task.descriptor().reference(), task);
                    if (previous != null
                            && (previous.implementation() != task.implementation()
                                    || !previous.descriptor().equals(task.descriptor())))
                        throw new IllegalArgumentException(
                                "Conflicting strategy task version declarations");
                }
        }
        Map<Integer, StrategyNodeTemplate> templates = new LinkedHashMap<>();
        for (TaskNode<?> node : info.taskNodeIterable()) {
            templates.put(
                    node.getTaskNodeIndex(),
                    new StrategyNodeTemplate(
                            node,
                            dag.runFactory(node).orElse(null),
                            dag.declaration(node).orElse(null),
                            dag.declarationBound(node)));
        }
        Map<Integer, TaskNode<?>> metadata = new LinkedHashMap<>();
        templates.forEach((index, template) -> metadata.put(index, template.metadata()));
        Map<Integer, TaskNode<?>> frozenMetadata = java.util.Collections.unmodifiableMap(metadata);
        ActorAgentGraph.Builder graph = ActorAgentGraph.builder(limits);
        for (StrategyNodeTemplate template : templates.values()) {
            List<String> inputs =
                    Arrays.stream(template.inputs())
                            .filter(id -> id != TaskNode.NULL_TASK_ID)
                            .mapToObj(TaskGraphCompiler::id)
                            .toList();
            graph.controlledNode(
                    id(template.index()),
                    inputs,
                    template.control().controls(),
                    new StrategyNodeBinding(
                            () -> {
                                TaskNode<?> runtime = template.newRunNode();
                                if (standardPipeline(runtime))
                                    return new StrategySequence(
                                            runtime, frozenMetadata, false, template.control());
                                return context -> {
                                    JobContext runContext = context.getJobContext();
                                    runContext.getJobInfo().setTaskMap(frozenMetadata);
                                    executeNode(runtime, runContext, context, template.control());
                                };
                            },
                            template.taskPlans(),
                            template.strategyPlan()));
        }
        MerakJob compiled =
                new MerakJob(job.name(), graph.build(), Values.from(parameters), job.timeout());
        compiled.setExtData(job.getExtData());
        return compiled;
    }

    static int knownNodeCount(MerakJob job) {
        if (job.graph() != null) return job.graph().nodes().size();
        var dsl = job.getJobDSL();
        return dsl == null || dsl.getDag() == null ? 0 : dsl.getDag().getTaskNodes().size();
    }

    private static void validateNodeLimit(int count, MerakConfigurator configuration) {
        if (count > configuration.maxNodesPerRun())
            throw new java.util.concurrent.RejectedExecutionException("Run node limit reached");
    }

    private static String id(int index) {
        return "node." + index;
    }

    private static boolean standardPipeline(TaskNode<?> node) {
        try {
            return node.getClass()
                            .getMethod("executeTaskPipeline", merak.core.task.TaskContext.class)
                            .getDeclaringClass()
                    == merak.core.task.tasknode.SerialPipelineTaskNode.class;
        } catch (NoSuchMethodException failure) {
            throw new IllegalArgumentException("Missing task pipeline contract", failure);
        }
    }

    static RuntimeTaskSequence strategySequence(
            merak.core.task.Task task, merak.api.MerakTaskContext context) {
        TaskNode<?> node = merak.core.task.tasknode.SerialPipelineTaskNode.create(context.nodeId());
        node.setTaskNodeIndex(InputAliases.index(context.nodeId()).orElse(TaskNode.NULL_TASK_ID));
        node.setTaskNode(List.of(task));
        node.setInEdgeIndexes(
                InputAliases.indexes(context.inputs().keySet()).keySet().stream()
                        .mapToInt(Integer::intValue)
                        .toArray());
        return new StrategySequence(
                node, Map.of(), true, merak.core.dag.StrategyControlDeclaration.defaults());
    }

    public static void executeStrategy(
            merak.core.task.Task task, merak.api.MerakTaskContext context) {
        TaskNode<?> node = merak.core.task.tasknode.SerialPipelineTaskNode.create(context.nodeId());
        node.setTaskNodeIndex(InputAliases.index(context.nodeId()).orElse(TaskNode.NULL_TASK_ID));
        node.setTaskNode(List.of(task));
        Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs =
                new LinkedHashMap<>();
        InputAliases.indexes(context.inputs().keySet())
                .forEach(
                        (index, name) ->
                                inputs.put(
                                        index,
                                        io.vavr.control.Option.of(
                                                context.inputs().get(name).toValueMap())));
        node.setInEdgeIndexes(inputs.keySet().stream().mapToInt(Integer::intValue).toArray());
        JobContext job = context.getJobContext();
        Bridge bridge = new Bridge(node, job, inputs);
        bridge.setExecutionContext(context);
        bridge.inherit(context.inheritedResult());
        bridge.seedOutput(context.output());
        bridge.createOrMergeResult(context.result());
        if (task instanceof merak.core.task.systemtask.StartTask start) start.onStart(bridge);
        task.executeWithLifecycle(bridge);
        if (task instanceof merak.core.task.systemtask.EndTask end) end.onEnd(bridge);
        context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
    }

    private static void validate(JobInfo info, Dag dag) {
        if (info.taskNodeSize() == 0)
            throw new IllegalArgumentException("Dag must contain task nodes");
        StrategyGraphValidation.edges(info, true);
        for (TaskNode<?> node : info.taskNodeIterable()) {
            var control =
                    dag.declaration(node)
                            .map(merak.core.dag.StrategyNodeDeclaration::control)
                            .orElseGet(merak.core.dag.StrategyControlDeclaration::defaults);
            node.checkAddTaskToJobInfo();
            if (node.isMonitor())
                throw new UnsupportedOperationException(
                        "TaskNode monitor requires an event observer; legacy monitor messages are not supported");
            if (control.readiness()
                            != merak.core.dag.StrategyControlDeclaration.Readiness.DECLARED_JOIN
                    && (node.getReadyDetector() == null
                            || node.getReadyDetector().getClass()
                                    != merak.core.task.SimpleReadyDetector.class)) {
                throw new UnsupportedOperationException(
                        "Custom readiness requires StrategyControlDeclaration.DECLARED_JOIN to replace ReadyDetector/onReady");
            }
            if (control.readiness()
                            == merak.core.dag.StrategyControlDeclaration.Readiness.DECLARED_JOIN
                    && dag.runFactory(node).isEmpty())
                throw new IllegalArgumentException(
                        "Declared readiness replacement requires a per-run node factory");
            if (!standardPipeline(node)
                    && node.getTaskPipeline().stream()
                            .anyMatch(merak.api.AsyncTask.class::isInstance))
                throw new UnsupportedOperationException(
                        "Async strategy tasks require a node using the standard serial pipeline");
            try {
                if (node.getClass().getMethod("onToOutNode", List.class).getDeclaringClass()
                                != merak.core.task.tasknode.SerialPipelineTaskNode.class
                        && control.routing()
                                != merak.core.dag.StrategyControlDeclaration.Routing
                                        .FILTER_DECLARED_OUTPUTS) {
                    throw new UnsupportedOperationException(
                            "Legacy output routing requires FILTER_DECLARED_OUTPUTS and declared branch ports");
                }
            } catch (NoSuchMethodException failure) {
                throw new IllegalArgumentException("Missing output routing contract", failure);
            }
        }
    }

    private static final class StrategySequence implements RuntimeTaskSequence {
        private final TaskNode<?> node;
        private final Map<Integer, TaskNode<?>> metadata;
        private final boolean direct;
        private final merak.core.dag.StrategyControlDeclaration control;
        private Bridge bridge;
        private boolean detectorStarted;

        StrategySequence(
                TaskNode<?> node,
                Map<Integer, TaskNode<?>> metadata,
                boolean direct,
                merak.core.dag.StrategyControlDeclaration control) {
            this.node = node;
            this.metadata = metadata;
            this.direct = direct;
            this.control = control;
        }

        @Override
        public boolean preExecute(merak.api.MerakTaskContext context) throws Exception {
            return !direct || node.getTaskPipeline().get(0).preExecute(context);
        }

        @Override
        public void postExecute(merak.api.MerakTaskContext context) throws Exception {
            if (direct) node.getTaskPipeline().get(0).postExecute(context);
        }

        @Override
        public List<merak.api.Task> open(merak.api.MerakTaskContext context) {
            var job = context.getJobContext();
            if (!direct) job.getJobInfo().setTaskMap(metadata);
            Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs =
                    new LinkedHashMap<>();
            InputAliases.indexes(context.inputs().keySet())
                    .forEach(
                            (index, name) ->
                                    inputs.put(
                                            index,
                                            io.vavr.control.Option.of(
                                                    context.inputs().get(name).toValueMap())));
            bridge = new Bridge(node, job, inputs);
            bridge.setExecutionContext(context);
            bridge.inherit(context.inheritedResult());
            bridge.importExecutionValues(context.output(), context.result());
            if (direct) {
                if (node.getTaskPipeline().get(0)
                        instanceof merak.core.task.systemtask.StartTask start)
                    start.onStart(bridge);
            } else {
                detectorStarted = true;
                node.getReadyDetector().initOrReset();
                receiveNodeInputs(node, bridge, inputs, context);
                checkLegacyReady(node, control);
                if (node.isStart()) node.onStart(bridge);
            }
            context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
            List<merak.api.Task> tasks = new java.util.ArrayList<>();
            for (var task : node.getTaskPipeline())
                tasks.add(
                        task instanceof merak.api.AsyncTask async
                                ? new AsyncLegacyTask(task, async, bridge)
                                : new LegacyTask(task, bridge));
            return List.copyOf(tasks);
        }

        @Override
        public void close(merak.api.MerakTaskContext context, boolean succeeded) {
            try {
                if (!succeeded || bridge == null) return;
                bridge.importExecutionValues(context.output(), context.result());
                if (direct) {
                    if (node.getTaskPipeline().get(0)
                            instanceof merak.core.task.systemtask.EndTask end) end.onEnd(bridge);
                } else {
                    if (node.isEnd()) node.onEnd(bridge);
                    sendNodeOutput(node, bridge);
                    selectLegacyOutputs(node, context, control);
                }
                context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
            } finally {
                if (detectorStarted) {
                    detectorStarted = false;
                    node.getReadyDetector().detectorComplete();
                }
            }
        }
    }

    private static <T> void receiveNodeInputs(
            TaskNode<T> node,
            Bridge bridge,
            Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs,
            merak.api.MerakTaskContext context) {
        TaskInputs<T> messages = new TaskInputs<>(inputs.size());
        var aliases = InputAliases.indexes(context.inputs().keySet());
        for (var entry : inputs.entrySet()) {
            @SuppressWarnings("unchecked")
            T value = (T) context.inputs().get(aliases.get(entry.getKey()));
            messages.addInput(entry.getKey(), value);
            node.addInput(entry.getKey(), value);
            node.onInput(entry.getKey(), value);
        }
        node.onReceiveTaskInputs(bridge, messages);
    }

    private static <T> void sendNodeOutput(TaskNode<T> node, Bridge bridge) {
        @SuppressWarnings("unchecked")
        T output = (T) bridge.outputValues();
        node.onSendTaskOutput(bridge, new TaskOutput<>(output));
    }

    private static class LegacyTask implements RuntimeTaskLifecycle {
        final merak.core.task.Task task;
        final Bridge bridge;
        private merak.core.task.Task.RuntimeExecution execution;

        LegacyTask(merak.core.task.Task task, Bridge bridge) {
            this.task = task;
            this.bridge = bridge;
        }

        @Override
        public boolean preExecute(merak.api.MerakTaskContext context) throws Exception {
            context.checkCancelled();
            execution = task.beginRuntimeExecution();
            try {
                bridge.importExecutionValues(context.output(), context.result());
                task.verifyBeforeExecute().get();
                task.onReceiveTaskInputs(bridge, bridge.snapshotInputs());
                boolean execute = task.preExecute(bridge);
                publish(context);
                return execute;
            } catch (RuntimeException | Error failure) {
                execution.close();
                throw failure;
            }
        }

        @Override
        public void execute(merak.api.MerakTaskContext context) {
            try {
                task.execute(bridge);
            } finally {
                publish(context);
            }
        }

        @Override
        public void postExecute(merak.api.MerakTaskContext context) {
            bridge.importExecutionValues(context.output(), context.result());
            try {
                task.postExecute(bridge);
            } finally {
                publish(context);
            }
        }

        @Override
        public void afterTask(merak.api.MerakTaskContext context, boolean succeeded) {
            try {
                if (succeeded) {
                    task.onSendExecuteTaskOutput(bridge, new TaskOutput<>(bridge.snapshotOutput()));
                    publish(context);
                }
            } finally {
                execution.close();
            }
        }

        private void publish(merak.api.MerakTaskContext context) {
            context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
        }
    }

    private static final class AsyncLegacyTask extends LegacyTask implements merak.api.AsyncTask {
        private final merak.api.AsyncTask async;

        AsyncLegacyTask(merak.core.task.Task task, merak.api.AsyncTask async, Bridge bridge) {
            super(task, bridge);
            this.async = async;
        }

        @Override
        public String operationCategory() {
            return async.operationCategory();
        }

        @Override
        public java.util.concurrent.CompletionStage<merak.api.TaskOutcome> executeAsync(
                merak.api.AsyncTaskContext context) throws Exception {
            return async.executeAsync(context);
        }
    }

    private static <T> void executeNode(
            TaskNode<T> node,
            JobContext job,
            merak.api.MerakTaskContext context,
            merak.core.dag.StrategyControlDeclaration control) {
        Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs =
                new LinkedHashMap<>();
        TaskInputs<Values> messages = new TaskInputs<>(context.inputs().size());
        context.inputs()
                .forEach(
                        (id, values) -> {
                            int index = Integer.parseInt(id.substring("node.".length()));
                            inputs.put(index, io.vavr.control.Option.of(values.toValueMap()));
                            messages.addInput(index, values);
                        });
        Bridge bridge = new Bridge(node, job, inputs);
        bridge.setExecutionContext(context);
        bridge.inherit(context.inheritedResult());
        // 保留策略流水线与生命周期，完成后统一发布到当前执行节点。
        @SuppressWarnings("unchecked")
        TaskInputs<T> typed = (TaskInputs<T>) (Object) messages;
        var detector = node.getReadyDetector();
        detector.initOrReset();
        try {
            for (int index : inputs.keySet()) {
                T value = typed.getInputDataMap().get(index);
                node.addInput(index, value);
                node.onInput(index, value);
            }
            node.onReceiveTaskInputs(bridge, typed);
            checkLegacyReady(node, control);
            if (node.isStart()) node.onStart(bridge);
            node.executeTaskPipeline(bridge).get();
            if (node.isEnd()) node.onEnd(bridge);
            Values output = bridge.outputValues();
            @SuppressWarnings("unchecked")
            TaskOutput<T> taskOutput = new TaskOutput<>((T) output);
            node.onSendTaskOutput(bridge, taskOutput);
            selectLegacyOutputs(node, context, control);
            context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
        } finally {
            detector.detectorComplete();
        }
    }

    private static void checkLegacyReady(
            TaskNode<?> node, merak.core.dag.StrategyControlDeclaration control) {
        if (control.readiness()
                        == merak.core.dag.StrategyControlDeclaration.Readiness.LEGACY_CALLBACK
                && !node.onReady())
            throw new IllegalStateException(
                    "Legacy onReady returned false; declare a join replacement or use an explicit wait node: "
                            + node.getTaskNodeName());
    }

    private static void selectLegacyOutputs(
            TaskNode<?> node,
            merak.api.MerakTaskContext context,
            merak.core.dag.StrategyControlDeclaration control) {
        if (control.routing()
                != merak.core.dag.StrategyControlDeclaration.Routing.FILTER_DECLARED_OUTPUTS)
            return;
        var ports = control.controls().ports();
        List<merak.core.task.TaskNodeEdge<Integer>> offered = new java.util.ArrayList<>();
        Map<merak.core.task.TaskNodeEdge<Integer>, String> names =
                new java.util.IdentityHashMap<>();
        for (var declared : ports.entrySet()) {
            int target =
                    InputAliases.index(declared.getValue())
                            .orElseThrow(
                                    () ->
                                            new merak.api.InvalidBranchSelectionException(
                                                    "Invalid legacy output identifier"));
            var edge = new merak.core.task.TaskNodeEdge<>(target);
            offered.add(edge);
            names.put(edge, declared.getKey());
        }
        var selected = node.onToOutNode(java.util.Collections.unmodifiableList(offered));
        if (selected == null)
            throw new merak.api.InvalidBranchSelectionException(
                    "Legacy output filter returned null");
        var choices = new java.util.LinkedHashSet<String>();
        for (var edge : selected) {
            String port = names.get(edge);
            if (port == null || !choices.add(port))
                throw new merak.api.InvalidBranchSelectionException(
                        "Legacy output filter must return distinct offered edges");
        }
        context.selectBranches(choices);
    }

    private static final class Bridge extends merak.core.task.TaskContext {
        Bridge(
                TaskNode<?> node,
                JobContext job,
                Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs) {
            super(node, job);
            setInputValueMap(inputs);
        }

        void inherit(Values values) {
            initializeInheritedValues(values);
        }

        void createOrMergeResult(Values values) {
            values.copyTo(createOrGetJobResult());
        }

        void seedOutput(Values values) {
            values.asMap().forEach(this::setOutputObject);
            if (values.defaultValue() != null) setOutputObject(values.defaultValue());
        }

        Values outputValues() {
            return getOutput() == null ? Values.empty() : Values.from(getOutput());
        }

        Values resultValues() {
            return getResult() == null ? Values.empty() : Values.from(getResult());
        }
    }
}
