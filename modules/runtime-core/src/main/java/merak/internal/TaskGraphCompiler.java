package merak.internal;

import merak.api.MerakTaskContext;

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
        return compile(job, configuration, admission, new merak.ExtensionRegistry().snapshot());
    }

    static MerakJob compile(
            MerakJob job,
            MerakConfigurator configuration,
            java.util.function.IntConsumer admission,
            merak.ExtensionRegistry registry) {
        return compileScoped(
                job,
                configuration,
                admission,
                registry,
                merak.graph.GraphLimits.defaults().toBuilder()
                        .maxNodes(configuration.maxNodesPerRun())
                        .build());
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
        return compileScoped(
                        job.snapshotForRun(),
                        configuration,
                        count -> {},
                        registry.snapshot(),
                        limits)
                .graph();
    }

    private static MerakJob compileScoped(
            MerakJob job,
            MerakConfigurator configuration,
            java.util.function.IntConsumer admission,
            merak.ExtensionRegistry registry,
            merak.graph.GraphLimits limits) {
        if (job.name() == null || job.name().isBlank())
            throw new IllegalArgumentException("Job name must not be blank");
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
            configuration.validateExecutionProfiles(definition);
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
        JobContext compilationJob = new JobContext(info, configuration, null, job.getExtData());
        JobParameter parameters = new JobParameter();
        parameters.replace(job.getParam());
        compilationJob.setParam(parameters);
        info.setJobContext(compilationJob);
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
                    template.controls(),
                    new StrategyNodeBinding(
                            () -> {
                                TaskNode<?> runtime = template.newRunNode();
                                if (standardPipeline(runtime))
                                    return new StrategySequence(runtime, frozenMetadata, false);
                                return context -> {
                                    JobContext runContext = context.getJobContext();
                                    runContext.getJobInfo().setTaskMap(frozenMetadata);
                                    executeNode(runtime, context);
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
                            .getMethod("executeTaskPipeline", merak.api.MerakTaskContext.class)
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
        return new StrategySequence(node, Map.of(), true);
    }

    private static void validate(JobInfo info, Dag dag) {
        if (info.taskNodeSize() == 0)
            throw new IllegalArgumentException("Dag must contain task nodes");
        StrategyGraphValidation.edges(info, true);
        for (TaskNode<?> node : info.taskNodeIterable()) {
            node.checkAddTaskToJobInfo();
            if (!standardPipeline(node)
                    && node.getTaskPipeline().stream()
                            .anyMatch(merak.api.AsyncTask.class::isInstance))
                throw new UnsupportedOperationException(
                        "Async strategy tasks require a node using the standard serial pipeline");
        }
    }

    private static final class StrategySequence implements RuntimeTaskSequence {
        private final TaskNode<?> node;
        private final Map<Integer, TaskNode<?>> metadata;
        private final boolean direct;
        private boolean opened;
        private boolean inputsInitialized;

        StrategySequence(TaskNode<?> node, Map<Integer, TaskNode<?>> metadata, boolean direct) {
            this.node = node;
            this.metadata = metadata;
            this.direct = direct;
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
            context.initializeTaskNode(node);
            opened = true;
            if (direct) {
                if (node.getTaskPipeline().get(0)
                        instanceof merak.core.task.systemtask.StartTask start)
                    start.onStart(context);
            } else {
                inputsInitialized = true;
                node.resetInput();
                receiveNodeInputs(node, context, inputs);
                if (node.isStart()) node.onStart(context);
            }
            List<merak.api.Task> tasks = new java.util.ArrayList<>();
            for (var task : node.getTaskPipeline()) tasks.add(TaskLifecycle.prepareStrategy(task));
            return List.copyOf(tasks);
        }

        @Override
        public void close(merak.api.MerakTaskContext context, boolean succeeded) {
            try {
                if (!succeeded || !opened) return;
                if (direct) {
                    if (node.getTaskPipeline().get(0)
                            instanceof merak.core.task.systemtask.EndTask end) end.onEnd(context);
                } else {
                    if (node.isEnd()) node.onEnd(context);
                    sendNodeOutput(node, context);
                }
            } finally {
                if (inputsInitialized) {
                    inputsInitialized = false;
                    node.resetInput();
                }
            }
        }
    }

    private static <T> void receiveNodeInputs(
            TaskNode<T> node,
            merak.api.MerakTaskContext context,
            Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs) {
        TaskInputs<T> messages = new TaskInputs<>(inputs.size());
        var aliases = InputAliases.indexes(context.inputs().keySet());
        for (var entry : inputs.entrySet()) {
            @SuppressWarnings("unchecked")
            T value = (T) context.inputs().get(aliases.get(entry.getKey()));
            messages.addInput(entry.getKey(), value);
            node.addInput(entry.getKey(), value);
            node.onInput(entry.getKey(), value);
        }
        node.onReceiveTaskInputs(context, messages);
    }

    private static <T> void sendNodeOutput(TaskNode<T> node, merak.api.MerakTaskContext context) {
        @SuppressWarnings("unchecked")
        T output = (T) context.output();
        node.onSendTaskOutput(context, new TaskOutput<>(output));
    }

    private static <T> void executeNode(TaskNode<T> node, merak.api.MerakTaskContext context) {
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
        context.initializeTaskNode(node);
        // 保留策略流水线与生命周期，完成后统一发布到当前执行节点。
        @SuppressWarnings("unchecked")
        TaskInputs<T> typed = (TaskInputs<T>) (Object) messages;
        node.resetInput();
        try {
            for (int index : inputs.keySet()) {
                T value = typed.getInputDataMap().get(index);
                node.addInput(index, value);
                node.onInput(index, value);
            }
            node.onReceiveTaskInputs(context, typed);
            if (node.isStart()) node.onStart(context);
            node.executeTaskPipeline(context).get();
            if (node.isEnd()) node.onEnd(context);
            Values output = context.output();
            @SuppressWarnings("unchecked")
            TaskOutput<T> taskOutput = new TaskOutput<>((T) output);
            node.onSendTaskOutput(context, taskOutput);
        } finally {
            node.resetInput();
        }
    }
}
