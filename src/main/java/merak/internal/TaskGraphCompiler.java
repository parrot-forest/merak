package merak.internal;

import merak.MerakConfigurator;
import merak.api.MerakJob;
import merak.api.Values;
import merak.core.dag.DAGScheduler;
import merak.core.dag.DAGSchedulerCreate;
import merak.core.dag.Dag;
import merak.core.dsl.DSLParserCreate;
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
    private TaskGraphCompiler() { }

    public static MerakJob compile(MerakJob job, MerakConfigurator configuration) {
        if (job.name() == null || job.name().isBlank()) throw new IllegalArgumentException("Job name must not be blank");
        if (!"actor".equalsIgnoreCase(job.getExecutorType())) throw new UnsupportedOperationException("Only actor execution is supported");
        if (job.getJobResourceType() != merak.api.MerakJobResourceType.FIXED) throw new IllegalArgumentException("Unsupported resource type");
        if (job.graph() != null) return new MerakJob(job.name(), job.graph(), job.parameters(), job.timeout());
        Dag dag = DSLParserCreate.create(job).parse(job.getJobDSL());
        JobInfo info = JobInfo.builder().jobName(job.name())
                .jobManager(new JobManager(configuration, job.name())).build();
        JobContext legacyJob = new JobContext(info, configuration, null, null, job.getExtData(), null, null);
        JobParameter parameters = new JobParameter(); parameters.replace(job.getParam());
        legacyJob.setParam(parameters); info.setJobContext(legacyJob);
        DAGScheduler scheduler = DAGSchedulerCreate.create(job);
        synchronized (scheduler) { scheduler.setDag(dag); scheduler.optimize(); scheduler.scheduler(info, parameters); }
        validate(info);
        ActorAgentGraph.Builder graph = ActorAgentGraph.builder();
        for (TaskNode<?> node : info.taskNodeIterable()) {
            List<String> inputs = Arrays.stream(node.getInEdgeIndexes()).filter(id -> id != TaskNode.NULL_TASK_ID)
                    .mapToObj(TaskGraphCompiler::id).toList();
            graph.node(id(node.getTaskNodeIndex()), inputs, () -> context -> {
                synchronized (node) { executeNode(node, legacyJob, context); }
            });
        }
        return new MerakJob(job.name(), graph.build(), job.parameters(), job.timeout());
    }

    private static String id(int index) { return "node." + index; }

    public static void executeStrategy(merak.core.task.Task task, merak.api.MerakTaskContext context) {
        TaskNode<?> node = merak.core.task.tasknode.SerialPipelineTaskNode.create(context.nodeId());
        node.setTaskNodeIndex(numericId(context.nodeId(), 1));
        Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs = new LinkedHashMap<>();
        context.inputs().forEach((id, values) -> inputs.put(numericId(id, inputs.size()), io.vavr.control.Option.of(values.toValueMap())));
        node.setInEdgeIndexes(inputs.keySet().stream().mapToInt(Integer::intValue).toArray());
        JobContext job = new JobContext();
        JobParameter parameters = new JobParameter(); parameters.replace(context.parameters().toValueMap()); job.setParam(parameters);
        Bridge bridge = new Bridge(node, job, inputs); bridge.setExecutionContext(context); bridge.inherit(context.inheritedResult());
        bridge.seedOutput(context.output());
        bridge.createOrMergeResult(context.result());
        task.executeWithLifecycle(bridge);
        context.publishAdaptedValues(bridge.outputValues(), bridge.resultValues());
    }

    private static int numericId(String name, int fallback) {
        try { return Integer.parseInt(name.startsWith("node.") ? name.substring(5) : name); }
        catch (NumberFormatException ignored) { return fallback; }
    }

    private static void validate(JobInfo info) {
        if (info.taskNodeSize() == 0) throw new IllegalArgumentException("Dag must contain task nodes");
        if (info.getTaskNodeById(0).isEmpty() || info.getTaskNodeById(-1).isEmpty()) {
            throw new IllegalArgumentException("Strategy graph requires one start and one end node");
        }
        for (TaskNode<?> node : info.taskNodeIterable()) {
            node.checkAddTaskToJobInfo();
            if (node.getReadyDetector() == null || node.getReadyDetector().getClass() != merak.core.task.SimpleReadyDetector.class) {
                throw new UnsupportedOperationException("Custom readiness detectors require an explicit graph dependency");
            }
            try {
                if (node.getClass().getMethod("onToOutNode", List.class).getDeclaringClass()
                        != merak.core.task.tasknode.SerialPipelineTaskNode.class) {
                    throw new UnsupportedOperationException("Dynamic output routing is not supported by the static graph");
                }
            } catch (NoSuchMethodException failure) { throw new IllegalArgumentException("Missing output routing contract", failure); }
            if (node.getTaskNodeIndex() < -1) throw new IllegalArgumentException("Reserved node index");
            if (node.getInEdgeIndexes() == null || node.getOutEdgeIndexes() == null) throw new IllegalArgumentException("Missing dependency edges");
            if (Arrays.stream(node.getInEdgeIndexes()).distinct().count() != node.getInEdgeIndexes().length
                    || Arrays.stream(node.getOutEdgeIndexes()).distinct().count() != node.getOutEdgeIndexes().length) {
                throw new IllegalArgumentException("Duplicate dependency edge");
            }
        }
        for (TaskNode<?> node : info.taskNodeIterable()) {
            for (int input : node.getInEdgeIndexes()) {
                if (input == TaskNode.NULL_TASK_ID && node.isStart()) continue;
                TaskNode<?> predecessor = info.getTaskNodeById(input).getOrElseThrow(() -> new IllegalArgumentException("Unknown predecessor: " + input));
                if (Arrays.stream(predecessor.getOutEdgeIndexes()).noneMatch(index -> index == node.getTaskNodeIndex())) {
                    throw new IllegalArgumentException("Inconsistent input and output edges");
                }
            }
            for (int output : node.getOutEdgeIndexes()) {
                if (output == TaskNode.NULL_TASK_ID && node.isEnd()) continue;
                TaskNode<?> successor = info.getTaskNodeById(output).getOrElseThrow(() -> new IllegalArgumentException("Unknown successor: " + output));
                if (Arrays.stream(successor.getInEdgeIndexes()).noneMatch(index -> index == node.getTaskNodeIndex())) {
                    throw new IllegalArgumentException("Inconsistent output and input edges");
                }
            }
        }
    }

    private static <T> void executeNode(TaskNode<T> node, JobContext job, merak.api.MerakTaskContext context) {
        Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs = new LinkedHashMap<>();
        TaskInputs<Values> messages = new TaskInputs<>(context.inputs().size());
        context.inputs().forEach((id, values) -> {
            int index = Integer.parseInt(id.substring("node.".length()));
            inputs.put(index, io.vavr.control.Option.of(values.toValueMap())); messages.addInput(index, values);
        });
        Bridge bridge = new Bridge(node, job, inputs);
        bridge.setExecutionContext(context);
        bridge.inherit(context.inheritedResult());
        // 保留策略流水线与生命周期，完成后统一发布到当前执行节点。
        @SuppressWarnings("unchecked") TaskInputs<T> typed = (TaskInputs<T>) (Object) messages;
        node.onReceiveTaskInputs(bridge, typed);
        if (!node.onReady()) throw new IllegalStateException("Node declined execution: " + node.getTaskNodeName());
        if (node.isStart()) node.onStart(bridge);
        node.executeTaskPipeline(bridge).get();
        if (node.isEnd()) node.onEnd(bridge);
        Values output = bridge.outputValues();
        @SuppressWarnings("unchecked") TaskOutput<T> taskOutput = new TaskOutput<>((T) output);
        node.onSendTaskOutput(bridge, taskOutput);
        if (!(taskOutput.getOutputData() instanceof Values values)) throw new IllegalArgumentException("Task output must contain Values");
        context.publishAdaptedValues(values, bridge.resultValues());
    }

    private static final class Bridge extends merak.core.task.TaskContext {
        Bridge(TaskNode<?> node, JobContext job, Map<Integer, io.vavr.control.Option<merak.core.base.ValueMap>> inputs) {
            super(node, job); setInputValueMap(inputs);
        }
        void inherit(Values values) { createOrGetJobResult().from(values.toValueMap()); }
        void createOrMergeResult(Values values) { createOrGetJobResult().from(values.toValueMap()); }
        void seedOutput(Values values) {
            values.asMap().forEach(this::setOutputObject);
            if (values.toValueMap().defaultValue() != null) setOutputObject(values.toValueMap().defaultValue());
        }
        Values outputValues() { return getOutput() == null ? Values.empty() : Values.from(getOutput()); }
        Values resultValues() { return getResult() == null ? Values.empty() : Values.from(getResult()); }
    }
}
