package merak.api;

import merak.ExtData;
import merak.core.job.JobParameter;
import lombok.Data;

import java.util.concurrent.TimeUnit;

@Data
public class MerakJob {
    @lombok.Getter(lombok.AccessLevel.NONE)
    @lombok.EqualsAndHashCode.Exclude
    private final java.util.concurrent.atomic.AtomicBoolean running =
            new java.util.concurrent.atomic.AtomicBoolean();

    private String dagSchedulerType;
    private String dslParserType;

    public boolean tryBeginRun() {
        return running.compareAndSet(false, true);
    }

    public void endRun() {
        releaseRunMarker();
    }

    /** 框架终态清理不调用宿主覆写的生命周期方法。 */
    public final void releaseRunMarker() {
        running.set(false);
    }

    private merak.graph.ActorAgentGraph graph;
    private merak.graph.GraphGenerator graphGenerator;

    @lombok.Setter(lombok.AccessLevel.NONE)
    private merak.graph.GraphRegistry.Selection graphSelection;

    private final JobParameter param;

    private String jobName;
    private MerakJobDSL jobDSL;
    private ExtData extData;
    long timeout;
    TimeUnit timeoutUnit;

    public MerakJob() {
        param = new JobParameter();
        timeout = 30000;
        timeoutUnit = TimeUnit.MILLISECONDS;
        setDslParserType("default_dsl_parser");
        setDagSchedulerType("default_dag_scheduler");
    }

    public MerakJob(
            String name,
            merak.graph.ActorAgentGraph graph,
            Values parameters,
            java.time.Duration timeout) {
        this();
        if (name == null || name.isBlank())
            throw new IllegalArgumentException("Job name must not be blank");
        jobName = name;
        this.graph = java.util.Objects.requireNonNull(graph, "graph");
        param.replace(java.util.Objects.requireNonNull(parameters, "parameters").toValueMap());
        setDuration(timeout);
    }

    public static MerakJob of(String name, merak.graph.ActorAgentGraph graph) {
        return new MerakJob(name, graph, Values.empty(), java.time.Duration.ofSeconds(30));
    }

    public static MerakJob generated(String name, merak.graph.GraphGenerator generator) {
        if (name == null || name.isBlank())
            throw new IllegalArgumentException("Job name must not be blank");
        MerakJob job = new MerakJob();
        job.jobName = name;
        job.graphGenerator = java.util.Objects.requireNonNull(generator, "generator");
        return job;
    }

    public static MerakJob published(String name, merak.graph.PublishedGraph graph) {
        return of(name, java.util.Objects.requireNonNull(graph, "publishedGraph").graph());
    }

    public static MerakJob referenced(String name, merak.graph.GraphRegistry.Selection selection) {
        if (name == null || name.isBlank())
            throw new IllegalArgumentException("Job name must not be blank");
        MerakJob job = new MerakJob();
        job.jobName = name;
        job.graphSelection = java.util.Objects.requireNonNull(selection, "graphSelection");
        return job;
    }

    public java.util.Optional<merak.graph.GraphReference> graphReference() {
        return graph == null ? java.util.Optional.empty() : graph.graphReference();
    }

    public String name() {
        return jobName;
    }

    public merak.graph.ActorAgentGraph graph() {
        return graph;
    }

    public Values parameters() {
        return Values.from(param);
    }

    public java.time.Duration timeout() {
        return java.time.Duration.ofNanos(
                merak.internal.Durations.checkedNanos(timeout, timeoutUnit));
    }

    public MerakJob withParameters(Values values) {
        MerakJob copy = copy();
        copy.param.replace(java.util.Objects.requireNonNull(values, "parameters").toValueMap());
        return copy;
    }

    public MerakJob withTimeout(java.time.Duration duration) {
        MerakJob copy = copy();
        copy.setDuration(duration);
        return copy;
    }

    private void setDuration(java.time.Duration duration) {
        timeout = merak.internal.Durations.checkedNanos(duration);
        timeoutUnit = TimeUnit.NANOSECONDS;
    }

    private MerakJob copy() {
        MerakJob copy = new MerakJob();
        copy.jobName = jobName;
        copy.graph = graph;
        copy.graphGenerator = graphGenerator;
        copy.jobDSL = jobDSL;
        copy.graphSelection = graphSelection;
        copy.extData = extData;
        copy.param.replace(param);
        copy.timeout = timeout;
        copy.timeoutUnit = timeoutUnit;
        copy.setDslParserType(getDslParserType());
        copy.setDagSchedulerType(getDagSchedulerType());
        return copy;
    }

    /** 接收时复制容器、JSON及标准节点结构；自定义节点定义和扩展实例遵守运行期间不修改的合同。 */
    public MerakJob snapshotForRun() {
        MerakJob snapshot = copy();
        if (graphSelection != null) {
            if (graph != null || graphGenerator != null || jobDSL != null)
                throw new IllegalArgumentException(
                        "Referenced jobs must have exactly one graph source");
            snapshot.graph = graphSelection.resolve().graph();
            snapshot.graphSelection = null;
        }
        if (jobDSL != null) {
            MerakJobDSL dsl = new MerakJobDSL();
            if (jobDSL.getJobDSL() != null) dsl.setJobDSL(jobDSL.getJobDSL().deepCopy());
            if (jobDSL.getDag() != null) {
                merak.core.dag.Dag dag = new merak.core.dag.Dag();
                for (var node : jobDSL.getDag().getTaskNodes()) {
                    var definition = copyStandardDefinition(node);
                    dag.addTaskNode(definition);
                    dag.copyBindingsFrom(jobDSL.getDag(), node, definition);
                }
                dsl.setDag(dag);
            }
            snapshot.jobDSL = dsl;
        }
        return snapshot;
    }

    private static merak.core.task.TaskNode<?> copyStandardDefinition(
            merak.core.task.TaskNode<?> node) {
        if (node.getClass() != merak.core.task.tasknode.SerialPipelineTaskNode.class) return node;
        var copy = merak.core.task.tasknode.SerialPipelineTaskNode.create(node.getTaskNodeName());
        copy.setTaskNodeIndex(node.getTaskNodeIndex());
        copy.setInEdgeIndexes(
                node.getInEdgeIndexes() == null ? null : node.getInEdgeIndexes().clone());
        copy.getOutEdgeIndexes(
                node.getOutEdgeIndexes() == null ? null : node.getOutEdgeIndexes().clone());
        copy.setTaskNode(
                node.getTaskPipeline() == null
                        ? null
                        : new java.util.ArrayList<>(node.getTaskPipeline()));
        return copy;
    }

    public void setParamBoolean(String key, boolean value) {
        param.setBoolean(key, value);
    }

    public void setParamBoolean(boolean value) {
        param.setBoolean(value);
    }

    public void setParamInteger(String key, int value) {
        param.setInteger(key, value);
    }

    public void setParamInteger(int value) {
        param.setInteger(value);
    }

    public void setParamString(String key, String value) {
        param.setString(key, value);
    }

    public void setParamString(String value) {
        param.setString(value);
    }

    public void setParamDouble(String key, double value) {
        param.setDouble(key, value);
    }

    public void setParamDouble(double value) {
        param.setDouble(value);
    }

    public void setParamObject(String key, Object value) {
        param.setObject(key, value);
    }

    public void setParamObject(Object value) {
        param.setObject(value);
    }
}
