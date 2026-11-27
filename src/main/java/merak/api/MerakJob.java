package merak.api;

import merak.ExtData;
import merak.core.engine.MerakBaseJob;
import merak.core.job.JobParameter;
import lombok.Data;

import java.util.concurrent.TimeUnit;

@Data
@lombok.EqualsAndHashCode(callSuper = false)
public class MerakJob extends MerakBaseJob {
    private merak.graph.ActorAgentGraph graph;
    private final JobParameter param;

    private String jobName;
    private MerakJobDSL jobDSL;
    private ExtData extData;
    long timeout;
    TimeUnit timeoutUnit;

    public MerakJob() {
        param = new JobParameter();
        timeout = 30000; timeoutUnit = TimeUnit.MILLISECONDS;
        setExecutorType("actor"); setDslParserType("default_dsl_parser");
        setDagSchedulerType("default_dag_scheduler"); setJobResourceType(MerakJobResourceType.FIXED);
    }

    public MerakJob(String name, merak.graph.ActorAgentGraph graph, Values parameters, java.time.Duration timeout) {
        this();
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Job name must not be blank");
        jobName = name; this.graph = java.util.Objects.requireNonNull(graph, "graph");
        param.replace(java.util.Objects.requireNonNull(parameters, "parameters").toValueMap());
        setDuration(timeout);
    }
    public static MerakJob of(String name, merak.graph.ActorAgentGraph graph) {
        return new MerakJob(name, graph, Values.empty(), java.time.Duration.ofSeconds(30));
    }
    public String name() { return jobName; }
    public merak.graph.ActorAgentGraph graph() { return graph; }
    public Values parameters() { return Values.from(param); }
    public java.time.Duration timeout() {
        if (timeout < 0 || timeoutUnit == null) throw new IllegalArgumentException("Invalid job timeout");
        return java.time.Duration.ofNanos(timeoutUnit.toNanos(timeout));
    }
    public MerakJob withParameters(Values values) {
        MerakJob copy = copy(); copy.param.replace(java.util.Objects.requireNonNull(values, "parameters").toValueMap()); return copy;
    }
    public MerakJob withTimeout(java.time.Duration duration) {
        MerakJob copy = copy(); copy.setDuration(duration); return copy;
    }
    private void setDuration(java.time.Duration duration) {
        java.util.Objects.requireNonNull(duration, "timeout");
        if (duration.isNegative()) throw new IllegalArgumentException("Timeout must not be negative");
        timeout = duration.toNanos(); timeoutUnit = TimeUnit.NANOSECONDS;
    }
    private MerakJob copy() {
        MerakJob copy = new MerakJob(); copy.jobName = jobName; copy.graph = graph; copy.jobDSL = jobDSL;
        copy.extData = extData; copy.param.replace(param); copy.timeout = timeout; copy.timeoutUnit = timeoutUnit;
        copy.setExecutorType(getExecutorType()); copy.setDslParserType(getDslParserType());
        copy.setDagSchedulerType(getDagSchedulerType()); copy.setJobResourceType(getJobResourceType()); return copy;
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
