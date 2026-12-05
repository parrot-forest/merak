package merak.core.dag;

import merak.core.job.JobInfo;
import merak.core.job.JobParameter;

public class StaticDAGScheduler implements DAGScheduler {
    private Dag dag;

    @Override
    public void setDag(Dag dag) {
        this.dag = java.util.Objects.requireNonNull(dag, "dag");
    }

    @Override
    public void optimize() {}

    @Override
    public void scheduler(JobInfo jobInfo, JobParameter jobParameter) {
        if (dag == null || dag.getTaskNodes().isEmpty())
            throw new IllegalArgumentException("Dag must contain task nodes");
        dag.getTaskNodes().forEach(node -> jobInfo.addTaskNode(node).get());
    }
}
