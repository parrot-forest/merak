package merak.core.dag;

import merak.core.job.JobInfo;
import merak.core.job.JobParameter;

public interface DAGScheduler {
    void setDag(Dag dag);

    void optimize();

    void scheduler(JobInfo jobInfo, JobParameter jobParameter);
}
