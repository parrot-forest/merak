package merak.core.dag;

import merak.api.MerakJob;

import java.util.HashMap;
import java.util.Map;

public class DAGSchedulerCreate {
    private static final Map<String, DAGScheduler> dagSchedulerMap = new java.util.concurrent.ConcurrentHashMap<>();
    static { dagSchedulerMap.put("default_dag_scheduler", new StaticDAGScheduler()); }
    public static void registerDAGScheduler(String schedulerType, DAGScheduler dagScheduler) {
        dagSchedulerMap.put(schedulerType, dagScheduler);
    }
    public static DAGScheduler create(MerakJob job) {
        DAGScheduler scheduler = dagSchedulerMap.get(job.getDagSchedulerType());
        if (scheduler == null) throw new IllegalArgumentException("Unknown DAG scheduler: " + job.getDagSchedulerType());
        return scheduler;
    }
}
