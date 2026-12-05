package merak.core.dag;

import merak.api.MerakJob;

import java.util.Map;
import merak.internal.CompilationExtension;

public class DAGSchedulerCreate {
    private static final Map<String, CompilationExtension<DAGScheduler>> dagSchedulerMap =
            new java.util.concurrent.ConcurrentHashMap<>();

    static {
        dagSchedulerMap.put(
                "default_dag_scheduler", CompilationExtension.factory(StaticDAGScheduler::new));
    }

    public static void registerDAGScheduler(String schedulerType, DAGScheduler dagScheduler) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        dagSchedulerMap.put(
                merak.internal.TaskMetadata.requireName(schedulerType),
                CompilationExtension.singleton(dagScheduler));
    }

    public static void registerFactory(
            String name, java.util.function.Supplier<? extends DAGScheduler> factory) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        dagSchedulerMap.put(
                merak.internal.TaskMetadata.requireName(name),
                CompilationExtension.factory(factory));
    }

    public static Map<String, CompilationExtension<DAGScheduler>> snapshot() {
        return Map.copyOf(dagSchedulerMap);
    }

    public static boolean isRegistered(String name) {
        var registry = merak.internal.ExtensionScope.current();
        return registry == null
                ? name != null && dagSchedulerMap.containsKey(name)
                : registry.hasScheduler(name);
    }

    public static DAGScheduler create(MerakJob job) {
        var registry = merak.internal.ExtensionScope.current();
        if (registry != null) return registry.scheduler(job.getDagSchedulerType());
        var scheduler = dagSchedulerMap.get(job.getDagSchedulerType());
        if (scheduler == null)
            throw new IllegalArgumentException(
                    "Unknown DAG scheduler: " + job.getDagSchedulerType());
        return scheduler.instance();
    }
}
