package merak.examples.novelist;

import merak.MerakConfigurator;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** 宿主启动配置；运行时实现选择不进入创作工作台或模型提示。 */
final class NovelRuntime {
    private NovelRuntime() {}

    static MerakConfigurator configuration(Map<String, String> environment) {
        var backend = BackendId.valueOf(environment.getOrDefault("NOVEL_BACKEND", "AKKA"));
        var mode = ExecutionMode.valueOf(environment.getOrDefault("NOVEL_EXECUTION", "PLATFORM"));
        var defaults = RuntimeConfiguration.defaults();
        var builder =
                MerakConfigurator.builder()
                        .runtime(
                                new RuntimeConfiguration(
                                        backend,
                                        Set.of(backend),
                                        defaults.coordinationThreads(),
                                        defaults.mailboxCapacity(),
                                        defaults.controlCellCapacity(),
                                        defaults.eventsPerTurn()))
                        .workerThreads(4)
                        .queueCapacity(64)
                        .maxActiveJobs(16)
                        .maxMaterializedNodes(64);
        if (mode != ExecutionMode.PLATFORM) {
            builder.executionProfiles(List.of(new ExecutionProfile("novelist", 1, mode, 4, 64)))
                    .defaultExecutionProfile("novelist");
        }
        return builder.build();
    }
}
