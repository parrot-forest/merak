package merak;

import merak.MerakConfigurator;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;

import java.util.ArrayList;
import java.util.Set;

/** 共同业务合同的显式测试装配；不改变生产默认，不通过生产系统属性选择运行时。 */
public final class RuntimeTestConfiguration {
    private RuntimeTestConfiguration() {}

    public static BackendId backend() {
        return BackendId.valueOf(System.getProperty("merak.conformance.backend", "AKKA"));
    }

    public static ExecutionMode executionMode() {
        return ExecutionMode.valueOf(System.getProperty("merak.conformance.execution", "PLATFORM"));
    }

    public static String workerPrefix() {
        return executionMode() == ExecutionMode.PLATFORM ? "merak-worker-" : "merak-execution-";
    }

    private static final class ConfigurationBuilder
            extends MerakConfigurator.MerakConfiguratorBuilder {
        @Override
        public MerakConfigurator build() {
            var configuration = super.build();
            var mode = executionMode();
            if (mode == ExecutionMode.PLATFORM
                    || !configuration.defaultExecutionProfile().equals("platform"))
                return configuration;
            var profiles = new ArrayList<>(configuration.executionProfiles());
            profiles.add(
                    new ExecutionProfile(
                            "conformance",
                            1,
                            mode,
                            configuration.workerThreads(),
                            configuration.queueCapacity()));
            return configuration.toBuilder()
                    .executionProfiles(profiles)
                    .defaultExecutionProfile("conformance")
                    .build();
        }
    }

    private static RuntimeConfiguration selectedRuntime() {
        var defaults = RuntimeConfiguration.defaults();
        var selected = backend();
        return new RuntimeConfiguration(
                selected,
                Set.of(selected),
                defaults.coordinationThreads(),
                defaults.mailboxCapacity(),
                defaults.controlCellCapacity(),
                defaults.eventsPerTurn());
    }

    /** 借入平台池、派发门闩及线程局部量等平台资源专属用例，只替换协调承载。 */
    public static MerakConfigurator.MerakConfiguratorBuilder platformBuilder() {
        return MerakConfigurator.builder().runtime(selectedRuntime());
    }

    public static MerakConfigurator.MerakConfiguratorBuilder builder() {
        return new ConfigurationBuilder().runtime(selectedRuntime());
    }
}
