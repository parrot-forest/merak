package merak;

import lombok.Builder;
import lombok.Data;

import java.util.concurrent.TimeUnit;

@Data
@lombok.AllArgsConstructor
@Builder(toBuilder = true)
public class MerakConfigurator {
    @Builder.Default private int workerThreads = Math.max(2, Runtime.getRuntime().availableProcessors());
    @Builder.Default private int queueCapacity = 4096;
    @Builder.Default private int maxActiveJobs = 1024;

    public MerakConfigurator(int workerThreads, int queueCapacity, int maxActiveJobs) {
        this.workerThreads = workerThreads; this.queueCapacity = queueCapacity; this.maxActiveJobs = maxActiveJobs;
        this.defaultExecutorType = "actor"; this.defaultDslParserType = "default_dsl_parser";
        this.defaultDagSchedulerType = "default_dag_scheduler"; this.defaultTaskTimeout = 30000;
        this.defaultTaskTimeoutUnit = TimeUnit.MILLISECONDS;
        validate();
    }
    public int workerThreads() { return workerThreads; }
    public int queueCapacity() { return queueCapacity; }
    public int maxActiveJobs() { return maxActiveJobs; }
    public void validate() {
        if (workerThreads < 1 || queueCapacity < 1 || maxActiveJobs < 1) throw new IllegalArgumentException("Engine limits must be positive");
        if (!"actor".equalsIgnoreCase(defaultExecutorType)) throw new UnsupportedOperationException("Only the unified actor runtime is supported");
        if (defaultTaskTimeout < 0 || defaultTaskTimeoutUnit == null) throw new IllegalArgumentException("Invalid default timeout");
    }
    private static MerakConfigurator initDefaultConfigurator() {
        return MerakConfigurator
                .builder()
                .build();
    }

    @Builder.Default
    private String defaultExecutorType = "actor";

    @Builder.Default
    private String defaultDagSchedulerType = "default_dag_scheduler";

    @Builder.Default
    private String defaultDslParserType = "default_dsl_parser";

    @Builder.Default
    private long defaultTaskTimeout = 30000;

    @Builder.Default
    private TimeUnit defaultTaskTimeoutUnit = TimeUnit.MILLISECONDS;

    public static MerakConfigurator conf() {
        return initDefaultConfigurator();
    }

    public static MerakConfigurator defaultConf() {
        return initDefaultConfigurator();
    }
}
