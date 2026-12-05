package merak;

import lombok.Builder;
import lombok.Data;

import java.util.concurrent.TimeUnit;

@Data
@lombok.AllArgsConstructor
@Builder(toBuilder = true)
public class MerakConfigurator {
    @Builder.Default
    private int workerThreads = Math.max(2, Runtime.getRuntime().availableProcessors());

    @Builder.Default private int queueCapacity = 4096;
    @Builder.Default private int maxActiveJobs = 1024;
    @Builder.Default private int compilerThreads = 2;
    @Builder.Default private int compilerQueueCapacity = 4096;
    @Builder.Default private long closeTimeoutMillis = 10000;
    private java.util.concurrent.ThreadPoolExecutor workerExecutor;
    private java.util.concurrent.ThreadPoolExecutor compilerExecutor;
    @Builder.Default private int cancellationThreads = 2;
    @Builder.Default private int cancellationQueueCapacity = 4096;
    @Builder.Default private int callbackThreads = 2;
    @Builder.Default private int callbackQueueCapacity = 4096;
    @Builder.Default private int completionThreads = 2;
    @Builder.Default private int completionQueueCapacity = 4096;
    @Builder.Default private int observerThreads = 2;
    @Builder.Default private int observerQueueCapacity = 1024;
    @Builder.Default private int eventHistoryCapacity = 128;
    @Builder.Default private int observerBufferCapacity = 128;
    @Builder.Default private int maxNodesPerRun = 10000;
    @Builder.Default private int maxAdmittedNodes = 1000000;
    @Builder.Default private int maxMaterializedNodes = 4096;
    @Builder.Default private int maxResourceWaiters = 1024;
    @Builder.Default private int maxInFlightAsyncOperations = 4096;

    @Builder.Default
    private java.util.Map<String, Integer> asyncCategoryLimits = java.util.Map.of();

    @Builder.Default private int maxAttemptsPerRun = 100000;
    @Builder.Default private int maxRetainedAttemptRecords = 1000000;
    @Builder.Default private int maxEventWaitsPerRun = 1024;
    @Builder.Default private int maxEventWaits = 4096;
    @Builder.Default private int maxEventBytes = 65536;

    public MerakConfigurator(int workerThreads, int queueCapacity, int maxActiveJobs) {
        this.workerThreads = workerThreads;
        this.queueCapacity = queueCapacity;
        this.maxActiveJobs = maxActiveJobs;
        this.compilerThreads = 2;
        this.compilerQueueCapacity = 4096;
        this.closeTimeoutMillis = 10000;
        this.cancellationThreads = 2;
        this.cancellationQueueCapacity = 4096;
        this.callbackThreads = 2;
        this.callbackQueueCapacity = 4096;
        this.completionThreads = 2;
        this.completionQueueCapacity = 4096;
        this.observerThreads = 2;
        this.observerQueueCapacity = 1024;
        this.eventHistoryCapacity = 128;
        this.observerBufferCapacity = 128;
        this.maxNodesPerRun = 10000;
        this.maxAdmittedNodes = 1000000;
        this.maxMaterializedNodes = 4096;
        this.maxResourceWaiters = 1024;
        this.maxInFlightAsyncOperations = 4096;
        this.asyncCategoryLimits = java.util.Map.of();
        this.maxAttemptsPerRun = 100000;
        this.maxRetainedAttemptRecords = 1000000;
        this.maxEventWaitsPerRun = 1024;
        this.maxEventWaits = 4096;
        this.maxEventBytes = 65536;
        this.defaultExecutorType = "actor";
        this.defaultDslParserType = "default_dsl_parser";
        this.defaultDagSchedulerType = "default_dag_scheduler";
        this.defaultTaskTimeout = 30000;
        this.defaultTaskTimeoutUnit = TimeUnit.MILLISECONDS;
        validate();
    }

    public int workerThreads() {
        return workerThreads;
    }

    public int queueCapacity() {
        return queueCapacity;
    }

    public int maxActiveJobs() {
        return maxActiveJobs;
    }

    public int compilerThreads() {
        return compilerThreads;
    }

    public int compilerQueueCapacity() {
        return compilerQueueCapacity;
    }

    public long closeTimeoutMillis() {
        return closeTimeoutMillis;
    }

    public int cancellationThreads() {
        return cancellationThreads;
    }

    public int cancellationQueueCapacity() {
        return cancellationQueueCapacity;
    }

    public int callbackThreads() {
        return callbackThreads;
    }

    public int callbackQueueCapacity() {
        return callbackQueueCapacity;
    }

    public int completionThreads() {
        return completionThreads;
    }

    public int completionQueueCapacity() {
        return completionQueueCapacity;
    }

    public int observerThreads() {
        return observerThreads;
    }

    public int observerQueueCapacity() {
        return observerQueueCapacity;
    }

    public int eventHistoryCapacity() {
        return eventHistoryCapacity;
    }

    public int observerBufferCapacity() {
        return observerBufferCapacity;
    }

    public int maxNodesPerRun() {
        return maxNodesPerRun;
    }

    public int maxAdmittedNodes() {
        return maxAdmittedNodes;
    }

    public int maxMaterializedNodes() {
        return maxMaterializedNodes;
    }

    public int maxResourceWaiters() {
        return maxResourceWaiters;
    }

    public int maxInFlightAsyncOperations() {
        return maxInFlightAsyncOperations;
    }

    public java.util.Map<String, Integer> asyncCategoryLimits() {
        return asyncCategoryLimits;
    }

    public int maxAttemptsPerRun() {
        return maxAttemptsPerRun;
    }

    public int maxRetainedAttemptRecords() {
        return maxRetainedAttemptRecords;
    }

    public int maxEventWaitsPerRun() {
        return maxEventWaitsPerRun;
    }

    public int maxEventWaits() {
        return maxEventWaits;
    }

    public int maxEventBytes() {
        return maxEventBytes;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(workerThreads, queueCapacity, maxActiveJobs);
        this.defaultExecutorType = defaultExecutorType;
        this.defaultDagSchedulerType = defaultDagSchedulerType;
        this.defaultDslParserType = defaultDslParserType;
        this.defaultTaskTimeout = defaultTaskTimeout;
        this.defaultTaskTimeoutUnit = defaultTaskTimeoutUnit;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.compilerThreads = compilerThreads;
        this.compilerQueueCapacity = compilerQueueCapacity;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            long closeTimeoutMillis,
            java.util.concurrent.ThreadPoolExecutor workerExecutor,
            java.util.concurrent.ThreadPoolExecutor compilerExecutor,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                compilerThreads,
                compilerQueueCapacity,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.closeTimeoutMillis = closeTimeoutMillis;
        this.workerExecutor = workerExecutor;
        this.compilerExecutor = compilerExecutor;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            long closeTimeoutMillis,
            java.util.concurrent.ThreadPoolExecutor workerExecutor,
            java.util.concurrent.ThreadPoolExecutor compilerExecutor,
            int cancellationThreads,
            int cancellationQueueCapacity,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                compilerThreads,
                compilerQueueCapacity,
                closeTimeoutMillis,
                workerExecutor,
                compilerExecutor,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.cancellationThreads = cancellationThreads;
        this.cancellationQueueCapacity = cancellationQueueCapacity;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            long closeTimeoutMillis,
            java.util.concurrent.ThreadPoolExecutor workerExecutor,
            java.util.concurrent.ThreadPoolExecutor compilerExecutor,
            int cancellationThreads,
            int cancellationQueueCapacity,
            int callbackThreads,
            int callbackQueueCapacity,
            int completionThreads,
            int completionQueueCapacity,
            int observerThreads,
            int observerQueueCapacity,
            int eventHistoryCapacity,
            int observerBufferCapacity,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                compilerThreads,
                compilerQueueCapacity,
                closeTimeoutMillis,
                workerExecutor,
                compilerExecutor,
                cancellationThreads,
                cancellationQueueCapacity,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.callbackThreads = callbackThreads;
        this.callbackQueueCapacity = callbackQueueCapacity;
        this.completionThreads = completionThreads;
        this.completionQueueCapacity = completionQueueCapacity;
        this.observerThreads = observerThreads;
        this.observerQueueCapacity = observerQueueCapacity;
        this.eventHistoryCapacity = eventHistoryCapacity;
        this.observerBufferCapacity = observerBufferCapacity;
    }

    public void validate() {
        validate(null);
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            long closeTimeoutMillis,
            java.util.concurrent.ThreadPoolExecutor workerExecutor,
            java.util.concurrent.ThreadPoolExecutor compilerExecutor,
            int cancellationThreads,
            int cancellationQueueCapacity,
            int callbackThreads,
            int callbackQueueCapacity,
            int completionThreads,
            int completionQueueCapacity,
            int observerThreads,
            int observerQueueCapacity,
            int eventHistoryCapacity,
            int observerBufferCapacity,
            int maxNodesPerRun,
            int maxAdmittedNodes,
            int maxMaterializedNodes,
            int maxResourceWaiters,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                compilerThreads,
                compilerQueueCapacity,
                closeTimeoutMillis,
                workerExecutor,
                compilerExecutor,
                cancellationThreads,
                cancellationQueueCapacity,
                callbackThreads,
                callbackQueueCapacity,
                completionThreads,
                completionQueueCapacity,
                observerThreads,
                observerQueueCapacity,
                eventHistoryCapacity,
                observerBufferCapacity,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.maxNodesPerRun = maxNodesPerRun;
        this.maxAdmittedNodes = maxAdmittedNodes;
        this.maxMaterializedNodes = maxMaterializedNodes;
        this.maxResourceWaiters = maxResourceWaiters;
    }

    public MerakConfigurator(
            int workerThreads,
            int queueCapacity,
            int maxActiveJobs,
            int compilerThreads,
            int compilerQueueCapacity,
            long closeTimeoutMillis,
            java.util.concurrent.ThreadPoolExecutor workerExecutor,
            java.util.concurrent.ThreadPoolExecutor compilerExecutor,
            int cancellationThreads,
            int cancellationQueueCapacity,
            int callbackThreads,
            int callbackQueueCapacity,
            int completionThreads,
            int completionQueueCapacity,
            int observerThreads,
            int observerQueueCapacity,
            int eventHistoryCapacity,
            int observerBufferCapacity,
            int maxNodesPerRun,
            int maxAdmittedNodes,
            int maxMaterializedNodes,
            int maxResourceWaiters,
            int maxInFlightAsyncOperations,
            java.util.Map<String, Integer> asyncCategoryLimits,
            int maxAttemptsPerRun,
            int maxRetainedAttemptRecords,
            String defaultExecutorType,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this(
                workerThreads,
                queueCapacity,
                maxActiveJobs,
                compilerThreads,
                compilerQueueCapacity,
                closeTimeoutMillis,
                workerExecutor,
                compilerExecutor,
                cancellationThreads,
                cancellationQueueCapacity,
                callbackThreads,
                callbackQueueCapacity,
                completionThreads,
                completionQueueCapacity,
                observerThreads,
                observerQueueCapacity,
                eventHistoryCapacity,
                observerBufferCapacity,
                maxNodesPerRun,
                maxAdmittedNodes,
                maxMaterializedNodes,
                maxResourceWaiters,
                defaultExecutorType,
                defaultDagSchedulerType,
                defaultDslParserType,
                defaultTaskTimeout,
                defaultTaskTimeoutUnit);
        this.maxInFlightAsyncOperations = maxInFlightAsyncOperations;
        this.asyncCategoryLimits = asyncCategoryLimits;
        this.maxAttemptsPerRun = maxAttemptsPerRun;
        this.maxRetainedAttemptRecords = maxRetainedAttemptRecords;
    }

    public void validate(ExtensionRegistry registry) {
        if (workerThreads < 1
                || queueCapacity < 1
                || maxActiveJobs < 1
                || compilerThreads < 1
                || compilerQueueCapacity < 1
                || cancellationThreads < 1
                || cancellationQueueCapacity < 1
                || callbackThreads < 1
                || callbackQueueCapacity < 1
                || completionThreads < 1
                || completionQueueCapacity < 1
                || observerThreads < 1
                || observerQueueCapacity < 1
                || eventHistoryCapacity < 1
                || observerBufferCapacity < 1
                || maxNodesPerRun < 1
                || maxAdmittedNodes < 1
                || maxMaterializedNodes < 1
                || maxResourceWaiters < 1
                || maxInFlightAsyncOperations < 1
                || maxAttemptsPerRun < 1
                || maxRetainedAttemptRecords < 1
                || maxEventWaitsPerRun < 1
                || maxEventWaits < 1
                || maxEventBytes < 2
                || maxEventBytes > 1_048_576)
            throw new IllegalArgumentException("Engine limits must be positive");
        if (asyncCategoryLimits == null || asyncCategoryLimits.size() > 1024)
            throw new IllegalArgumentException("Invalid async category limits");
        asyncCategoryLimits.forEach(
                (category, limit) -> {
                    merak.api.AsyncTask.validateOperationCategory(category);
                    if (limit == null || limit < 1)
                        throw new IllegalArgumentException("Async category limit must be positive");
                });
        asyncCategoryLimits = java.util.Map.copyOf(asyncCategoryLimits);
        if (closeTimeoutMillis < 1)
            throw new IllegalArgumentException("Close timeout must be positive");
        merak.internal.Durations.checkedNanos(closeTimeoutMillis, TimeUnit.MILLISECONDS);
        validateBorrowed(workerExecutor, workerThreads, queueCapacity);
        validateBorrowed(compilerExecutor, compilerThreads, compilerQueueCapacity);
        if (workerExecutor != null && workerExecutor == compilerExecutor)
            throw new IllegalArgumentException("Compilation and work require separate executors");
        if (!"actor".equalsIgnoreCase(defaultExecutorType))
            throw new UnsupportedOperationException("Only the unified actor runtime is supported");
        if (defaultTaskTimeout < 0 || defaultTaskTimeoutUnit == null)
            throw new IllegalArgumentException("Invalid default timeout");
        merak.internal.Durations.checkedNanos(defaultTaskTimeout, defaultTaskTimeoutUnit);
        if (defaultDslParserType == null
                || defaultDslParserType.isBlank()
                || !(registry == null
                        ? merak.core.dsl.DSLParserCreate.isRegistered(defaultDslParserType)
                        : registry.hasParser(defaultDslParserType)))
            throw new IllegalArgumentException(
                    "Unknown default DSL parser: " + defaultDslParserType);
        if (defaultDagSchedulerType == null
                || defaultDagSchedulerType.isBlank()
                || !(registry == null
                        ? merak.core.dag.DAGSchedulerCreate.isRegistered(defaultDagSchedulerType)
                        : registry.hasScheduler(defaultDagSchedulerType)))
            throw new IllegalArgumentException(
                    "Unknown default DAG scheduler: " + defaultDagSchedulerType);
    }

    private static void validateBorrowed(
            java.util.concurrent.ThreadPoolExecutor executor, int threads, int capacity) {
        if (executor == null) return;
        long actualCapacity =
                (long) executor.getQueue().size() + executor.getQueue().remainingCapacity();
        if (executor.isShutdown()
                || executor.getCorePoolSize() != threads
                || executor.getMaximumPoolSize() != threads
                || actualCapacity != capacity
                || executor.getRejectedExecutionHandler().getClass()
                        != java.util.concurrent.ThreadPoolExecutor.AbortPolicy.class)
            throw new IllegalArgumentException(
                    "Borrowed executor must match fixed thread/queue limits and use AbortPolicy");
    }

    private static MerakConfigurator initDefaultConfigurator() {
        return MerakConfigurator.builder().build();
    }

    @Builder.Default private String defaultExecutorType = "actor";

    @Builder.Default private String defaultDagSchedulerType = "default_dag_scheduler";

    @Builder.Default private String defaultDslParserType = "default_dsl_parser";

    @Builder.Default private long defaultTaskTimeout = 30000;

    @Builder.Default private TimeUnit defaultTaskTimeoutUnit = TimeUnit.MILLISECONDS;

    public static MerakConfigurator conf() {
        return initDefaultConfigurator();
    }

    public static MerakConfigurator defaultConf() {
        return initDefaultConfigurator();
    }
}
