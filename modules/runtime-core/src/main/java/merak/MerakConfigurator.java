package merak;

import lombok.Builder;
import lombok.Getter;
import lombok.experimental.Accessors;

import java.util.concurrent.TimeUnit;

/** 不可变引擎配置。通过builder创建，修改配置必须构造新对象。 */
@Getter
@Accessors(fluent = true)
public final class MerakConfigurator {
    private final merak.runtime.RuntimeConfiguration runtime;
    private final ExtensionRegistry extensions;
    private final java.util.List<merak.runtime.ExecutionProfile> executionProfiles;
    private final String defaultExecutionProfile;

    @Getter(lombok.AccessLevel.NONE)
    private final merak.store.DurabilityOptions durability;

    private final int workerThreads;
    private final int queueCapacity;
    private final int maxActiveJobs;
    private final int compilerThreads;
    private final int compilerQueueCapacity;
    private final long closeTimeoutMillis;
    private final java.util.concurrent.ThreadPoolExecutor workerExecutor;
    private final java.util.concurrent.ThreadPoolExecutor compilerExecutor;
    private final int cancellationThreads;
    private final int cancellationQueueCapacity;
    private final int callbackThreads;
    private final int callbackQueueCapacity;
    private final int completionThreads;
    private final int completionQueueCapacity;
    private final int observerThreads;
    private final int observerQueueCapacity;
    private final int eventHistoryCapacity;
    private final int observerBufferCapacity;
    private final int maxNodesPerRun;
    private final int maxAdmittedNodes;
    private final int maxMaterializedNodes;
    private final int maxResourceWaiters;
    private final int maxInFlightAsyncOperations;
    private final java.util.Map<String, Integer> asyncCategoryLimits;
    private final int maxAttemptsPerRun;
    private final int maxRetainedAttemptRecords;
    private final int maxEventWaitsPerRun;
    private final int maxEventWaits;
    private final int maxEventBytes;
    private final String defaultDagSchedulerType;
    private final String defaultDslParserType;
    private final long defaultTaskTimeout;
    private final TimeUnit defaultTaskTimeoutUnit;

    @Builder(toBuilder = true)
    private MerakConfigurator(
            merak.runtime.RuntimeConfiguration runtime,
            ExtensionRegistry extensions,
            java.util.List<merak.runtime.ExecutionProfile> executionProfiles,
            String defaultExecutionProfile,
            merak.store.DurabilityOptions durability,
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
            int maxEventWaitsPerRun,
            int maxEventWaits,
            int maxEventBytes,
            String defaultDagSchedulerType,
            String defaultDslParserType,
            long defaultTaskTimeout,
            TimeUnit defaultTaskTimeoutUnit) {
        this.runtime = java.util.Objects.requireNonNull(runtime, "runtime");
        this.extensions = java.util.Objects.requireNonNull(extensions, "extensions").snapshot();
        this.executionProfiles =
                java.util.List.copyOf(
                        java.util.Objects.requireNonNull(executionProfiles, "executionProfiles"));
        this.defaultExecutionProfile =
                java.util.Objects.requireNonNull(
                        defaultExecutionProfile, "defaultExecutionProfile");
        this.durability = durability;
        this.workerThreads = workerThreads;
        this.queueCapacity = queueCapacity;
        this.maxActiveJobs = maxActiveJobs;
        this.compilerThreads = compilerThreads;
        this.compilerQueueCapacity = compilerQueueCapacity;
        this.closeTimeoutMillis = closeTimeoutMillis;
        this.workerExecutor = workerExecutor;
        this.compilerExecutor = compilerExecutor;
        this.cancellationThreads = cancellationThreads;
        this.cancellationQueueCapacity = cancellationQueueCapacity;
        this.callbackThreads = callbackThreads;
        this.callbackQueueCapacity = callbackQueueCapacity;
        this.completionThreads = completionThreads;
        this.completionQueueCapacity = completionQueueCapacity;
        this.observerThreads = observerThreads;
        this.observerQueueCapacity = observerQueueCapacity;
        this.eventHistoryCapacity = eventHistoryCapacity;
        this.observerBufferCapacity = observerBufferCapacity;
        this.maxNodesPerRun = maxNodesPerRun;
        this.maxAdmittedNodes = maxAdmittedNodes;
        this.maxMaterializedNodes = maxMaterializedNodes;
        this.maxResourceWaiters = maxResourceWaiters;
        this.maxInFlightAsyncOperations = maxInFlightAsyncOperations;
        this.asyncCategoryLimits =
                asyncCategoryLimits == null ? null : java.util.Map.copyOf(asyncCategoryLimits);
        this.maxAttemptsPerRun = maxAttemptsPerRun;
        this.maxRetainedAttemptRecords = maxRetainedAttemptRecords;
        this.maxEventWaitsPerRun = maxEventWaitsPerRun;
        this.maxEventWaits = maxEventWaits;
        this.maxEventBytes = maxEventBytes;
        this.defaultDagSchedulerType = defaultDagSchedulerType;
        this.defaultDslParserType = defaultDslParserType;
        this.defaultTaskTimeout = defaultTaskTimeout;
        this.defaultTaskTimeoutUnit = defaultTaskTimeoutUnit;
    }

    /** 所有默认值只在builder中定义，不维护位置参数构造器链。 */
    public static class MerakConfiguratorBuilder {
        private ExtensionRegistry extensions = new ExtensionRegistry();
        private java.util.List<merak.runtime.ExecutionProfile> executionProfiles =
                java.util.List.of();
        private String defaultExecutionProfile = "platform";
        private merak.runtime.RuntimeConfiguration runtime =
                merak.runtime.RuntimeConfiguration.defaults();
        private int workerThreads = Math.max(2, Runtime.getRuntime().availableProcessors());
        private int queueCapacity = 4096;
        private int maxActiveJobs = 1024;
        private int compilerThreads = 2;
        private int compilerQueueCapacity = 4096;
        private long closeTimeoutMillis = 10000;
        private int cancellationThreads = 2;
        private int cancellationQueueCapacity = 4096;
        private int callbackThreads = 2;
        private int callbackQueueCapacity = 4096;
        private int completionThreads = 2;
        private int completionQueueCapacity = 4096;
        private int observerThreads = 2;
        private int observerQueueCapacity = 1024;
        private int eventHistoryCapacity = 128;
        private int observerBufferCapacity = 128;
        private int maxNodesPerRun = 10000;
        private int maxAdmittedNodes = 1000000;
        private int maxMaterializedNodes = 4096;
        private int maxResourceWaiters = 1024;
        private int maxInFlightAsyncOperations = 4096;
        private java.util.Map<String, Integer> asyncCategoryLimits = java.util.Map.of();
        private int maxAttemptsPerRun = 100000;
        private int maxRetainedAttemptRecords = 1000000;
        private int maxEventWaitsPerRun = 1024;
        private int maxEventWaits = 4096;
        private int maxEventBytes = 65536;
        private String defaultDagSchedulerType = "default_dag_scheduler";
        private String defaultDslParserType = "default_dsl_parser";
        private long defaultTaskTimeout = 30000;
        private TimeUnit defaultTaskTimeoutUnit = TimeUnit.MILLISECONDS;
    }

    /** 持久化服务由宿主提供，未配置时使用内存运行。 */
    public java.util.Optional<merak.store.DurabilityOptions> durability() {
        return java.util.Optional.ofNullable(durability);
    }

    /** 只读宿主执行资源描述；platform由唯一平台worker配置定义。 */
    public java.util.Map<String, merak.runtime.ExecutionProfile> executionProfileCatalog() {
        var catalog = new java.util.LinkedHashMap<String, merak.runtime.ExecutionProfile>();
        catalog.put(
                "platform",
                new merak.runtime.ExecutionProfile(
                        "platform",
                        1,
                        merak.runtime.ExecutionMode.PLATFORM,
                        workerThreads,
                        queueCapacity));
        for (var profile : executionProfiles) catalog.put(profile.id(), profile);
        return java.util.Collections.unmodifiableMap(catalog);
    }

    /** 检查整个冻结模板树；不执行工厂、授权或外部业务。 */
    public void validateExecutionProfiles(merak.graph.ActorAgentGraph graph) {
        validateExecutionProfiles(graph, new java.util.IdentityHashMap<>());
    }

    private void validateExecutionProfiles(
            merak.graph.ActorAgentGraph graph,
            java.util.IdentityHashMap<merak.graph.ActorAgentGraph, Boolean> seen) {
        if (seen.put(graph, Boolean.TRUE) != null) return;
        var catalog = executionProfileCatalog();
        for (var node : graph.nodes().values()) {
            var selected = node.executionPolicy().executionProfile();
            if (selected != null && !catalog.containsKey(selected)) {
                throw new IllegalArgumentException("Unknown node execution profile: " + selected);
            }
            node.evolutionPolicy()
                    .ifPresent(
                            policy -> {
                                if (!catalog.keySet().containsAll(policy.executionProfiles())) {
                                    throw new IllegalArgumentException(
                                            "Graph policy references an unregistered execution profile");
                                }
                            });
            for (var child : node.fanOuts().values())
                validateExecutionProfiles(child.graph(), seen);
            for (var child : node.loops().values()) validateExecutionProfiles(child.graph(), seen);
        }
    }

    public void validate() {
        if (runtime.controlCellCapacity() < runtime.allowedBackends().size()
                || runtime.mailboxCapacity() < 2) {
            throw new IllegalArgumentException(
                    "Runtime control capacity cannot admit backend roots and shutdown credit");
        }
        var profileIds = new java.util.HashSet<String>();
        profileIds.add("platform");
        for (var profile : executionProfiles) {
            if (!profileIds.add(profile.id())) {
                throw new IllegalArgumentException("Duplicate execution profile: " + profile.id());
            }
        }
        if (!profileIds.contains(defaultExecutionProfile)) {
            throw new IllegalArgumentException(
                    "Unknown default execution profile: " + defaultExecutionProfile);
        }
        ExtensionRegistry registry = extensions;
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
        if (closeTimeoutMillis < 1)
            throw new IllegalArgumentException("Close timeout must be positive");
        merak.internal.Durations.checkedNanos(closeTimeoutMillis, TimeUnit.MILLISECONDS);
        validateBorrowed(workerExecutor, workerThreads, queueCapacity);
        validateBorrowed(compilerExecutor, compilerThreads, compilerQueueCapacity);
        if (workerExecutor != null && workerExecutor == compilerExecutor)
            throw new IllegalArgumentException("Compilation and work require separate executors");
        if (defaultTaskTimeout < 0 || defaultTaskTimeoutUnit == null)
            throw new IllegalArgumentException("Invalid default timeout");
        merak.internal.Durations.checkedNanos(defaultTaskTimeout, defaultTaskTimeoutUnit);
        if (defaultDslParserType == null
                || defaultDslParserType.isBlank()
                || !registry.hasParser(defaultDslParserType))
            throw new IllegalArgumentException(
                    "Unknown default DSL parser: " + defaultDslParserType);
        if (defaultDagSchedulerType == null
                || defaultDagSchedulerType.isBlank()
                || !registry.hasScheduler(defaultDagSchedulerType))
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

    public static MerakConfigurator defaultConf() {
        return builder().build();
    }
}
