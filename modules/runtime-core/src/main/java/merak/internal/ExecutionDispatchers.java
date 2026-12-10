package merak.internal;

import merak.MerakConfigurator;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.spi.TaskDispatcher;
import merak.runtime.spi.TaskDispatcherProvider;
import merak.runtime.dispatch.DispatchCounters;

import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** 同一引擎的宿主执行资源目录；两个协调后端及所有run共用，不为每个run创建执行池。 */
final class ExecutionDispatchers {
    private ExecutionDispatchers() {}

    /** 仅做能力预检；必须在创建共享资源和初始化存储前调用。 */
    static Map<ExecutionMode, TaskDispatcherProvider> resolve(MerakConfigurator configuration) {
        var needed = java.util.EnumSet.noneOf(ExecutionMode.class);
        for (var profile : configuration.executionProfiles()) {
            if (profile.mode() == ExecutionMode.VIRTUAL) {
                if (Runtime.version().feature() < 21) {
                    throw new IllegalStateException("VIRTUAL execution requires Java21 or newer");
                }
                needed.add(profile.mode());
            }
        }
        var providers = new EnumMap<ExecutionMode, TaskDispatcherProvider>(ExecutionMode.class);
        if (needed.isEmpty()) return Map.of();
        for (var provider : ServiceLoader.load(TaskDispatcherProvider.class)) {
            var descriptor = java.util.Objects.requireNonNull(provider.descriptor(), "descriptor");
            if (!needed.contains(descriptor.mode())) continue;
            if (descriptor.spiVersion() != TaskDispatcherProvider.SPI_VERSION) {
                throw new IllegalStateException("Unsupported task dispatcher SPI version");
            }
            if (descriptor.minimumJavaFeature() > Runtime.version().feature()) {
                throw new IllegalStateException(
                        "Execution mode requires Java "
                                + descriptor.minimumJavaFeature()
                                + ": "
                                + descriptor.mode());
            }
            if (providers.putIfAbsent(descriptor.mode(), provider) != null) {
                throw new IllegalStateException(
                        "Duplicate task dispatcher provider: " + descriptor.mode());
            }
        }
        if (!providers.keySet().containsAll(needed)) {
            throw new IllegalStateException(
                    "Required task dispatcher provider is not installed: " + needed);
        }
        return Collections.unmodifiableMap(providers);
    }

    static Map<String, TaskDispatcher> create(
            MerakConfigurator configuration,
            TaskDispatcher platform,
            Map<ExecutionMode, TaskDispatcherProvider> providers,
            String instance) {
        var dispatchers = new LinkedHashMap<String, TaskDispatcher>();
        dispatchers.put("platform", platform);
        try {
            for (var profile : configuration.executionProfiles()) {
                String name = "merak-execution-" + instance + "-" + profile.id();
                TaskDispatcher dispatcher;
                if (profile.mode() == ExecutionMode.VIRTUAL) {
                    dispatcher =
                            java.util.Objects.requireNonNull(
                                    providers.get(profile.mode()).create(profile, name),
                                    "taskDispatcher");
                } else {
                    var number = new java.util.concurrent.atomic.AtomicInteger();
                    var queue =
                            profile.queueCapacity() == 0
                                    ? new SynchronousQueue<Runnable>()
                                    : new ArrayBlockingQueue<Runnable>(profile.queueCapacity());
                    var executor =
                            new ThreadPoolExecutor(
                                    profile.concurrency(),
                                    profile.concurrency(),
                                    0,
                                    TimeUnit.MILLISECONDS,
                                    queue,
                                    action -> {
                                        var thread =
                                                new Thread(
                                                        action,
                                                        name + "-" + number.incrementAndGet());
                                        thread.setDaemon(true);
                                        return thread;
                                    },
                                    new ThreadPoolExecutor.AbortPolicy());
                    dispatcher =
                            new ThreadPoolTaskDispatcher(executor, new DispatchCounters(), true);
                }
                dispatchers.put(profile.id(), dispatcher);
            }
            return Collections.unmodifiableMap(dispatchers);
        } catch (RuntimeException | Error failure) {
            dispatchers.values().forEach(TaskDispatcher::close);
            throw failure;
        }
    }
}
