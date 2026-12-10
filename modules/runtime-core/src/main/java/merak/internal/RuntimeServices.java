package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** 引擎唯一的执行、存储、异步、观测及预算所有者；后端承载不拥有这些服务。 */
final class RuntimeServices implements AutoCloseable {
    final ThreadPoolExecutor workers;
    final ThreadPoolExecutor compilers;
    final TaskDispatcher taskDispatcher;
    final java.util.Map<String, TaskDispatcher> executionDispatchers;
    final TaskDispatcher compilationDispatcher;
    final CancellationDispatcher cancellations;
    final AsyncContinuations asynchronous;
    final BoundedDispatcher callbacks, publications;
    final EventHub observers;
    final RuntimeResourceBudget resources;
    final merak.runtime.control.ControlCapacity controlCapacity;
    final AtomicInteger nodeCells = new AtomicInteger();
    final merak.metrics.Metrics metrics;
    final StorageDispatcher storage;
    final TerminalTaskStates terminalStates;
    private final java.util.concurrent.atomic.AtomicBoolean closed =
            new java.util.concurrent.atomic.AtomicBoolean();

    RuntimeServices(
            merak.MerakConfigurator configuration, merak.metrics.Metrics metrics, String instance) {
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        var providers = ExecutionDispatchers.resolve(configuration);
        var durability = configuration.durability().orElse(null);
        AtomicInteger threadNumber = new AtomicInteger();
        boolean ownsWorkers = configuration.workerExecutor() == null;
        boolean ownsCompilers = configuration.compilerExecutor() == null;
        workers =
                ownsWorkers
                        ? new ThreadPoolExecutor(
                                configuration.workerThreads(),
                                configuration.workerThreads(),
                                0,
                                TimeUnit.MILLISECONDS,
                                new ArrayBlockingQueue<>(configuration.queueCapacity()),
                                runnable -> {
                                    Thread thread =
                                            new Thread(
                                                    runnable,
                                                    "merak-worker-"
                                                            + instance
                                                            + "-"
                                                            + threadNumber.incrementAndGet());
                                    thread.setDaemon(true);
                                    return thread;
                                },
                                new ThreadPoolExecutor.AbortPolicy())
                        : configuration.workerExecutor();
        taskDispatcher = new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), ownsWorkers);
        executionDispatchers =
                ExecutionDispatchers.create(configuration, taskDispatcher, providers, instance);
        compilers =
                ownsCompilers
                        ? new ThreadPoolExecutor(
                                configuration.compilerThreads(),
                                configuration.compilerThreads(),
                                0,
                                TimeUnit.MILLISECONDS,
                                new ArrayBlockingQueue<>(configuration.compilerQueueCapacity()),
                                runnable -> {
                                    Thread thread =
                                            new Thread(
                                                    runnable,
                                                    "merak-compiler-"
                                                            + instance
                                                            + "-"
                                                            + threadNumber.incrementAndGet());
                                    thread.setDaemon(true);
                                    return thread;
                                },
                                new ThreadPoolExecutor.AbortPolicy())
                        : configuration.compilerExecutor();
        compilationDispatcher =
                new ThreadPoolTaskDispatcher(compilers, new DispatchCounters(), ownsCompilers);
        cancellations =
                new CancellationDispatcher(
                        configuration.cancellationThreads(),
                        configuration.cancellationQueueCapacity(),
                        "merak-cancel-" + instance);
        callbacks =
                new BoundedDispatcher(
                        configuration.callbackThreads(),
                        configuration.callbackQueueCapacity(),
                        "merak-callback-" + instance);
        publications =
                new BoundedDispatcher(
                        configuration.completionThreads(),
                        configuration.completionQueueCapacity(),
                        "merak-completion-" + instance);
        observers =
                new EventHub(
                        configuration.observerThreads(),
                        configuration.observerQueueCapacity(),
                        configuration.observerBufferCapacity(),
                        "merak-observer-" + instance,
                        metrics);
        resources = new RuntimeResourceBudget(configuration);
        controlCapacity =
                new merak.runtime.control.ControlCapacity(
                        configuration.runtime().controlCellCapacity());
        asynchronous =
                new AsyncContinuations(
                        configuration.maxMaterializedNodes(), "merak-async-control-" + instance);
        storage =
                durability == null
                        ? null
                        : new StorageDispatcher(durability, "merak-storage-" + instance, metrics);
        terminalStates =
                storage == null
                        ? null
                        : new TerminalTaskStates(
                                storage,
                                configuration,
                                publications,
                                callbacks,
                                observers,
                                metrics);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        if (terminalStates != null) terminalStates.close();
        if (storage != null) storage.close();
        asynchronous.forceClose();
        executionDispatchers.values().forEach(TaskDispatcher::close);
        compilationDispatcher.close();
        cancellations.close();
        callbacks.close();
        publications.close();
        observers.close();
        resources.close();
        controlCapacity.close();
    }

    void awaitTermination(
            DeadlineBudget budget, java.util.concurrent.atomic.AtomicBoolean interrupted)
            throws InterruptedException, java.util.concurrent.TimeoutException {
        var dispatchers = new java.util.ArrayList<>(executionDispatchers.values());
        dispatchers.add(compilationDispatcher);
        for (var dispatcher : dispatchers) {
            while (!budget.expired()) {
                try {
                    dispatcher.awaitTermination(budget.remainingNanos());
                    break;
                } catch (InterruptedException ignored) {
                    interrupted.set(true);
                }
            }
        }
        while (!budget.expired()) {
            try {
                asynchronous.awaitTermination(budget.remainingNanos());
                break;
            } catch (InterruptedException ignored) {
                interrupted.set(true);
            }
        }
        while (!budget.expired()) {
            try {
                cancellations.awaitTermination(budget.remainingNanos());
                break;
            } catch (InterruptedException ignored) {
                interrupted.set(true);
            }
        }
        for (var dispatcher : new BoundedDispatcher[] {callbacks, publications})
            while (!budget.expired()) {
                try {
                    dispatcher.awaitTermination(budget.remainingNanos());
                    break;
                } catch (InterruptedException ignored) {
                    interrupted.set(true);
                }
            }
        while (!budget.expired()) {
            try {
                observers.awaitTermination(budget.remainingNanos());
                break;
            } catch (InterruptedException ignored) {
                interrupted.set(true);
            }
        }
        if (storage != null && !storage.awaitTermination(budget.remainingNanos()))
            throw new java.util.concurrent.TimeoutException(
                    "Storage cleanup exceeded the close budget");
    }
}
