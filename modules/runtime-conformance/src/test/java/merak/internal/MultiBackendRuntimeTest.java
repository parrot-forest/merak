package merak.internal;

import merak.MerakConfigurator;
import merak.api.AsyncTask;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.RunOptions;
import merak.api.Task;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.akka.AkkaBackend;
import merak.runtime.control.ControlCapacity;
import merak.runtime.executor.ExecutorBackend;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellSystem;
import merak.runtime.spi.RuntimeBackendProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** 一个引擎的真实双后端使用同一组执行/异步/控制资源，运行路由固定，故障不会关闭另一后端。 */
@Timeout(30)
class MultiBackendRuntimeTest {
    private static RuntimeConfiguration backends() {
        return new RuntimeConfiguration(
                BackendId.AKKA, Set.of(BackendId.AKKA, BackendId.EXECUTOR), 2, 128, 128, 8);
    }

    private static RuntimeBackendProvider provider(BackendId id) {
        return id == BackendId.AKKA ? new AkkaBackend() : new ExecutorBackend();
    }

    private static RuntimeManager start(
            MerakConfigurator configuration,
            Map<BackendId, CellSystem<ExecutionProtocol.Command>> systems,
            Map<UUID, BackendId> routes,
            AtomicReference<ControlCapacity> sharedCapacity) {
        return new RuntimeManager(
                configuration,
                (backend, workers, factory, name, capacity) -> {
                    var previous = sharedCapacity.getAndSet(capacity);
                    if (previous != null) {
                        assertSame(previous, capacity);
                    }
                    var system =
                            provider(backend)
                                    .<ExecutionProtocol.Command>start(
                                            context -> {
                                                var delegate = factory.create(context);
                                                return new CellHandler<
                                                        ExecutionProtocol.Command>() {
                                                    @Override
                                                    public void onMessage(
                                                            ExecutionProtocol.Command message)
                                                            throws Exception {
                                                        if (message
                                                                instanceof
                                                                ExecutionProtocol.AdmitRun
                                                                                admitted) {
                                                            assertEquals(
                                                                    backend,
                                                                    admitted.admission().backend());
                                                            routes.put(
                                                                    admitted.submission().id(),
                                                                    backend);
                                                        }
                                                        delegate.onMessage(message);
                                                    }

                                                    @Override
                                                    public void onStop() throws Exception {
                                                        delegate.onStop();
                                                    }
                                                };
                                            },
                                            name,
                                            configuration.runtime(),
                                            capacity);
                    systems.put(backend, system);
                    return system;
                });
    }

    private static MerakJob job(String name, java.util.function.Supplier<? extends Task> factory) {
        return MerakJob.of(
                name, ActorAgentGraph.builder().node("work", List.of(), factory).build());
    }

    private static RunOptions options(BackendId backend) {
        return RunOptions.builder().backend(merak.runtime.BackendSelection.fixed(backend)).build();
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) {
                        Thread.sleep(1);
                    }
                });
    }

    @Test
    void explicitRoutesShareOneActiveRunLimitAndReleaseItAfterRealCompletion() throws Exception {
        var systems = new ConcurrentHashMap<BackendId, CellSystem<ExecutionProtocol.Command>>();
        var routes = new ConcurrentHashMap<UUID, BackendId>();
        var capacity = new AtomicReference<ControlCapacity>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var configuration =
                MerakConfigurator.builder()
                        .runtime(backends())
                        .workerThreads(1)
                        .maxActiveJobs(2)
                        .build();
        try (var runtime = start(configuration, systems, routes, capacity)) {
            var first =
                    runtime.submit(
                            job(
                                    "first",
                                    () ->
                                            context -> {
                                                entered.countDown();
                                                assertTrue(release.await(5, TimeUnit.SECONDS));
                                            }),
                            options(BackendId.AKKA));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var second =
                        runtime.submit(
                                job("second", () -> context -> calls.incrementAndGet()),
                                options(BackendId.EXECUTOR));
                eventually(() -> routes.size() == 2);
                assertEquals(2, runtime.activeJobCount());
                var rejected = job("capacity-probe", () -> context -> calls.incrementAndGet());
                assertThrows(
                        RejectedExecutionException.class,
                        () -> runtime.submit(rejected, options(BackendId.EXECUTOR)));
                assertEquals(0, calls.get());
                release.countDown();
                assertTrue(first.await().isSucceed());
                assertTrue(second.await().isSucceed());
                assertEquals(BackendId.AKKA, routes.get(first.id()));
                assertEquals(BackendId.EXECUTOR, routes.get(second.id()));
                assertTrue(
                        runtime.submit(rejected, options(BackendId.EXECUTOR)).await().isSucceed());
                assertEquals(2, calls.get());
            } finally {
                release.countDown();
            }
        }
        assertTrue(capacity.get().snapshot().drained());
    }

    @Test
    void lossOfOneBackendPreservesTheOthersAsyncContinuationAndGlobalServices() throws Exception {
        var systems = new ConcurrentHashMap<BackendId, CellSystem<ExecutionProtocol.Command>>();
        var routes = new ConcurrentHashMap<UUID, BackendId>();
        var capacity = new AtomicReference<ControlCapacity>();
        var actorSource = new CompletableFuture<TaskOutcome>();
        var executorSource = new CompletableFuture<TaskOutcome>();
        var actorEntered = new CountDownLatch(1);
        var executorEntered = new CountDownLatch(1);
        var configuration =
                MerakConfigurator.builder().runtime(backends()).workerThreads(2).build();
        try (var runtime = start(configuration, systems, routes, capacity)) {
            var actor =
                    runtime.submit(
                            job(
                                    "actor-async",
                                    () ->
                                            (AsyncTask)
                                                    context -> {
                                                        actorEntered.countDown();
                                                        return actorSource;
                                                    }),
                            options(BackendId.AKKA));
            var executor =
                    runtime.submit(
                            job(
                                    "executor-async",
                                    () ->
                                            (AsyncTask)
                                                    context -> {
                                                        executorEntered.countDown();
                                                        return executorSource;
                                                    }),
                            options(BackendId.EXECUTOR));
            try {
                assertTrue(actorEntered.await(5, TimeUnit.SECONDS));
                assertTrue(executorEntered.await(5, TimeUnit.SECONDS));
                var actorSystem = systems.get(BackendId.AKKA);
                actorSystem.terminate();
                actorSystem.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.FAILED, actor.await().status());
                executorSource.complete(TaskOutcome.result(Values.of("answer", 42)));
                assertEquals(42, executor.await().result().get("answer", Integer.class).get());
                var probe =
                        job("surviving-backend", () -> context -> context.setResult("ready", true));
                assertThrows(
                        IllegalStateException.class,
                        () -> runtime.submit(probe, options(BackendId.AKKA)));
                assertTrue(runtime.submit(probe, options(BackendId.EXECUTOR)).await().isSucceed());
            } finally {
                actorSource.complete(TaskOutcome.result(Values.empty()));
                executorSource.complete(TaskOutcome.result(Values.empty()));
            }
            eventually(() -> runtime.asyncOperationStatistics().inFlight() == 0);
        }
        assertTrue(capacity.get().snapshot().drained());
    }

    @Test
    void bothBackendsUseOneSdkLimitAndReturnItOnlyAfterSettlement() throws Exception {
        var systems = new ConcurrentHashMap<BackendId, CellSystem<ExecutionProtocol.Command>>();
        var routes = new ConcurrentHashMap<UUID, BackendId>();
        var capacity = new AtomicReference<ControlCapacity>();
        var entered = new CountDownLatch(1);
        var source = new CompletableFuture<TaskOutcome>();
        var executorCalls = new AtomicInteger();
        var configuration =
                MerakConfigurator.builder()
                        .runtime(backends())
                        .workerThreads(2)
                        .maxInFlightAsyncOperations(1)
                        .build();
        try (var runtime = start(configuration, systems, routes, capacity)) {
            var actor =
                    runtime.submit(
                            job(
                                    "sdk-owner",
                                    () ->
                                            (AsyncTask)
                                                    context -> {
                                                        entered.countDown();
                                                        return source;
                                                    }),
                            options(BackendId.AKKA));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals(1, runtime.asyncOperationStatistics().inFlight());
                var probe =
                        job(
                                "sdk-capacity-probe",
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    executorCalls.incrementAndGet();
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.result(
                                                                    Values.of("answer", 42)));
                                                });
                assertEquals(
                        MerakJobResult.Status.FAILED,
                        runtime.submit(probe, options(BackendId.EXECUTOR)).await().status());
                assertEquals(0, executorCalls.get());
                assertEquals(1, runtime.asyncOperationStatistics().inFlight());
                source.complete(TaskOutcome.result(Values.empty()));
                assertTrue(actor.await().isSucceed());
                eventually(() -> runtime.asyncOperationStatistics().inFlight() == 0);
                assertEquals(
                        42,
                        runtime.submit(probe, options(BackendId.EXECUTOR))
                                .await()
                                .result()
                                .get("answer", Integer.class)
                                .get());
                assertEquals(1, executorCalls.get());
            } finally {
                source.complete(TaskOutcome.result(Values.empty()));
            }
        }
        assertTrue(capacity.get().snapshot().drained());
    }

    @Test
    void secondBackendStartupFailureTerminatesTheFirstAndPreservesBorrowedWorkers()
            throws Exception {
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
        var first = new AtomicReference<CellSystem<ExecutionProtocol.Command>>();
        var capacity = new AtomicReference<ControlCapacity>();
        var failure = new IllegalStateException("Injected second backend startup failure");
        var configuration =
                MerakConfigurator.builder()
                        .runtime(backends())
                        .workerThreads(1)
                        .queueCapacity(4)
                        .workerExecutor(workers)
                        .build();
        try {
            assertSame(
                    failure,
                    assertThrows(
                            IllegalStateException.class,
                            () ->
                                    new RuntimeManager(
                                            configuration,
                                            (backend, pool, factory, name, shared) -> {
                                                capacity.set(shared);
                                                if (backend == BackendId.EXECUTOR) {
                                                    throw failure;
                                                }
                                                var system =
                                                        provider(backend)
                                                                .start(
                                                                        factory,
                                                                        name,
                                                                        configuration.runtime(),
                                                                        shared);
                                                first.set(system);
                                                return system;
                                            })));
            first.get().termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(capacity.get().snapshot().drained());
            assertFalse(workers.isShutdown());
            assertEquals(42, workers.submit(() -> 42).get(5, TimeUnit.SECONDS));
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
