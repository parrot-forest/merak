package merak.runtime.virtual;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.AsyncTask;
import merak.api.MerakJob;
import merak.api.MerakTaskContext;
import merak.api.RunOptions;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.NodeExecutionPolicy;
import merak.graph.RetryPolicy;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** 同一业务图/API在两个协调后端使用真实虚拟资源，异步等待不占用执行栈。 */
@Timeout(25)
class VirtualRuntimeIntegrationTest {
    private static MerakConfigurator configuration(BackendId backend) {
        return MerakConfigurator.builder()
                .runtime(new RuntimeConfiguration(backend, Set.of(backend), 2, 128, 128, 8))
                .executionProfiles(
                        List.of(new ExecutionProfile("sdk", 1, ExecutionMode.VIRTUAL, 1, 4)))
                .defaultExecutionProfile("sdk")
                .build();
    }

    private static boolean isVirtual() {
        try {
            return (Boolean) Thread.class.getMethod("isVirtual").invoke(Thread.currentThread());
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    @ParameterizedTest
    @EnumSource(BackendId.class)
    void runDefaultAndNodeOverrideUseTheSelectedResources(BackendId backend) throws Exception {
        var virtual = new CompletableFuture<Boolean>();
        var platform = new CompletableFuture<Boolean>();
        var graph =
                ActorAgentGraph.builder()
                        .node("sdk", List.of(), () -> context -> virtual.complete(isVirtual()))
                        .policyNode(
                                "cpu",
                                List.of("sdk"),
                                new NodeExecutionPolicy(
                                        Duration.ZERO,
                                        Duration.ZERO,
                                        RetryPolicy.none(),
                                        "platform"),
                                () -> context -> platform.complete(isVirtual()))
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration(backend))) {
            assertTrue(engine.submit(MerakJob.of("virtual-resources", graph)).await().isSucceed());
            assertTrue(virtual.get(5, TimeUnit.SECONDS));
            assertFalse(platform.get(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource(BackendId.class)
    void nativeAsyncWaitReleasesVirtualSlotAndPostResumesOnVirtualResource(BackendId backend)
            throws Exception {
        var remote = new CompletableFuture<TaskOutcome>();
        var invoked = new CountDownLatch(1);
        var resumed = new CompletableFuture<Boolean>();
        AsyncTask async =
                new AsyncTask() {
                    @Override
                    public java.util.concurrent.CompletionStage<TaskOutcome> executeAsync(
                            merak.api.AsyncTaskContext context) {
                        assertTrue(isVirtual());
                        invoked.countDown();
                        return remote;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        resumed.complete(isVirtual());
                    }
                };
        var graph = ActorAgentGraph.builder().node("async", List.of(), () -> async).build();
        try (var engine = MerakEngine.createAndStart(configuration(backend))) {
            var pending = engine.submit(MerakJob.of("virtual-async", graph));
            assertTrue(invoked.await(5, TimeUnit.SECONDS));
            var probe =
                    engine.submit(
                            MerakJob.of(
                                    "light-probe",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "probe",
                                                    List.of(),
                                                    () -> context -> assertTrue(isVirtual()))
                                            .build()));
            assertTrue(probe.await().isSucceed());
            remote.complete(TaskOutcome.empty());
            assertTrue(pending.await().isSucceed());
            assertTrue(resumed.get(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource(BackendId.class)
    void explicitSubmissionCanSelectPlatformWithoutChangingTheBusinessGraph(BackendId backend)
            throws Exception {
        var virtualCalls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "same-task",
                                List.of(),
                                () ->
                                        context -> {
                                            if (isVirtual()) virtualCalls.incrementAndGet();
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration(backend))) {
            assertTrue(
                    engine.submit(
                                    MerakJob.of("platform-run", graph),
                                    RunOptions.builder().executionProfile("platform").build())
                            .await()
                            .isSucceed());
            assertEquals(0, virtualCalls.get());
            assertTrue(engine.submit(MerakJob.of("virtual-run", graph)).await().isSucceed());
            assertEquals(1, virtualCalls.get());
        }
    }

    private static void eventually(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @ParameterizedTest
    @EnumSource(BackendId.class)
    void virtualCapacitySaturationDefersContinuationUntilAnActualSlotExits(BackendId backend)
            throws Exception {
        var configuration =
                configuration(backend).toBuilder()
                        .executionProfiles(
                                List.of(
                                        new ExecutionProfile(
                                                "sdk", 1, ExecutionMode.VIRTUAL, 1, 1)))
                        .build();
        var remote = new CompletableFuture<TaskOutcome>();
        var asyncEntered = new CountDownLatch(1);
        var occupied = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var posted = new CompletableFuture<Boolean>();
        AsyncTask async =
                new AsyncTask() {
                    @Override
                    public java.util.concurrent.CompletionStage<TaskOutcome> executeAsync(
                            merak.api.AsyncTaskContext context) {
                        asyncEntered.countDown();
                        return remote;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        posted.complete(isVirtual());
                    }
                };
        try (var engine = MerakEngine.createAndStart(configuration)) {
            try {
                var waiting =
                        engine.submit(
                                MerakJob.of(
                                        "async",
                                        ActorAgentGraph.builder()
                                                .node("async", List.of(), () -> async)
                                                .build()));
                assertTrue(asyncEntered.await(5, TimeUnit.SECONDS));
                eventually(
                        () ->
                                engine.runtimeStatistics().executions().get("sdk").retainedSlots()
                                        == 0);
                var blocking =
                        engine.submit(
                                MerakJob.of(
                                        "occupied",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "occupied",
                                                        List.of(),
                                                        () ->
                                                                context -> {
                                                                    occupied.countDown();
                                                                    assertTrue(
                                                                            release.await(
                                                                                    10,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                                                })
                                                .build()));
                assertTrue(occupied.await(5, TimeUnit.SECONDS));
                var queued =
                        engine.submit(
                                MerakJob.of(
                                        "queued",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "queued",
                                                        List.of(),
                                                        () -> context -> assertTrue(isVirtual()))
                                                .build()));
                eventually(() -> engine.runtimeStatistics().executions().get("sdk").queued() == 1);
                assertEquals(2, engine.runtimeStatistics().executions().get("sdk").retainedSlots());
                remote.complete(TaskOutcome.empty());
                eventually(() -> engine.asyncStatistics().queuedContinuations() == 1);
                assertFalse(posted.isDone());
                assertFalse(waiting.completion().toCompletableFuture().isDone());
                release.countDown();
                assertTrue(blocking.await().isSucceed());
                assertTrue(queued.await().isSucceed());
                assertTrue(waiting.await().isSucceed());
                assertTrue(posted.get(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(BackendId.class)
    void cancelledUncooperativeSdkRemainsVisibleUntilItsRealStackExits(BackendId backend)
            throws Exception {
        var configuration =
                configuration(backend).toBuilder()
                        .executionProfiles(
                                List.of(
                                        new ExecutionProfile(
                                                "sdk", 1, ExecutionMode.VIRTUAL, 1, 0)))
                        .build();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        try (var engine = MerakEngine.createAndStart(configuration)) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of(
                                        "uncooperative-sdk",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "sdk",
                                                        List.of(),
                                                        () ->
                                                                context -> {
                                                                    entered.countDown();
                                                                    long deadline =
                                                                            System.nanoTime()
                                                                                    + TimeUnit
                                                                                            .SECONDS
                                                                                            .toNanos(
                                                                                                    10);
                                                                    try {
                                                                        while (release.getCount()
                                                                                != 0) {
                                                                            assertTrue(
                                                                                    System
                                                                                                    .nanoTime()
                                                                                            < deadline);
                                                                            try {
                                                                                release.await(
                                                                                        100,
                                                                                        TimeUnit
                                                                                                .MILLISECONDS);
                                                                            } catch (
                                                                                    InterruptedException
                                                                                            ignored) {
                                                                            }
                                                                        }
                                                                    } finally {
                                                                        exited.countDown();
                                                                    }
                                                                })
                                                .build()));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(merak.api.MerakJobResult.Status.CANCELLED, handle.await().status());
                var observed = engine.runtimeStatistics().executions().get("sdk");
                assertEquals(1, observed.running());
                assertEquals(1, observed.retainedSlots());
                assertEquals(1, exited.getCount());
                var probe =
                        engine.submit(
                                MerakJob.of(
                                        "independent-cpu",
                                        ActorAgentGraph.builder()
                                                .node(
                                                        "probe",
                                                        List.of(),
                                                        () -> context -> assertFalse(isVirtual()))
                                                .build()),
                                RunOptions.builder().executionProfile("platform").build());
                assertTrue(probe.await().isSucceed());
                release.countDown();
                assertTrue(exited.await(5, TimeUnit.SECONDS));
                eventually(
                        () ->
                                engine.runtimeStatistics().executions().get("sdk").retainedSlots()
                                        == 0);
            } finally {
                release.countDown();
            }
        }
    }
}
