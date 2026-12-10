package merak;

import merak.api.*;
import merak.graph.*;
import merak.runtime.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/** 真实JDBC持久状态、唯一图定义、同API的同后端及双向跨后端接管。 */
@Timeout(40)
class CrossBackendRecoveryTest {
    private static Stream<Arguments> backends() {
        return Stream.of(BackendId.values())
                .flatMap(
                        source ->
                                Stream.of(BackendId.values())
                                        .map(target -> Arguments.of(source, target)));
    }

    private static TaskBinding task(String name, Supplier<Task> factory) {
        var reference = new TaskReference(name, "1");
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                reference,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> factory.get())
                .bind(reference, Values.empty());
    }

    private static JdbcRunStore store() {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(data);
    }

    private static MerakConfigurator configuration(
            BackendId backend, JdbcRunStore store, GraphRegistry graphs, int profileVersion) {
        var builder =
                MerakConfigurator.builder()
                        .workerThreads(2)
                        .queueCapacity(16)
                        .runtime(
                                new RuntimeConfiguration(
                                        backend,
                                        Set.of(BackendId.AKKA, BackendId.EXECUTOR),
                                        2,
                                        256,
                                        256,
                                        16))
                        .durability(DurabilityOptions.using(store, graphs));
        if (profileVersion > 0)
            builder.executionProfiles(
                    List.of(
                            new ExecutionProfile(
                                    "native", profileVersion, ExecutionMode.NATIVE_ASYNC, 1, 4)));
        return builder.build();
    }

    private static MerakJob job(GraphRegistry graphs, AtomicInteger calls) {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "approval",
                                List.of(),
                                task(
                                        "approval",
                                        () ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "approval",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                }))
                        .node(
                                "after",
                                List.of("approval"),
                                task(
                                        "after",
                                        () ->
                                                context ->
                                                        context.setResult(
                                                                "answer",
                                                                WaitResult.from(
                                                                                context.input(
                                                                                        "approval"))
                                                                        .payload()
                                                                        .require(
                                                                                "answer",
                                                                                Integer.class))))
                        .build();
        return MerakJob.of(
                        "cross-backend",
                        graphs.publish("recovery", "1", "handlers.1", graph, null).graph())
                .withTimeout(Duration.ofSeconds(35));
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (true) {
                        var waiting =
                                handle.waitSnapshots().values().stream()
                                        .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (waiting.isPresent()) return waiting.orElseThrow();
                        Thread.sleep(1);
                    }
                });
    }

    @ParameterizedTest
    @MethodSource("backends")
    void suspendAndTakeoverPreserveIdentityDeadlineProfilesAndExactlyOneTaskEffect(
            BackendId source, BackendId target) throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var definition = job(graphs, calls);
        try (var store = store()) {
            JobHandle original;
            WaitSnapshot originalWait;
            StoredRun paused;
            try (var engine = MerakEngine.createAndStart(configuration(source, store, graphs, 4))) {
                original =
                        engine.submitDurable(
                                        definition,
                                        RunOptions.builder()
                                                .backend(
                                                        merak.runtime.BackendSelection.fixed(
                                                                source))
                                                .executionProfile("native")
                                                .build())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                originalWait = waiting(original);
                assertEquals(source, original.executionDescriptor().backend());
                engine.suspend(original.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                paused = store.load(original.id()).orElseThrow();
                assertTrue(paused.suspended());
                assertInstanceOf(
                        RunSuspendedException.class,
                        assertThrows(
                                        ExecutionException.class,
                                        () -> original.completion().toCompletableFuture().get())
                                .getCause());
            }
            var observed = new CompletableFuture<MerakJobResult>();
            try (var engine = MerakEngine.createAndStart(configuration(source, store, graphs, 4))) {
                var resumed =
                        engine.resume(
                                        original.id(),
                                        RunOptions.builder()
                                                .backend(
                                                        merak.runtime.BackendSelection.fixed(
                                                                target))
                                                .observer(
                                                        (result, failure) -> {
                                                            if (failure == null)
                                                                observed.complete(result);
                                                            else
                                                                observed.completeExceptionally(
                                                                        failure);
                                                        })
                                                .build())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                var active = waiting(resumed);
                assertEquals(target, resumed.executionDescriptor().backend());
                assertEquals("native", resumed.executionDescriptor().defaultExecutionProfile());
                assertEquals(
                        4,
                        resumed.executionDescriptor().executionProfiles().get("native").version());
                assertEquals(
                        ExecutionDescriptor.SelectionReason.RECOVERY_EXPLICIT,
                        resumed.executionDescriptor().selectionReason());
                assertEquals(original.id(), resumed.id());
                assertEquals(originalWait.waitId(), active.waitId());
                assertEquals(originalWait.attempt().id(), active.attempt().id());
                assertEquals(paused.ownerEpoch() + 1, active.attempt().ownerEpoch());
                assertFalse(original.cancel());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        resumed.signal(originalWait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        resumed.signal(active.event(UUID.randomUUID(), Values.of("answer", 42)))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS)
                                .status());
                assertEquals(42, resumed.await().result().get("answer", Integer.class).get());
                assertTrue(observed.get(8, TimeUnit.SECONDS).isSucceed());
                assertEquals(1, calls.get());
                var finished = store.load(original.id()).orElseThrow();
                assertEquals(paused.deadline(), finished.deadline());
                assertEquals(paused.ownerEpoch() + 1, finished.ownerEpoch());
                assertEquals(
                        target,
                        ExecutionDescriptor.fromValues(
                                        Values.copyOf(
                                                (java.util.Map<String, ?>)
                                                        finished.checkpoint()
                                                                .get("execution")
                                                                .orElseThrow()))
                                .backend());
            }
        }
    }

    @Test
    void incompatibleResourcesAreRejectedBeforeClaimAndLeaveTheStoredRecordUntouched()
            throws Exception {
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var definition = job(graphs, calls);
        try (var store = store()) {
            UUID id;
            StoredRun paused;
            try (var engine =
                    MerakEngine.createAndStart(configuration(BackendId.AKKA, store, graphs, 4))) {
                var handle =
                        engine.submitDurable(
                                        definition,
                                        RunOptions.builder().executionProfile("native").build())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                id = handle.id();
                waiting(handle);
                engine.suspend(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                paused = store.load(id).orElseThrow();
            }
            for (int targetVersion : new int[] {0, 5}) {
                try (var engine =
                        MerakEngine.createAndStart(
                                configuration(BackendId.EXECUTOR, store, graphs, targetVersion))) {
                    assertThrows(
                            ExecutionException.class,
                            () -> engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS));
                    assertEquals(paused, store.load(id).orElseThrow());
                    assertEquals(0, engine.activeJobCount());
                    assertEquals(0, engine.resourceStatistics().admittedNodes());
                    assertEquals(1, calls.get());
                }
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            configuration(BackendId.EXECUTOR, store, graphs, 4))) {
                var handle = engine.resume(id).toCompletableFuture().get(8, TimeUnit.SECONDS);
                var wait = waiting(handle);
                handle.signal(wait.event(UUID.randomUUID(), Values.of("answer", 7)))
                        .toCompletableFuture()
                        .get(8, TimeUnit.SECONDS);
                assertEquals(7, handle.await().result().get("answer", Integer.class).get());
                assertEquals(1, calls.get());
            }
        }
    }
}
