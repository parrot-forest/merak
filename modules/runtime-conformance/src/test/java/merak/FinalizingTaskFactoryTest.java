package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.reflect.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class FinalizingTaskFactoryTest {
    private static JdbcRunStore store() {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(data);
    }

    private static final TaskDescriptor DESCRIPTOR =
            new TaskDescriptor(
                    new TaskReference("finalize", "1"),
                    ConfigurationSchema.anyObject(),
                    TaskDescriptor.Effect.PURE,
                    TaskDescriptor.Recovery.REPLAY_SAFE,
                    merak.graph.TaskDescriptor.StopContract.NONE);

    private static MerakEngine engine(RunStore store, GraphRegistry graphs) {
        return MerakEngine.createAndStart(
                merak.RuntimeTestConfiguration.builder().workerThreads(1).build().toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, graphs))
                        .build());
    }

    private static TaskBinding binding(
            AtomicInteger creates,
            java.util.function.BiFunction<TaskCheckpointView, RunState, Map<String, Values>>
                    finalization) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                DESCRIPTOR,
                                new FinalizingTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        creates.incrementAndGet();
                                        return (AsyncTask)
                                                context ->
                                                        context.state()
                                                                .read("business")
                                                                .thenCompose(
                                                                        before ->
                                                                                before.revision()
                                                                                                == 0
                                                                                        ? context.state()
                                                                                                .compareAndSet(
                                                                                                        "business",
                                                                                                        0,
                                                                                                        Values
                                                                                                                .of(
                                                                                                                        "reserved",
                                                                                                                        17))
                                                                                        : CompletableFuture
                                                                                                .completedStage(
                                                                                                        new TaskStateAccess
                                                                                                                .Update(
                                                                                                                false,
                                                                                                                before)))
                                                                .thenApply(
                                                                        ignored ->
                                                                                TaskOutcome.result(
                                                                                        Values.of(
                                                                                                "answer",
                                                                                                42)));
                                    }

                                    @Override
                                    public Map<String, Values> finalizeCheckpoint(
                                            Values configuration,
                                            TaskCheckpointView view,
                                            RunState state) {
                                        assertTrue(
                                                Thread.currentThread()
                                                        .getName()
                                                        .startsWith("merak-storage-"));
                                        assertTrue(state.terminal());
                                        return finalization.apply(view, state);
                                    }
                                });
        return tasks.bind(DESCRIPTOR.reference(), Values.empty());
    }

    private static MerakJob job(GraphRegistry graphs, TaskBinding binding, boolean duplicate) {
        var builder = ActorAgentGraph.builder().node("run", List.of(), binding);
        if (duplicate)
            builder.node(
                    "other",
                    List.of("run"),
                    binding(
                            new AtomicInteger(),
                            (view, state) -> Map.of("business", Values.of("spent", 5))));
        return MerakJob.published(
                "finalize", graphs.publish("finalize", "1", "handlers.1", builder.build(), null));
    }

    @Test
    void terminalStateAndFinalizedBusinessDataPublishOnlyAfterTheSameCommit() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var finalizations = new AtomicInteger();
        var creates = new AtomicInteger();
        var graphs = new GraphRegistry();
        var job =
                job(
                        graphs,
                        binding(
                                creates,
                                (view, state) -> {
                                    finalizations.incrementAndGet();
                                    assertEquals(
                                            17,
                                            view.taskStates()
                                                    .get("business")
                                                    .data()
                                                    .require("reserved", Integer.class));
                                    assertThrows(
                                            UnsupportedOperationException.class,
                                            () -> view.taskStates().clear());
                                    assertThrows(
                                            UnsupportedOperationException.class,
                                            () -> view.nodes().clear());
                                    assertEquals(RunState.SUCCEEDED, state);
                                    return Map.of("business", Values.of("spent", 5));
                                }),
                        false);
        try (var store = store()) {
            RunStore gated =
                    (RunStore)
                            Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("commit")
                                                && ((StoreCommit) arguments[0])
                                                        .next()
                                                        .state()
                                                        .terminal()) {
                                            entered.countDown();
                                            assertTrue(release.await(6, TimeUnit.SECONDS));
                                        }
                                        try {
                                            return method.invoke(store, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var engine = engine(gated, graphs)) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(6, TimeUnit.SECONDS);
                try {
                    assertTrue(entered.await(6, TimeUnit.SECONDS));
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                    assertFalse(handle.snapshot().orElseThrow().state().terminal());
                    assertEquals(
                            17,
                            handle.taskStateSnapshots()
                                    .get("business")
                                    .data()
                                    .require("reserved", Integer.class));
                    assertFalse(store.load(handle.id()).orElseThrow().state().terminal());
                } finally {
                    release.countDown();
                }
                assertTrue(handle.await().isSucceed());
                assertEquals(1, creates.get());
                assertEquals(1, finalizations.get());
                assertEquals(
                        new TaskStateSnapshot(2, Values.of("spent", 5)),
                        handle.taskStateSnapshots().get("business"));
                assertEquals(
                        handle.taskStateSnapshots().get("business"),
                        engine.terminalTaskState(handle.id(), 1)
                                .read("business")
                                .toCompletableFuture()
                                .get(6, TimeUnit.SECONDS));
                var events = handle.events().events();
                assertEquals(
                        events.get(events.size() - 1).sequence(),
                        handle.identitySnapshot().orElseThrow().lastSequence());
                var outbox = store.pendingEvents(handle.id(), 0, 128);
                assertEquals(
                        events.get(events.size() - 1).sequence(),
                        outbox.get(outbox.size() - 1).sequence());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"new-key", "oversized", "null", "throw", "duplicate-key"})
    void invalidFinalizationCannotCommitOrPublishTerminalSuccess(String mode) throws Exception {
        var graphs = new GraphRegistry();
        var creates = new AtomicInteger();
        var task =
                binding(
                        creates,
                        (view, state) ->
                                switch (mode) {
                                    case "new-key" -> Map.of("unknown", Values.empty());
                                    case "oversized" ->
                                            Map.of(
                                                    "business",
                                                    Values.of("private", "z".repeat(1_048_577)));
                                    case "null" -> null;
                                    case "throw" ->
                                            throw new IllegalArgumentException(
                                                    "private_finalization_failure");
                                    default -> Map.of("business", Values.of("spent", 5));
                                });
        try (var store = store();
                var engine = engine(store, graphs)) {
            var handle =
                    engine.submitDurable(job(graphs, task, mode.equals("duplicate-key")))
                            .toCompletableFuture()
                            .get(6, TimeUnit.SECONDS);
            var rejected =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(6, TimeUnit.SECONDS));
            var failure = assertInstanceOf(DurabilityException.class, rejected.getCause());
            assertEquals(DurabilityException.Reason.INVALID_CHECKPOINT, failure.reason());
            assertNull(failure.getCause());
            assertFalse(failure.toString().contains("private_finalization"));
            assertFalse(store.load(handle.id()).orElseThrow().state().terminal());
            assertEquals(
                    17,
                    handle.taskStateSnapshots()
                            .get("business")
                            .data()
                            .require("reserved", Integer.class));
            assertEquals(1, creates.get());
        }
    }
}
