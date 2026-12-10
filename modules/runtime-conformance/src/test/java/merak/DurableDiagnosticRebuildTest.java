package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;

/** 诊断是可重建投影；恢复仍使用原owner/状态/等待，诊断对象不进checkpoint。 */
@Timeout(25)
class DurableDiagnosticRebuildTest {
    private static TaskBinding task(String name, Supplier<? extends Task> factory) {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference(name, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        return new TaskRegistry()
                .registerVersion(descriptor, ignored -> factory.get())
                .bind(descriptor.reference(), Values.empty());
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static JdbcRunStore store() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(source);
    }

    @Test
    void resumedTaskReacquiresProjectionFromConfirmedStateAndOldSourceCannotOverwriteIt()
            throws Exception {
        var graphs = new GraphRegistry();
        var sources = new CopyOnWriteArrayList<TaskDiagnostic>();
        var exits = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                task(
                                        "wait",
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                context.state()
                                                                        .compareAndSet(
                                                                                "data",
                                                                                0,
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42))
                                                                        .thenCompose(
                                                                                saved ->
                                                                                        context.events()
                                                                                                .acquireDiagnostic(
                                                                                                        "shared",
                                                                                                        new TaskDiagnostic(
                                                                                                                "test",
                                                                                                                saved.current()
                                                                                                                        .data()),
                                                                                                        exits
                                                                                                                ::incrementAndGet))
                                                                        .thenApply(
                                                                                source -> {
                                                                                    sources.add(
                                                                                            source);
                                                                                    return TaskOutcome
                                                                                            .waiting(
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    Values
                                                                                                            .empty(),
                                                                                                    new WaitRequest(
                                                                                                            "continue",
                                                                                                            Values
                                                                                                                    .empty(),
                                                                                                            ConfigurationSchema
                                                                                                                    .anyObject(),
                                                                                                            Duration
                                                                                                                    .ofSeconds(
                                                                                                                            15),
                                                                                                            1024));
                                                                                })))
                        .node(
                                "finish",
                                List.of("wait"),
                                task(
                                        "finish",
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                context.state()
                                                                        .read("data")
                                                                        .thenCompose(
                                                                                saved ->
                                                                                        context.events()
                                                                                                .acquireDiagnostic(
                                                                                                        "shared",
                                                                                                        new TaskDiagnostic(
                                                                                                                "test",
                                                                                                                saved
                                                                                                                        .data()),
                                                                                                        exits
                                                                                                                ::incrementAndGet)
                                                                                                .thenApply(
                                                                                                        source -> {
                                                                                                            sources
                                                                                                                    .add(
                                                                                                                            source);
                                                                                                            source
                                                                                                                    .updateIfNewer(
                                                                                                                            saved
                                                                                                                                    .revision(),
                                                                                                                            saved
                                                                                                                                    .data());
                                                                                                            return TaskOutcome
                                                                                                                    .result(
                                                                                                                            saved
                                                                                                                                    .data());
                                                                                                        }))))
                        .build();
        var job =
                MerakJob.of(
                        "projection",
                        graphs.publish("projection", "1", "handlers.1", graph, null).graph());
        var config = merak.RuntimeTestConfiguration.builder().workerThreads(1).build();
        try (var store = store()) {
            UUID id;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(5, TimeUnit.SECONDS);
                waiting(handle);
                id = handle.id();
                assertEquals(
                        42,
                        handle.taskDiagnostics().get("shared").require("answer", Integer.class));
                engine.suspend(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(() -> exits.get() == 1);
                assertEquals(1, store.load(id).orElseThrow().ownerEpoch());
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertTrue(handle.taskDiagnostics().isEmpty());
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                eventually(() -> exits.get() == 2);
                assertEquals(2, sources.size());
                assertNotSame(sources.get(0), sources.get(1));
                sources.get(0).update(Values.of("answer", 99));
                assertEquals(
                        42,
                        handle.taskDiagnostics().get("shared").require("answer", Integer.class));
                assertEquals(
                        new TaskStateSnapshot(1, Values.of("answer", 42)),
                        handle.taskStateSnapshots().get("data"));
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
            }
        }
    }

    @Test
    void legacyOpaqueDiagnosticRegistrationIsStillRejectedInDurableMode() throws Exception {
        var graphs = new GraphRegistry();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "legacy",
                                List.of(),
                                task(
                                        "legacy",
                                        () ->
                                                context -> {
                                                    context.events()
                                                            .registerDiagnostic(
                                                                    "opaque",
                                                                    new TaskDiagnostic(
                                                                            "test", Values.empty()),
                                                                    () -> {});
                                                }))
                        .build();
        try (var store = store();
                var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(
                                    MerakJob.of(
                                            "legacy",
                                            graphs.publish("legacy", "1", "handlers.1", graph, null)
                                                    .graph()))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
            assertTrue(handle.taskDiagnostics().isEmpty());
        }
    }
}
