package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.lang.reflect.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class CheckpointTaskFactoryTest {
    private static JdbcRunStore store() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(source);
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @Test
    void businessValidationRejectsBeforeClaimAndFactoryCreationThenValidRecoveryUsesOriginalOwner()
            throws Exception {
        var graphs = new GraphRegistry();
        var claims = new AtomicInteger();
        var constructed = new AtomicInteger();
        var initialChecks = new AtomicInteger();
        var reject = new AtomicBoolean();
        var checked = new AtomicReference<TaskCheckpointView>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("checked", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                new CheckpointTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        constructed.incrementAndGet();
                                        return (AsyncTask)
                                                context ->
                                                        context.state()
                                                                .compareAndSet(
                                                                        "business",
                                                                        0,
                                                                        Values.of("answer", 42))
                                                                .thenApply(
                                                                        saved ->
                                                                                TaskOutcome.waiting(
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
                                                                                                1024)));
                                    }

                                    @Override
                                    public void validateCheckpoint(
                                            Values configuration, TaskCheckpointView checkpoint) {
                                        assertTrue(
                                                Thread.currentThread()
                                                        .getName()
                                                        .startsWith("merak-storage-"));
                                        if (!checkpoint.restoring()) {
                                            initialChecks.incrementAndGet();
                                            return;
                                        }
                                        checked.set(checkpoint);
                                        assertEquals(
                                                42,
                                                checkpoint
                                                        .taskStates()
                                                        .get("business")
                                                        .data()
                                                        .require("answer", Integer.class));
                                        assertThrows(
                                                UnsupportedOperationException.class,
                                                () -> checkpoint.nodes().clear());
                                        assertThrows(
                                                UnsupportedOperationException.class,
                                                () -> checkpoint.scopeParameters().clear());
                                        if (reject.get())
                                            throw new IllegalArgumentException(
                                                    "private_business_reject");
                                    }
                                });
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                registry.bind(descriptor.reference(), Values.empty()))
                        .build();
        var job =
                MerakJob.of(
                        "checked",
                        graphs.publish("checked", "1", "handlers.1", graph, null).graph());
        try (var store = store()) {
            RunStore observed =
                    (RunStore)
                            Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("claim"))
                                            claims.incrementAndGet();
                                        try {
                                            return method.invoke(store, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            var config = merak.RuntimeTestConfiguration.builder().workerThreads(1).build();
            UUID id;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(observed, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(() -> !handle.waitSnapshots().isEmpty());
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
            var original = store.load(id).orElseThrow();
            assertEquals(1, constructed.get());
            assertEquals(1, initialChecks.get());
            reject.set(true);
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(observed, graphs))
                                    .build())) {
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(id)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.INVALID_CHECKPOINT,
                        ((DurabilityException) failure.getCause()).reason());
                assertNull(failure.getCause().getCause());
                assertFalse(failure.toString().contains("private_business_reject"));
                assertEquals(0, claims.get());
                assertEquals(original, store.load(id).orElseThrow());
                assertEquals(1, constructed.get());
                assertEquals(1, initialChecks.get());
                assertEquals(id, checked.get().runId());
                assertEquals(original.ownerEpoch(), checked.get().ownerEpoch());
                reject.set(false);
                var handle = engine.resume(id).toCompletableFuture().get(5, TimeUnit.SECONDS);
                eventually(() -> !handle.waitSnapshots().isEmpty());
                var wait = handle.waitSnapshots().values().iterator().next();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .status());
                assertTrue(handle.await().isSucceed());
                assertEquals(1, claims.get());
                assertEquals(1, constructed.get());
                assertEquals(1, initialChecks.get());
            }
        }
    }

    @Test
    void initialValidationRejectsBeforeAnyTaskOrStoredRunIsCreated() throws Exception {
        var graphs = new GraphRegistry();
        var constructed = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("reject", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                new CheckpointTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        constructed.incrementAndGet();
                                        return context -> {};
                                    }

                                    @Override
                                    public void validateCheckpoint(
                                            Values configuration, TaskCheckpointView checkpoint) {
                                        assertFalse(checkpoint.restoring());
                                        throw new IllegalArgumentException("private_input");
                                    }
                                });
        var graph =
                graphs.publish(
                        "reject",
                        "1",
                        "handlers.1",
                        ActorAgentGraph.builder()
                                .node(
                                        "reject",
                                        List.of(),
                                        registry.bind(descriptor.reference(), Values.empty()))
                                .build(),
                        null);
        try (var store = store();
                var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.submitDurable(MerakJob.published("reject", graph))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS));
            var rejected = (DurabilityException) failure.getCause();
            assertEquals(DurabilityException.Reason.PREFLIGHT, rejected.reason());
            assertEquals(0, constructed.get());
            assertTrue(store.load(rejected.runId()).isEmpty());
        }
    }
}
