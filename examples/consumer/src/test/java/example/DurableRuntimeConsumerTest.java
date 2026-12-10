package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import java.time.Duration;
import java.time.Instant;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class DurableRuntimeConsumerTest {
    @org.junit.jupiter.api.io.TempDir Path files;

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void installedJarExecutesGeneratedDurablePlansAndFinalizesTheirStateAcrossTwoTakeovers(
            GraphEvolutionMode mode) throws Exception {
        assertTrue(
                GraphEvolutionRequest.class
                        .getResource("GraphEvolutionRequest.class")
                        .toString()
                        .startsWith("jar:"));
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var calls = new AtomicInteger();
        var plans = new AtomicInteger();
        var finalizers = new AtomicInteger();
        var leaf = new TaskReference("jar.generated", "1");
        var planner = new TaskReference("jar.planner", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new FinalizingTaskFactory() {
                                    @Override
                                    public Task apply(Values configuration) {
                                        return (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    return context.state()
                                                            .compareAndSet(
                                                                    "generated.usage",
                                                                    0,
                                                                    Values.of("reserved", 5))
                                                            .thenApply(
                                                                    saved -> {
                                                                        assertTrue(saved.applied());
                                                                        return TaskOutcome.waiting(
                                                                                Values.empty(),
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42),
                                                                                new WaitRequest(
                                                                                        "generated.continue",
                                                                                        Values
                                                                                                .empty(),
                                                                                        ConfigurationSchema
                                                                                                .anyObject(),
                                                                                        Duration
                                                                                                .ofSeconds(
                                                                                                        20),
                                                                                        1024));
                                                                    });
                                                };
                                    }

                                    @Override
                                    public Map<String, Values> finalizeCheckpoint(
                                            Values configuration,
                                            TaskCheckpointView checkpoint,
                                            RunState terminal) {
                                        finalizers.incrementAndGet();
                                        return Map.of("generated.usage", Values.of("reserved", 0));
                                    }
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
                                        : List.of(),
                                "tasks",
                                List.of(Map.of("type", leaf.type(), "version", leaf.version()))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "jar.plan", 0, GraphPatch.builder().replaceNode(node).build())
                        : new GraphEvolutionRequest(
                                "jar.plan",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        tasks.registerVersion(
                new TaskDescriptor(
                        planner,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        context -> {
                            plans.incrementAndGet();
                            context.requestGraphEvolution(proposal);
                        });
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node("future", List.of("planner"), tasks.bind(planner, Values.empty()));
        var graphs = new GraphRegistry();
        var job =
                MerakJob.of(
                                "jar.generated",
                                graphs.publish(
                                                "generated",
                                                "1",
                                                "handlers.1",
                                                builder.build(),
                                                null)
                                        .graph())
                        .withTimeout(Duration.ofSeconds(25));
        var config = MerakConfigurator.builder().workerThreads(1).queueCapacity(32).build();
        UUID id;
        WaitSnapshot original;
        try (var store = new JdbcRunStore(data)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(job).toCompletableFuture().get(7, TimeUnit.SECONDS);
                id = handle.id();
                original = waiting(handle);
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(1, calls.get());
                    assertEquals(1, plans.get());
                    assertEquals(1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                    if (turn == 0)
                        engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(7, TimeUnit.SECONDS)
                                        .status());
                        assertTrue(
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(7, TimeUnit.SECONDS)
                                        .isSucceed());
                        assertEquals(1, finalizers.get());
                        assertEquals(
                                new TaskStateSnapshot(2, Values.of("reserved", 0)),
                                handle.taskStateSnapshots().get("generated.usage"));
                        var terminal = store.load(id).orElseThrow();
                        assertEquals(3, terminal.ownerEpoch());
                        assertEquals(job.graphReference().orElseThrow(), terminal.graph());
                        assertTrue(
                                store.prepareArchive(id, terminal.revision(), terminal.ownerEpoch())
                                        .isEmpty());
                        acknowledgeAll(store, id);
                        var archive =
                                store.prepareArchive(id, terminal.revision(), terminal.ownerEpoch())
                                        .orElseThrow();
                        var file = files.resolve("generated-" + mode + ".zip");
                        Files.write(file, archive.encoded(), StandardOpenOption.CREATE_NEW);
                        var saved =
                                RunArchive.read(
                                        Files.readAllBytes(file),
                                        archive.receipt().archiveSha256(),
                                        StoreLimits.defaults().maxCheckpointBytes());
                        assertEquals(terminal, saved.run());
                        assertEquals(archive.receipt(), saved.receipt());
                        RunRetirement step;
                        int pages = 0;
                        do {
                            step = store.retire(saved.receipt(), Instant.now().plusSeconds(1), 3);
                            assertTrue(step.removedEntries() <= 3);
                            assertTrue(++pages < 512);
                        } while (step.status() == RunRetirement.Status.IN_PROGRESS);
                        assertEquals(RunRetirement.Status.PURGED, step.status());
                        assertTrue(store.isRetired(id));
                        assertTrue(store.load(id).isEmpty());
                        var initial =
                                new StoredRun(
                                        id,
                                        0,
                                        1,
                                        terminal.graph(),
                                        terminal.codec(),
                                        terminal.createdAt(),
                                        terminal.deadline(),
                                        RunState.RUNNING,
                                        false,
                                        terminal.checkpoint());
                        assertFalse(store.create(initial));
                        assertEquals(
                                RunStore.WriteResult.CONFLICT,
                                store.commit(StoreCommit.initial(initial, List.of(), Set.of())));
                        var failure =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                engine.resume(id)
                                                        .toCompletableFuture()
                                                        .get(7, TimeUnit.SECONDS));
                        assertEquals(
                                DurabilityException.Reason.MISSING_RUN,
                                assertInstanceOf(DurabilityException.class, failure.getCause())
                                        .reason());
                        assertEquals(
                                terminal,
                                RunArchive.read(
                                                Files.readAllBytes(file),
                                                saved.receipt().archiveSha256(),
                                                StoreLimits.defaults().maxCheckpointBytes())
                                        .run());
                        assertEquals(1, calls.get());
                        assertEquals(1, plans.get());
                        assertEquals(1, finalizers.get());
                    }
                }
        }
    }

    @Test
    void installedJarSettlementOutlivesItsAttemptAndAutomaticallyTransfersToTerminalStore()
            throws Exception {
        assertTrue(
                TaskStateAccess.class
                        .getResource("TaskStateAccess.class")
                        .toString()
                        .startsWith("jar:"));
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var settlement =
                new java.util.concurrent.atomic.AtomicReference<TaskStateAccess.Settlement>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("reserve", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var task =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    settlement.set(context.state().settlement());
                                                    return context.state()
                                                            .compareAndSet(
                                                                    "usage.v1",
                                                                    0,
                                                                    Values.of("reserved", 17L))
                                                            .thenApply(
                                                                    saved ->
                                                                            TaskOutcome.waiting(
                                                                                    Values.empty(),
                                                                                    Values.empty(),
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
                                                })
                        .bind(descriptor.reference(), Values.empty());
        var graph =
                graphs.publish(
                                "settlement",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder().node("reserve", List.of(), task).build(),
                                null)
                        .graph();
        try (var store = new JdbcRunStore(source);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder()
                                        .workerThreads(1)
                                        .queueCapacity(32)
                                        .build()
                                        .toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(
                                    MerakJob.of("settlement", graph)
                                            .withTimeout(Duration.ofSeconds(20)))
                            .toCompletableFuture()
                            .get();
            waiting(handle);
            var channel = settlement.get();
            assertTrue(channel.isSettlementOnly());
            assertFalse(channel.isTerminalReconciliation());
            assertTrue(
                    channel.compareAndSet("usage.v1", 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .applied());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(channel.isTerminalReconciliation());
            assertTrue(
                    channel.compareAndSet("usage.v1", 2, Values.of("spent", 8L))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .applied());
            assertEquals(
                    new TaskStateSnapshot(3, Values.of("spent", 8L)),
                    channel.read("usage.v1").toCompletableFuture().get());
            assertEquals(2, handle.taskStateSnapshots().get("usage.v1").revision());
            channel.close();
        }
    }

    @Test
    void installedJarReconcilesTerminalBusinessStateWithoutRestartingExecution() throws Exception {
        assertTrue(
                StateReconciliation.class
                        .getResource("StateReconciliation.class")
                        .toString()
                        .startsWith("jar:"));
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("reserve", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var task =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    calls.incrementAndGet();
                                                    return context.state()
                                                            .compareAndSet(
                                                                    "usage.v1",
                                                                    0,
                                                                    Values.of("reserved", 17L))
                                                            .thenApply(
                                                                    updated ->
                                                                            TaskOutcome.result(
                                                                                    Values.of(
                                                                                            "answer",
                                                                                            42)));
                                                })
                        .bind(descriptor.reference(), Values.empty());
        var graph =
                graphs.publish(
                                "terminal",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder().node("reserve", List.of(), task).build(),
                                null)
                        .graph();
        var config = MerakConfigurator.builder().workerThreads(1).queueCapacity(32).build();
        UUID id;
        RunArchiveReceipt oldReceipt;
        try (var store = new JdbcRunStore(data)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(MerakJob.of("terminal", graph))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                id = handle.id();
                acknowledgeAll(store, id);
                var before = store.load(id).orElseThrow();
                oldReceipt =
                        store.prepareArchive(id, before.revision(), before.ownerEpoch())
                                .orElseThrow()
                                .receipt();
                var terminal = engine.terminalTaskState(id, 1);
                assertTrue(terminal.isTerminalReconciliation());
                assertTrue(
                        terminal.compareAndSet("usage.v1", 1, Values.of("spent", 5L))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .applied());
                assertEquals(1, handle.taskStateSnapshots().get("usage.v1").revision());
                assertFalse(
                        terminal.compareAndSet("usage.v1", 1, Values.empty())
                                .toCompletableFuture()
                                .get()
                                .applied());
                assertEquals(1, calls.get());
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, new GraphRegistry()))
                                    .build())) {
                assertEquals(
                        new TaskStateSnapshot(2, Values.of("spent", 5L)),
                        engine.terminalTaskState(id, 1)
                                .read("usage.v1")
                                .toCompletableFuture()
                                .get());
                assertEquals(1, calls.get());
            }
            acknowledgeAll(store, id);
            assertEquals(
                    RunRetirement.Status.CONFLICT,
                    store.retire(oldReceipt, Instant.now(), 1).status());
            var finalRun = store.load(id).orElseThrow();
            var archive =
                    store.prepareArchive(id, finalRun.revision(), finalRun.ownerEpoch())
                            .orElseThrow();
            var path = files.resolve("terminal.zip");
            Files.write(path, archive.encoded(), StandardOpenOption.CREATE_NEW);
            var saved =
                    RunArchive.read(
                            Files.readAllBytes(path),
                            archive.receipt().archiveSha256(),
                            StoreLimits.defaults().maxCheckpointBytes());
            assertEquals(finalRun, saved.run());
            RunRetirement step;
            do {
                step = store.retire(saved.receipt(), Instant.now(), 2);
                assertTrue(step.removedEntries() <= 2);
            } while (step.status() == RunRetirement.Status.IN_PROGRESS);
            assertEquals(RunRetirement.Status.PURGED, step.status());
            assertTrue(store.load(id).isEmpty());
            assertTrue(store.isRetired(id));
            assertTrue(store.scanRuns(Optional.empty(), 128).isEmpty());
            var compacted = graphs.copyRetaining(List.of());
            assertTrue(compacted.versions().isEmpty());
            assertEquals(1, graphs.versions().size());
            assertEquals(1, calls.get());
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, compacted))
                                    .build())) {
                var error =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(id)
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.MISSING_RUN,
                        assertInstanceOf(DurabilityException.class, error.getCause()).reason());
                assertEquals(1, calls.get());
            }
        }
    }

    private static void acknowledgeAll(RunStore store, UUID id) {
        for (; ; ) {
            var events = store.pendingEvents(id, 0, 128);
            if (events.isEmpty()) return;
            for (var event : events)
                assertTrue(
                        store.acknowledge(
                                id, store.load(id).orElseThrow().ownerEpoch(), event.eventId()));
        }
    }

    @Test
    void installedJarOldHandleCannotControlAResumedOwnerInTheSameEngine() throws Exception {
        assertTrue(JobHandle.class.getResource("JobHandle.class").toString().startsWith("jar:"));
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("approval", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var task =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "approve",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(20),
                                                            1024));
                                        })
                        .bind(descriptor.reference(), Values.empty());
        var graph =
                graphs.publish(
                                "handles",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder().node("wait", List.of(), task).build(),
                                null)
                        .graph();
        try (var store = new JdbcRunStore(data);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder()
                                        .workerThreads(1)
                                        .queueCapacity(32)
                                        .build()
                                        .toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var old =
                    engine.submitDurable(MerakJob.of("approval", graph))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            var previous = waiting(old);
            engine.suspend(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var current = engine.resume(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var wait = waiting(current);
            assertFalse(old.cancel());
            assertEquals(2, wait.attempt().ownerEpoch());
            assertEquals(previous.waitId(), wait.waitId());
            assertEquals(1, calls.get());
            assertEquals(
                    EventReceipt.Status.WRONG_IDENTITY,
                    old.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertEquals(
                    EventReceipt.Status.TERMINAL,
                    old.signal(previous.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            var event = wait.event(UUID.randomUUID(), Values.of("answer", 42));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    current.signal(event).toCompletableFuture().get(7, TimeUnit.SECONDS).status());
            assertTrue(current.await().isSucceed());
            assertEquals(
                    EventReceipt.Status.DUPLICATE,
                    current.signal(event).toCompletableFuture().get(7, TimeUnit.SECONDS).status());
            assertFalse(current.cancel());
            assertEquals(RunState.SUCCEEDED, store.load(old.id()).orElseThrow().state());
        }
    }

    @Test
    void installedJarUsesSamePublicEngineAcrossSuspendResumeAndCommittedEventReceipt()
            throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var calls = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("approval", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var task =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "approve",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(20),
                                                            1024));
                                        })
                        .bind(descriptor.reference(), Values.empty());
        var graph =
                graphs.publish(
                                "consumer",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder().node("wait", List.of(), task).build(),
                                null)
                        .graph();
        var config = MerakConfigurator.builder().workerThreads(2).queueCapacity(32).build();
        UUID id;
        WaitSnapshot saved;
        try (var store = new JdbcRunStore(data)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("approval", graph)
                                                .withTimeout(Duration.ofSeconds(20)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                saved = waiting(handle);
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                assertTrue(store.load(id).orElseThrow().suspended());
                assertEquals(RunState.WAITING, handle.snapshot().orElseThrow().state());
            }
            var beforeMissingGraph = store.load(id).orElseThrow();
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, new GraphRegistry()))
                                    .build())) {
                var error =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        engine.resume(id)
                                                .toCompletableFuture()
                                                .get(7, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.INVALID_CHECKPOINT,
                        assertInstanceOf(DurabilityException.class, error.getCause()).reason());
                assertEquals(beforeMissingGraph, store.load(id).orElseThrow());
                assertEquals(1, calls.get());
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(handle);
                assertEquals(saved.waitId(), wait.waitId());
                assertEquals(saved.attempt().id(), wait.attempt().id());
                assertEquals(2, wait.attempt().ownerEpoch());
                assertEquals(1, calls.get());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        handle.signal(saved.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get()
                                .status());
                var event = UUID.randomUUID();
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(event, Values.of("approved", true)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertTrue(store.hasReceived(id, event));
                assertTrue(handle.await().isSucceed());
                assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                assertFalse(store.pendingEvents(id, 0, 128).isEmpty());
            }
            assertTrue(store.load(id).isPresent());
        }
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (true) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.get();
                        Thread.sleep(1);
                    }
                });
    }

    @Test
    void installedJarTaskStateUsesOwnerCasAndSurvivesPublicPause() throws Exception {
        assertTrue(
                TaskStateAccess.class
                        .getResource("TaskStateAccess.class")
                        .toString()
                        .startsWith("jar:"));
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var graphs = new GraphRegistry();
        var registry = new TaskRegistry();
        var reserve = new TaskReference("reserve", "1");
        var settle = new TaskReference("settle", "1");
        registry.registerVersion(
                new TaskDescriptor(
                        reserve,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        (AsyncTask)
                                context ->
                                        context.state()
                                                .compareAndSet(
                                                        "session.v1", 0, Values.of("tokens", 17L))
                                                .thenApply(
                                                        update -> {
                                                            assertTrue(update.applied());
                                                            return TaskOutcome.waiting(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    new WaitRequest(
                                                                            "continue",
                                                                            Values.empty(),
                                                                            ConfigurationSchema
                                                                                    .anyObject(),
                                                                            Duration.ofSeconds(15),
                                                                            1024));
                                                        }));
        registry.registerVersion(
                new TaskDescriptor(
                        settle,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored ->
                        (AsyncTask)
                                context ->
                                        context.state()
                                                .read("session.v1")
                                                .thenCompose(
                                                        before -> {
                                                            assertEquals(
                                                                    new TaskStateSnapshot(
                                                                            1,
                                                                            Values.of(
                                                                                    "tokens", 17L)),
                                                                    before);
                                                            return context.state()
                                                                    .compareAndSet(
                                                                            "session.v1",
                                                                            before.revision(),
                                                                            Values.of(
                                                                                    "tokens", 5L));
                                                        })
                                                .thenApply(
                                                        update ->
                                                                TaskOutcome.result(
                                                                        update.current().data())));
        var graph =
                graphs.publish(
                                "session",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "reserve",
                                                List.of(),
                                                registry.bind(reserve, Values.empty()))
                                        .node(
                                                "settle",
                                                List.of("reserve"),
                                                registry.bind(settle, Values.empty()))
                                        .build(),
                                null)
                        .graph();
        var config = MerakConfigurator.builder().workerThreads(1).queueCapacity(32).build();
        UUID id;
        try (var store = new JdbcRunStore(data)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("session", graph)
                                                .withTimeout(Duration.ofSeconds(20)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                waiting(handle);
                id = handle.id();
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                assertEquals(1, handle.taskStateSnapshots().get("session.v1").revision());
                var wait = waiting(handle);
                assertEquals(
                        EventReceipt.Status.ACCEPTED,
                        handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                assertEquals(5L, handle.await().result().get("tokens", Long.class).get());
                assertEquals(2, handle.taskStateSnapshots().get("session.v1").revision());
            }
        }
    }
}
