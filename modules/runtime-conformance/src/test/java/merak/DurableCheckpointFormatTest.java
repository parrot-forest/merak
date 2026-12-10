package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(60)
class DurableCheckpointFormatTest {
    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static Stream<Arguments> cases() {
        return Stream.of("fanout", "loop")
                .flatMap(mode -> Stream.of(false, true).map(active -> Arguments.of(mode, active)));
    }

    private static JdbcRunStore store() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return new JdbcRunStore(source);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!handle.snapshot().orElseThrow().state().terminal()) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    fail("Run ended before its saved wait");
                    return null;
                });
    }

    @SuppressWarnings("unchecked")
    private static Values object(Object value) {
        return Values.copyOf((Map<String, Object>) value);
    }

    private static Values ownerOne(Values document) {
        var envelope = new LinkedHashMap<>(document.asMap());
        var owner = new LinkedHashMap<>(object(envelope.get("owner")).asMap());
        owner.put("formatVersion", 1);
        owner.remove("scopeHistory");
        owner.remove("effectHistory");
        owner.remove("evolution");
        var scopes = new ArrayList<Object>();
        for (var raw : (List<?>) owner.get("scopes")) {
            var row = new LinkedHashMap<>(object(raw).asMap());
            var coordinator = new LinkedHashMap<>(object(row.get("coordinator")).asMap());
            coordinator.put("formatVersion", 1);
            coordinator.remove("topology");
            coordinator.remove("branchSelections");
            coordinator.remove("held");
            coordinator.remove("claimedHolds");
            coordinator.remove("stopping");
            row.put("coordinator", coordinator);
            scopes.add(row);
        }
        owner.put("scopes", scopes);
        envelope.put("owner", owner);
        return Values.copyOf(envelope);
    }

    @ParameterizedTest
    @MethodSource("cases")
    void currentScopesRoundTripAndOldCoordinatorFormatIsRejectedBeforeClaim(
            String mode, boolean active) throws Exception {
        var sourceCalls = new AtomicInteger();
        var childCalls = new AtomicInteger();
        var finishCalls = new AtomicInteger();
        var childRef = new TaskReference("legacy.static.child", "1");
        var sourceRef = new TaskReference("legacy.static.source", "1");
        var finishRef = new TaskReference("legacy.static.finish", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(childRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    childCalls.incrementAndGet();
                                                    int ordinal =
                                                            context.parameters()
                                                                    .require("n", Integer.class);
                                                    if (mode.equals("loop"))
                                                        (ordinal == 0
                                                                        ? LoopStep.next(
                                                                                Values.of("n", 1))
                                                                        : LoopStep.finish(
                                                                                Values.of("n", 2),
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                    else context.setResult("value", ordinal);
                                                    if (active && ordinal == 1)
                                                        context.requestEventWait(
                                                                new WaitRequest(
                                                                        "legacy.child",
                                                                        Values.empty(),
                                                                        ConfigurationSchema
                                                                                .anyObject(),
                                                                        Duration.ofSeconds(60),
                                                                        1024));
                                                })
                        .registerVersion(
                                pure(sourceRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    sourceCalls.incrementAndGet();
                                                    if (mode.equals("loop"))
                                                        context.requestLoop(
                                                                new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        java.util.Optional
                                                                                .empty()));
                                                    else
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "one",
                                                                                        Values.of(
                                                                                                "n",
                                                                                                0)),
                                                                                new FanOutItem(
                                                                                        "two",
                                                                                        Values.of(
                                                                                                "n",
                                                                                                1)))));
                                                })
                        .registerVersion(
                                pure(finishRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    finishCalls.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "legacy.finish",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(60),
                                                                    1024));
                                                });
        var body =
                ActorAgentGraph.builder()
                        .node("body", List.of(), tasks.bind(childRef, Values.empty()))
                        .build();
        var builder = ActorAgentGraph.builder();
        if (mode.equals("loop"))
            builder.loopNode(
                    "source",
                    List.of(),
                    new LoopDefinition("rounds", body, LoopLimits.defaults()),
                    tasks.bind(sourceRef, Values.empty()));
        else
            builder.fanOutNode(
                    "source",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            body,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(sourceRef, Values.empty()));
        builder.node("finish", List.of("source"), tasks.bind(finishRef, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("legacy.static", "1", "handlers.1", builder.build(), null).graph();
        var config = merak.RuntimeTestConfiguration.builder().workerThreads(1).build();
        StoredRun saved;
        WaitSnapshot original;
        Set<String> paths;
        try (var store = store();
                var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var handle =
                    engine.submitDurable(
                                    MerakJob.of("legacy.static", graph)
                                            .withTimeout(Duration.ofSeconds(70)))
                            .toCompletableFuture()
                            .get(8, TimeUnit.SECONDS);
            original = waiting(handle);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(8),
                    () -> {
                        while (handle.nodeSnapshots().values().stream()
                                        .filter(
                                                node ->
                                                        node.identity().nodeId().equals("body")
                                                                && node.state()
                                                                        == NodeState.SUCCEEDED)
                                        .count()
                                != (active ? 1 : 2)) Thread.sleep(1);
                    });
            assertEquals(2, childCalls.get());
            paths = Set.copyOf(handle.topologySnapshots().keySet());
            assertEquals(3, paths.size());
            engine.suspend(handle.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
            saved = store.load(handle.id()).orElseThrow();
        }
        try (var rejectedStore = store()) {
            rejectedStore.initialize();
            var legacy =
                    new StoredRun(
                            saved.runId(),
                            0,
                            1,
                            saved.graph(),
                            saved.codec(),
                            saved.createdAt(),
                            saved.deadline(),
                            saved.state(),
                            true,
                            ownerOne(saved.checkpoint()));
            assertTrue(rejectedStore.create(legacy));
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .durability(DurabilityOptions.using(rejectedStore, graphs))
                                    .build())) {
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        engine.resume(saved.runId())
                                                .toCompletableFuture()
                                                .get(8, TimeUnit.SECONDS));
                assertEquals(
                        DurabilityException.Reason.INVALID_CHECKPOINT,
                        assertInstanceOf(DurabilityException.class, failure.getCause()).reason());
                assertEquals(legacy, rejectedStore.load(saved.runId()).orElseThrow());
                assertEquals(0, engine.activeJobCount());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
                assertEquals(1, sourceCalls.get());
                assertEquals(2, childCalls.get());
                assertEquals(active ? 0 : 1, finishCalls.get());
            }
        }
        try (var store = store()) {
            store.initialize();
            assertTrue(
                    store.create(
                            new StoredRun(
                                    saved.runId(),
                                    0,
                                    1,
                                    saved.graph(),
                                    saved.codec(),
                                    saved.createdAt(),
                                    saved.deadline(),
                                    saved.state(),
                                    true,
                                    saved.checkpoint())));
            Map<String, ScopeTopologySnapshot> upgraded = null;
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle =
                            engine.resume(saved.runId())
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    var topologies = handle.topologySnapshots();
                    assertEquals(
                            paths,
                            topologies.keySet(),
                            "Current format must preserve every materialized scope");
                    if (upgraded == null) upgraded = topologies;
                    else
                        for (var entry : upgraded.entrySet()) {
                            var current = topologies.get(entry.getKey());
                            assertEquals(entry.getValue().revision(), current.revision());
                            assertEquals(entry.getValue().iteration(), current.iteration());
                            entry.getValue()
                                    .active()
                                    .forEach(
                                            (id, node) -> {
                                                var next = current.active().get(id);
                                                assertEquals(node.instanceId(), next.instanceId());
                                                assertEquals(
                                                        node.declarationIndex(),
                                                        next.declarationIndex());
                                                assertEquals(
                                                        node.node().identity(),
                                                        next.node().identity());
                                            });
                        }
                    assertEquals(1, sourceCalls.get());
                    assertEquals(2, childCalls.get());
                    assertEquals(active ? 0 : 1, finishCalls.get());
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            handle.signal(original.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .status());
                    assertTrue(handle.graphEvolutionUsage().isEmpty());
                    if (turn == 0)
                        engine.suspend(saved.runId())
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        if (active) {
                            var finalWait = waiting(handle);
                            assertEquals("legacy.finish", finalWait.request().key());
                            assertEquals(
                                    EventReceipt.Status.ACCEPTED,
                                    handle.signal(
                                                    finalWait.event(
                                                            UUID.randomUUID(), Values.empty()))
                                            .toCompletableFuture()
                                            .get(8, TimeUnit.SECONDS)
                                            .status());
                        }
                        var result =
                                handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed());
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(1, sourceCalls.get());
                        assertEquals(2, childCalls.get());
                        assertEquals(1, finishCalls.get());
                        assertEquals(
                                RunState.SUCCEEDED,
                                store.load(saved.runId()).orElseThrow().state());
                    }
                }
        }
    }
}
