package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TopologyIdentityConsumerTest {
    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(7),
                () -> {
                    while (!completion.isDone()) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    fail("Run ended before waiting");
                    return null;
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void installedJarKeepsInitialTopologyIdentityAcrossRepeatedPublicTakeovers(boolean capable)
            throws Exception {
        assertTrue(
                ScopeTopologySnapshot.class
                        .getResource("ScopeTopologySnapshot.class")
                        .toString()
                        .startsWith("jar:"));
        var calls = new AtomicInteger();
        var reference = new TaskReference("jar.topology.wait", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "jar.topology",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(25),
                                                                    1024));
                                                });
        var builder = ActorAgentGraph.builder();
        var binding = tasks.bind(reference, Values.empty());
        if (capable)
            builder.evolvingNode(
                    "wait",
                    List.of(),
                    GraphEvolutionPolicy.builder(tasks, "handlers.1").allowTask(reference).build(),
                    binding);
        else builder.node("wait", List.of(), binding);
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("jar.topology", "1", "handlers.1", builder.build(), null).graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = MerakConfigurator.builder().workerThreads(1).build();
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            ScopeTopologySnapshot original;
            WaitSnapshot saved;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("jar.topology", graph)
                                                .withTimeout(Duration.ofSeconds(28)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                saved = waiting(handle);
                original = handle.topologySnapshots().get("/");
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
                    var topology = handle.topologySnapshots().get("/");
                    assertEquals(0, topology.revision());
                    assertTrue(topology.retired().isEmpty());
                    var before = original.active().get("wait");
                    var after = topology.active().get("wait");
                    assertEquals(before.instanceId(), after.instanceId());
                    assertEquals(before.declarationIndex(), after.declarationIndex());
                    assertEquals(before.node().identity(), after.node().identity());
                    assertEquals(NodeState.WAITING_EVENT, before.node().state());
                    assertEquals(1, calls.get());
                    assertEquals(saved.waitId(), wait.waitId());
                    assertEquals(turn + 2, wait.attempt().ownerEpoch());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            handle.signal(saved.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                                    .status());
                    if (turn == 0)
                        engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(7, TimeUnit.SECONDS)
                                        .status());
                        var result =
                                handle.completion().toCompletableFuture().get(7, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed());
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                    }
                }
        }
    }

    private static Stream<Arguments> fixedCases() {
        return Stream.of("fanout", "loop")
                .flatMap(mode -> Stream.of(false, true).map(legacy -> Arguments.of(mode, legacy)));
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
            row.put("coordinator", coordinator);
            scopes.add(row);
        }
        owner.put("scopes", scopes);
        envelope.put("owner", owner);
        return Values.copyOf(envelope);
    }

    @ParameterizedTest
    @MethodSource("fixedCases")
    void installedJarPreservesCurrentTopologiesAndRejectsHistoricalFormats(
            String mode, boolean legacy) throws Exception {
        assertTrue(
                ScopeTopologySnapshot.class
                        .getResource("ScopeTopologySnapshot.class")
                        .toString()
                        .startsWith("jar:"));
        var calls = new AtomicInteger();
        var bodyRef = new TaskReference("jar.topology.body", "1");
        var sourceRef = new TaskReference("jar.topology.source", "1");
        var waitRef = new TaskReference("jar.topology.finish", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(bodyRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    if (mode.equals("loop")) {
                                                        int next =
                                                                context.parameters()
                                                                                .require(
                                                                                        "n",
                                                                                        Integer
                                                                                                .class)
                                                                        + 1;
                                                        (next == 2
                                                                        ? LoopStep.finish(
                                                                                Values.of(
                                                                                        "n", next),
                                                                                Values.empty())
                                                                        : LoopStep.next(
                                                                                Values.of(
                                                                                        "n", next)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                    }
                                                })
                        .registerVersion(
                                pure(sourceRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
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
                                                                                        Values
                                                                                                .empty()),
                                                                                new FanOutItem(
                                                                                        "two",
                                                                                        Values
                                                                                                .empty()))));
                                                })
                        .registerVersion(
                                pure(waitRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context ->
                                                        context.requestEventWait(
                                                                new WaitRequest(
                                                                        "jar.topology.finish",
                                                                        Values.empty(),
                                                                        ConfigurationSchema
                                                                                .anyObject(),
                                                                        Duration.ofSeconds(25),
                                                                        1024)));
        var body =
                ActorAgentGraph.builder()
                        .node("body", List.of(), tasks.bind(bodyRef, Values.empty()))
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
        builder.node("wait", List.of("source"), tasks.bind(waitRef, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("jar.topology.fixed", "1", "handlers.1", builder.build(), null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = MerakConfigurator.builder().workerThreads(1).build();
        try (var store = new JdbcRunStore(data)) {
            UUID id;
            Map<String, ScopeTopologySnapshot> original;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("jar.topology.fixed", graph)
                                                .withTimeout(Duration.ofSeconds(28)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                waiting(handle);
                original = handle.topologySnapshots();
                assertEquals(3, original.size());
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            if (legacy) {
                var saved = store.load(id).orElseThrow();
                var next =
                        new StoredRun(
                                id,
                                saved.revision() + 1,
                                saved.ownerEpoch(),
                                saved.graph(),
                                saved.codec(),
                                saved.createdAt(),
                                saved.deadline(),
                                saved.state(),
                                true,
                                ownerOne(saved.checkpoint()));
                assertEquals(
                        RunStore.WriteResult.APPLIED,
                        store.commit(new StoreCommit(saved.revision(), next, List.of(), Set.of())));
            }
            var savedBeforeRecovery = store.load(id).orElseThrow();
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    if (legacy) {
                        var failure =
                                assertThrows(
                                        java.util.concurrent.ExecutionException.class,
                                        () ->
                                                engine.resume(id)
                                                        .toCompletableFuture()
                                                        .get(7, TimeUnit.SECONDS));
                        assertEquals(
                                DurabilityException.Reason.INVALID_CHECKPOINT,
                                assertInstanceOf(DurabilityException.class, failure.getCause())
                                        .reason());
                        assertEquals(savedBeforeRecovery, store.load(id).orElseThrow());
                        assertEquals(2, calls.get());
                        assertEquals(0, engine.activeJobCount());
                        assertEquals(0, engine.resourceStatistics().admittedNodes());
                        return;
                    }
                    var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    var restored = handle.topologySnapshots();
                    assertEquals(original.keySet(), restored.keySet());
                    assertEquals(2, calls.get());
                    assertTrue(handle.graphEvolutionUsage().isEmpty());
                    original.forEach(
                            (path, scope) -> {
                                var current = restored.get(path);
                                assertEquals(scope.revision(), current.revision());
                                assertEquals(scope.iteration(), current.iteration());
                                scope.active()
                                        .forEach(
                                                (nodeId, node) -> {
                                                    var next = current.active().get(nodeId);
                                                    assertEquals(
                                                            node.instanceId(), next.instanceId());
                                                    assertEquals(
                                                            node.declarationIndex(),
                                                            next.declarationIndex());
                                                    assertEquals(
                                                            node.node().identity(),
                                                            next.node().identity());
                                                    assertEquals(
                                                            node.node().state(),
                                                            next.node().state());
                                                });
                            });
                    original = restored;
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
                        assertEquals(RunState.SUCCEEDED, store.load(id).orElseThrow().state());
                    }
                }
        }
    }
}
