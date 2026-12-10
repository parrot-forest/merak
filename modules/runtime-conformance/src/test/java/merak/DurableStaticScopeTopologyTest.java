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

@Timeout(40)
class DurableStaticScopeTopologyTest {
    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    static Stream<Arguments> cases() {
        return Stream.of("fanout", "loop")
                .flatMap(
                        mode -> Stream.of(false, true).map(capable -> Arguments.of(mode, capable)));
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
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
    @MethodSource("cases")
    void completedFixedScopesKeepTheirTopologyIdentityWithoutRequiringAnUnusedEvolutionPolicy(
            String mode, boolean capable) throws Exception {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var waits = new AtomicInteger();
        var bodyRef = new TaskReference("static.scope.body", "1");
        var sourceRef = new TaskReference("static.scope.source", "1");
        var waitRef = new TaskReference("static.scope.wait", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(bodyRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    children.incrementAndGet();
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
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42))
                                                                        : LoopStep.next(
                                                                                Values.of(
                                                                                        "n", next)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                    } else context.setResult("answer", 42);
                                                })
                        .registerVersion(
                                pure(sourceRef),
                                (ResumableTaskFactory)
                                        ignored ->
                                                context -> {
                                                    sources.incrementAndGet();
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
                                                context -> {
                                                    waits.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "static.scope.finish",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                });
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
        if (capable)
            builder.evolvingNode(
                    "wait",
                    List.of("source"),
                    GraphEvolutionPolicy.builder(tasks, "handlers.1").allowTask(bodyRef).build(),
                    tasks.bind(waitRef, Values.empty()));
        else builder.node("wait", List.of("source"), tasks.bind(waitRef, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("static.scope", "1", "handlers.1", builder.build(), null).graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = merak.RuntimeTestConfiguration.builder().workerThreads(1).build();
        try (var store = new JdbcRunStore(data)) {
            UUID run;
            Map<String, ScopeTopologySnapshot> original;
            WaitSnapshot saved;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("static.scope", graph)
                                                .withTimeout(Duration.ofSeconds(35)))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                run = handle.id();
                saved = waiting(handle);
                original = handle.topologySnapshots();
                assertEquals(3, original.size());
                assertEquals(
                        2,
                        original.values().stream()
                                .filter(
                                        scope ->
                                                !scope.path().equals("/")
                                                        && scope.active().values().stream()
                                                                .allMatch(
                                                                        node ->
                                                                                node.node().state()
                                                                                        == NodeState
                                                                                                .SUCCEEDED))
                                .count());
                engine.suspend(run).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            for (int turn = 0; turn < 2; turn++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(run).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    var actual = handle.topologySnapshots();
                    assertEquals(
                            original.keySet(),
                            actual.keySet(),
                            "Completed scope topology must survive takeover");
                    original.forEach(
                            (path, scope) -> {
                                var current = actual.get(path);
                                assertEquals(0, current.revision());
                                assertEquals(scope.iteration(), current.iteration());
                                assertEquals(scope.retired(), current.retired());
                                scope.active()
                                        .forEach(
                                                (id, node) -> {
                                                    var next = current.active().get(id);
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
                    assertEquals(1, sources.get());
                    assertEquals(2, children.get());
                    assertEquals(1, waits.get());
                    assertEquals(saved.waitId(), wait.waitId());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            handle.signal(saved.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .status());
                    if (turn == 0)
                        engine.suspend(run).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                        .toCompletableFuture()
                                        .get(8, TimeUnit.SECONDS)
                                        .status());
                        var result =
                                handle.completion().toCompletableFuture().get(8, TimeUnit.SECONDS);
                        assertTrue(result.isSucceed());
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(RunState.SUCCEEDED, store.load(run).orElseThrow().state());
                    }
                }
        }
    }
}
