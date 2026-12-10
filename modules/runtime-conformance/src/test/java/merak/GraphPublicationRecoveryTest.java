package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class GraphPublicationRecoveryTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(16).build();

    private static JdbcDataSource source() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return source;
    }

    private static TaskDescriptor descriptor(String name, String version) {
        return new TaskDescriptor(
                new TaskReference(name, version),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static WaitRequest request() {
        return new WaitRequest(
                "continue",
                Values.empty(),
                ConfigurationSchema.anyObject(),
                Duration.ofSeconds(20),
                1024);
    }

    private static WaitSnapshot waiting(JobHandle handle) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
        while (System.nanoTime() < until) {
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(row -> row.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst();
            if (wait.isPresent()) return wait.get();
            Thread.sleep(2);
        }
        throw new TimeoutException("Wait was not committed");
    }

    private static void complete(JobHandle handle, WaitSnapshot wait) throws Exception {
        assertEquals(
                EventReceipt.Status.ACCEPTED,
                handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                        .toCompletableFuture()
                        .get(7, TimeUnit.SECONDS)
                        .status());
    }

    private static ActorAgentGraph version(
            TaskRegistry tasks,
            String version,
            int factor,
            AtomicInteger waits,
            AtomicInteger tails) {
        tasks.registerVersion(
                descriptor("wait", version),
                ignored -> {
                    waits.incrementAndGet();
                    return new Task() {
                        @Override
                        public void execute(MerakTaskContext context) {
                            context.requestEventWait(request());
                        }
                    };
                });
        tasks.registerVersion(
                descriptor("tail", version),
                configuration -> {
                    tails.incrementAndGet();
                    return new Task() {
                        @Override
                        public void execute(MerakTaskContext context) {
                            context.setResult(
                                    "answer",
                                    context.parameters().require("n", Integer.class)
                                            * configuration.require("factor", Integer.class));
                        }
                    };
                });
        return ActorAgentGraph.builder()
                .node(
                        "wait",
                        List.of(),
                        tasks.bind(new TaskReference("wait", version), Values.empty()))
                .node(
                        "tail",
                        List.of("wait"),
                        tasks.bind(new TaskReference("tail", version), Values.of("factor", factor)))
                .build();
    }

    @Test
    void aliasSwitchAndRegistryReplacementNeverRetargetAnAlreadyPersistedRun() throws Exception {
        var graphs = new GraphRegistry();
        var tasks = new TaskRegistry();
        var firstWaits = new AtomicInteger();
        var secondWaits = new AtomicInteger();
        var firstTails = new AtomicInteger();
        var secondTails = new AtomicInteger();
        var first =
                graphs.publish(
                        "versioned",
                        "1",
                        "handlers.1",
                        version(tasks, "1", 2, firstWaits, firstTails),
                        "stable");
        var second =
                graphs.publish(
                        "versioned",
                        "2",
                        "handlers.2",
                        version(tasks, "2", 4, secondWaits, secondTails),
                        null);
        assertEquals(
                0, firstWaits.get() + secondWaits.get() + firstTails.get() + secondTails.get());
        UUID id;
        WaitSnapshot saved;
        try (var store = new JdbcRunStore(source())) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.referenced(
                                                        "old",
                                                        graphs.selectAlias("versioned", "stable"))
                                                .withParameters(Values.of("n", 21))
                                                .withTimeout(Duration.ofSeconds(30)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                saved = waiting(handle);
                assertTrue(
                        graphs.compareAndSetAlias("stable", first.reference(), second.reference()));
                assertEquals(first.reference(), handle.graphReference().orElseThrow());
                assertEquals(first.graph().plan(), handle.plan().orElseThrow());
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            var retained = graphs.copyRetaining(List.of(store.load(id).orElseThrow().graph()));
            assertEquals(2, retained.versions().size());
            graphs.activate("stable", first.reference());
            assertEquals(
                    second.reference(), retained.resolveAlias("versioned", "stable").reference());
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, retained))
                                    .build())) {
                var restored = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var wait = waiting(restored);
                assertEquals(saved.waitId(), wait.waitId());
                assertEquals(saved.attempt().id(), wait.attempt().id());
                assertEquals(first.reference(), restored.graphReference().orElseThrow());
                assertEquals(1, firstWaits.get());
                assertEquals(0, secondWaits.get());
                assertEquals(
                        EventReceipt.Status.WRONG_IDENTITY,
                        restored.signal(saved.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .status());
                complete(restored, wait);
                assertEquals(42, restored.await().result().get("answer", Integer.class).get());
                assertEquals(first.reference(), store.load(id).orElseThrow().graph());
                assertTrue(
                        restored.events().events().stream()
                                .allMatch(
                                        event ->
                                                event.graphReference()
                                                        .equals(Optional.of(first.reference()))));
                var latest =
                        engine.submitDurable(
                                        MerakJob.referenced(
                                                        "new",
                                                        retained.selectAlias("versioned", "stable"))
                                                .withParameters(Values.of("n", 21)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                complete(latest, waiting(latest));
                assertEquals(84, latest.await().result().get("answer", Integer.class).get());
                assertEquals(second.reference(), latest.graphReference().orElseThrow());
                assertEquals(1, firstWaits.get());
                assertEquals(1, secondWaits.get());
                assertEquals(1, firstTails.get());
                assertEquals(1, secondTails.get());
            }
        }
    }

    private static Map<String, Object> reference(GraphReference ref) {
        return Map.of(
                "graphId",
                ref.graphId(),
                "graphVersion",
                ref.graphVersion(),
                "schemaVersion",
                ref.schemaVersion(),
                "definitionHash",
                ref.definitionHash(),
                "handlerVersion",
                ref.handlerVersion());
    }

    private static Map<String, Object> task(String name) {
        return Map.of("type", name, "version", "1");
    }

    @Test
    void jsonParentAndDynamicChildrenKeepExactPublishedVersionsAcrossPauseAndAliasChanges()
            throws Exception {
        var graphs = new GraphRegistry();
        var tasks = new TaskRegistry();
        var factories = new AtomicInteger();
        var waitCalls = new AtomicInteger();
        var childCalls = new AtomicInteger();
        for (int factor : List.of(2, 4)) {
            String version = Integer.toString(factor / 2);
            tasks.registerVersion(
                    descriptor("child", version),
                    configuration -> {
                        factories.incrementAndGet();
                        return context -> {
                            childCalls.incrementAndGet();
                            context.setResult(
                                    "value",
                                    context.parameters().require("n", Integer.class)
                                            * configuration.require("factor", Integer.class));
                        };
                    });
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "child",
                                    List.of(),
                                    tasks.bind(
                                            new TaskReference("child", version),
                                            Values.of("factor", factor)))
                            .build();
            graphs.publish("child", version, "handlers." + version, graph, "stable");
        }
        tasks.registerVersion(
                descriptor("wait", "1"),
                ignored -> {
                    factories.incrementAndGet();
                    return context -> {
                        waitCalls.incrementAndGet();
                        context.requestEventWait(request());
                    };
                });
        tasks.registerVersion(
                descriptor("scatter", "1"),
                ignored -> {
                    factories.incrementAndGet();
                    return context ->
                            context.requestFanOut(
                                    new FanOutRequest(
                                            "items",
                                            List.of(
                                                    new FanOutItem("a", Values.of("n", 21)),
                                                    new FanOutItem("b", Values.of("n", 22)))));
                });
        tasks.registerVersion(
                descriptor("tail", "1"),
                ignored -> {
                    factories.incrementAndGet();
                    return context ->
                            context.setResult(
                                    "sum",
                                    FanOutResult.from(context.input("scatter")).items().stream()
                                            .mapToInt(
                                                    item ->
                                                            item.result()
                                                                    .require(
                                                                            "value", Integer.class))
                                            .sum());
                });
        var oldChild = graphs.resolveVersion("child", "1");
        var definition =
                new FanOutDefinition(
                        "items",
                        oldChild.graph(),
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var code =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                tasks.bind(new TaskReference("wait", "1"), Values.empty()))
                        .fanOutNode(
                                "scatter",
                                List.of("wait"),
                                definition,
                                tasks.bind(new TaskReference("scatter", "1"), Values.empty()))
                        .node(
                                "tail",
                                List.of("scatter"),
                                tasks.bind(new TaskReference("tail", "1"), Values.empty()))
                        .build();
        var document =
                Map.of(
                        "schemaVersion",
                        1,
                        "nodes",
                        List.of(
                                Map.of("id", "wait", "tasks", List.of(task("wait"))),
                                Map.of(
                                        "id",
                                        "scatter",
                                        "dependsOn",
                                        List.of("wait"),
                                        "tasks",
                                        List.of(task("scatter")),
                                        "fanOuts",
                                        Map.of(
                                                "items",
                                                Map.of(
                                                        "graphRef",
                                                        reference(oldChild.reference())))),
                                Map.of(
                                        "id",
                                        "tail",
                                        "dependsOn",
                                        List.of("scatter"),
                                        "tasks",
                                        List.of(task("tail")))));
        var parsed =
                new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), graphs)
                        .parse(
                                new com.fasterxml.jackson.databind.ObjectMapper()
                                        .writeValueAsString(document));
        assertEquals(code.plan(), parsed.plan());
        assertEquals(0, factories.get());
        var parent = graphs.publish("parent", "1", "handlers.1", parsed, null);
        UUID id;
        try (var store = new JdbcRunStore(source())) {
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("parent", parent.graph())
                                                .withTimeout(Duration.ofSeconds(30)))
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS);
                id = handle.id();
                waiting(handle);
                graphs.activate("stable", oldChild.reference());
                engine.suspend(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
            }
            graphs.activate("stable", graphs.resolveVersion("child", "2").reference());
            try (var engine =
                    MerakEngine.createAndStart(
                            CONFIG.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var restored = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                complete(restored, waiting(restored));
                var result = restored.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(86, result.result().get("sum", Integer.class).get());
                var aggregate = FanOutResult.from(result.outputs().get("scatter"));
                assertEquals(
                        List.of("a", "b"),
                        aggregate.items().stream().map(FanOutResult.Item::key).toList());
                assertEquals(
                        List.of(42, 44),
                        aggregate.items().stream()
                                .map(item -> item.result().require("value", Integer.class))
                                .toList());
                assertEquals(1, waitCalls.get());
                assertEquals(2, childCalls.get());
                assertEquals(5, factories.get());
                assertEquals(parent.reference(), restored.graphReference().orElseThrow());
                assertEquals(
                        oldChild.reference(),
                        restored.plan()
                                .orElseThrow()
                                .nodes()
                                .get("scatter")
                                .fanOuts()
                                .get("items")
                                .reference());
            }
        }
    }
}
