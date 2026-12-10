package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class DurableInitialTopologyIdentityTest {
    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()
                            && handle.waitSnapshots().values().stream()
                                    .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING))
                        Thread.sleep(1);
                });
        assertFalse(completion.isDone());
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void initialTopologyKeepsItsInstancesAcrossTwoEngineTakeovers(boolean capable)
            throws Exception {
        var calls = new AtomicInteger();
        var reference = new TaskReference("topology.initial.wait", "1");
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
                                        configuration ->
                                                context -> {
                                                    calls.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "topology.initial",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                });
        var builder = ActorAgentGraph.builder();
        if (capable)
            builder.evolvingNode(
                    "wait",
                    List.of(),
                    GraphEvolutionPolicy.builder(tasks, "handlers.1").allowTask(reference).build(),
                    tasks.bind(reference, Values.empty()));
        else builder.node("wait", List.of(), tasks.bind(reference, Values.empty()));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish("topology.initial", "1", "handlers.1", builder.build(), null)
                        .graph();
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        var config = merak.RuntimeTestConfiguration.builder().workerThreads(1).build();
        try (var store = new JdbcRunStore(data)) {
            UUID run;
            ScopeTopologySnapshot initial;
            WaitSnapshot original;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        engine.submitDurable(
                                        MerakJob.of("topology.initial", graph)
                                                .withTimeout(Duration.ofSeconds(35)))
                                .toCompletableFuture()
                                .get(8, TimeUnit.SECONDS);
                run = handle.id();
                original = waiting(handle);
                initial = handle.topologySnapshots().get("/");
                assertEquals(0, initial.revision());
                assertTrue(initial.retired().isEmpty());
                engine.suspend(run).toCompletableFuture().get(8, TimeUnit.SECONDS);
            }
            for (int takeover = 0; takeover < 2; takeover++) {
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = engine.resume(run).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var wait = waiting(handle);
                    var current = handle.topologySnapshots().get("/");
                    assertEquals(initial.revision(), current.revision());
                    assertEquals(initial.plan(), current.plan());
                    assertEquals(
                            initial.active().get("wait").instanceId(),
                            current.active().get("wait").instanceId(),
                            "Initial UUID must survive durable takeover");
                    assertEquals(
                            initial.active().get("wait").declarationIndex(),
                            current.active().get("wait").declarationIndex());
                    assertEquals(
                            initial.active().get("wait").node().identity(),
                            current.active().get("wait").node().identity());
                    assertEquals(1, calls.get());
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            handle.signal(original.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS)
                                    .status());
                    if (takeover == 0)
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
}
