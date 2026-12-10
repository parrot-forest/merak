package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.ref.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class HandleOwnershipTest {
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(16).build();

    private record Probe(
            JobHandle handle,
            WeakReference<GraphRegistry> registry,
            WeakReference<Object> payload,
            GraphReference reference) {}

    private static JdbcDataSource source() {
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        return source;
    }

    private static TaskDescriptor descriptor(String name) {
        return new TaskDescriptor(
                new TaskReference(name, "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completedHandleRetainsOnlyItsDataAfterEngineAndRegistriesAreReleased(boolean durable)
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        var probe = completed(durable, queue);
        for (int i = 0;
                i < 35 && (probe.registry().get() != null || probe.payload().get() != null);
                i++) {
            System.gc();
            queue.remove(100);
        }
        assertNull(probe.registry().get(), "Finished handle retains publication registry");
        assertNull(
                probe.payload().get(),
                "Finished handle retains factory payload through closed runtime");
        assertEquals(probe.reference(), probe.handle().graphReference().orElseThrow());
        assertEquals(
                probe.reference(),
                probe.handle().plan().orElseThrow().graphReference().orElseThrow());
        assertEquals(42, probe.handle().await().result().get("answer", Integer.class).get());
        assertFalse(probe.handle().cancel());
        assertFalse(probe.handle().events().events().isEmpty());
    }

    private static Probe completed(boolean durable, ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
        var extensions =
                new ExtensionRegistry()
                        .registerParserFactory(
                                "unused",
                                () -> {
                                    assertNotNull(payload);
                                    return new merak.core.dsl.MerakDSLParser();
                                });
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("value"),
                                configuration ->
                                        context -> {
                                            assertNotNull(payload);
                                            context.setResult("answer", 42);
                                        });
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "retention",
                        "1",
                        "handlers.1",
                        ActorAgentGraph.builder()
                                .node(
                                        "value",
                                        List.of(),
                                        tasks.bind(new TaskReference("value", "1"), Values.empty()))
                                .build(),
                        "stable");
        JobHandle handle;
        try (var store = new JdbcRunStore(source());
                var engine =
                        durable
                                ? MerakEngine.createAndStart(
                                        CONFIG.toBuilder()
                                                .extensions(extensions)
                                                .durability(DurabilityOptions.using(store, graphs))
                                                .build())
                                : MerakEngine.createAndStart(
                                        CONFIG.toBuilder().extensions(extensions).build())) {
            var job = MerakJob.referenced("retention", graphs.selectAlias("retention", "stable"));
            handle =
                    durable
                            ? engine.submitDurable(job)
                                    .toCompletableFuture()
                                    .get(7, TimeUnit.SECONDS)
                            : engine.submit(job);
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
        }
        return new Probe(
                handle,
                new WeakReference<>(graphs, queue),
                new WeakReference<>(payload, queue),
                published.reference());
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

    @Test
    void suspendedHandleCannotCancelTheNewOwnerWhenSameEngineResumesTheRun() throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("wait"),
                                configuration ->
                                        context ->
                                                context.requestEventWait(
                                                        new WaitRequest(
                                                                "continue",
                                                                Values.empty(),
                                                                ConfigurationSchema.anyObject(),
                                                                Duration.ofSeconds(20),
                                                                1024)));
        var graphs = new GraphRegistry();
        var graph =
                graphs.publish(
                                "wait",
                                "1",
                                "handlers.1",
                                ActorAgentGraph.builder()
                                        .node(
                                                "wait",
                                                List.of(),
                                                tasks.bind(
                                                        new TaskReference("wait", "1"),
                                                        Values.empty()))
                                        .build(),
                                null)
                        .graph();
        try (var store = new JdbcRunStore(source());
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
            var old =
                    engine.submitDurable(MerakJob.of("wait", graph))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            var previousWait = waiting(old);
            engine.suspend(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var current = engine.resume(old.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var currentWait = waiting(current);
            assertEquals(2, currentWait.attempt().ownerEpoch());
            assertFalse(
                    old.cancel(), "Old handle must not cancel a resumed owner with the same runId");
            assertEquals(RunState.WAITING, current.snapshot().orElseThrow().state());
            assertEquals(
                    EventReceipt.Status.WRONG_IDENTITY,
                    old.signal(currentWait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertEquals(
                    EventReceipt.Status.TERMINAL,
                    old.signal(previousWait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    current.signal(currentWait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertTrue(current.await().isSucceed());
        }
    }
}
