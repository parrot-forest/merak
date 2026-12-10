package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Predicate;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TaskSettlementRuntimeTest {
    private static final String KEY = "usage.v1";
    private static final MerakConfigurator CONFIG = TerminalTaskStateTest.CONFIG;

    private record Fixture(
            GraphRegistry graphs,
            MerakJob job,
            AtomicReference<TaskStateAccess> regular,
            AtomicReference<TaskStateAccess.Settlement> settlement) {}

    private static Fixture fixture(boolean nested) {
        var graphs = new GraphRegistry();
        var regular = new AtomicReference<TaskStateAccess>();
        var settlement = new AtomicReference<TaskStateAccess.Settlement>();
        var reserve =
                TerminalTaskStateTest.task(
                        "reserve",
                        () ->
                                (AsyncTask)
                                        context -> {
                                            regular.set(context.state());
                                            settlement.set(context.state().settlement());
                                            return context.state()
                                                    .compareAndSet(
                                                            KEY, 0, Values.of("reserved", 17L))
                                                    .thenApply(result -> TaskOutcome.empty());
                                        });
        var builder = ActorAgentGraph.builder();
        if (nested) {
            var child = ActorAgentGraph.builder().node("reserve", List.of(), reserve).build();
            builder.fanOutNode(
                    "reserve",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            child,
                            new FanOutLimits(1, 1, 2, 1, 64000, 64000),
                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    TerminalTaskStateTest.task(
                            "scatter",
                            () ->
                                    context ->
                                            context.requestFanOut(
                                                    new FanOutRequest(
                                                            "items",
                                                            List.of(
                                                                    new FanOutItem(
                                                                            "one",
                                                                            Values.empty()))))));
        } else builder.node("reserve", List.of(), reserve);
        var graph =
                builder.node(
                                "wait",
                                List.of("reserve"),
                                TerminalTaskStateTest.task(
                                        "wait",
                                        () ->
                                                context ->
                                                        context.requestEventWait(
                                                                new WaitRequest(
                                                                        "continue",
                                                                        Values.empty(),
                                                                        ConfigurationSchema
                                                                                .anyObject(),
                                                                        Duration.ofSeconds(20),
                                                                        1024))))
                        .build();
        var job =
                MerakJob.of(
                                "settlement",
                                graphs.publish("settlement", "1", "handlers.1", graph, null)
                                        .graph())
                        .withTimeout(Duration.ofSeconds(25));
        return new Fixture(graphs, job, regular, settlement);
    }

    private static void waiting(JobHandle handle) {
        TerminalTaskStateTest.eventually(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING));
    }

    private static final class Store extends TerminalTaskStateTest.Store {
        final AtomicReference<Predicate<StoreCommit>> gate = new AtomicReference<>();
        final AtomicBoolean fail = new AtomicBoolean();

        @Override
        public WriteResult commit(StoreCommit commit) {
            var selected = gate.get();
            if (selected != null && selected.test(commit) && gate.compareAndSet(selected, null)) {
                gate();
                if (fail.get()) throw new IllegalStateException("private_settlement_failure");
            }
            return super.commit(commit);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void endedAttemptCanSettleExistingStateThroughOriginalOwnerThenTransferAtTerminal(
            boolean durable) throws Exception {
        var fixture = fixture(false);
        try (var store = new Store();
                var engine =
                        durable
                                ? MerakEngine.createAndStart(
                                        CONFIG.toBuilder()
                                                .extensions(new ExtensionRegistry())
                                                .durability(
                                                        DurabilityOptions.using(
                                                                store, fixture.graphs()))
                                                .build())
                                : MerakEngine.createAndStart(CONFIG)) {
            var handle =
                    durable
                            ? engine.submitDurable(fixture.job()).toCompletableFuture().get()
                            : engine.submit(fixture.job());
            waiting(handle);
            var channel = fixture.settlement().get();
            assertTrue(channel.isSettlementOnly());
            assertFalse(channel.isTerminalReconciliation());
            assertThrows(
                    ExecutionException.class,
                    () -> fixture.regular().get().read(KEY).toCompletableFuture().get());
            var before = handle.nodeSnapshots();
            assertTrue(
                    channel.compareAndSet(KEY, 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .applied());
            assertEquals(before, handle.nodeSnapshots());
            assertEquals(2, handle.taskStateSnapshots().get(KEY).revision());
            assertThrows(
                    TaskStateException.class,
                    () -> channel.compareAndSet("new-key", 0, Values.empty()));
            assertThrows(UnsupportedOperationException.class, channel::settlement);
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(channel.isTerminalReconciliation());
            var terminalFrame = handle.taskStateSnapshots();
            assertTrue(
                    channel.compareAndSet(KEY, 2, Values.of("spent", 8L))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .applied());
            assertEquals(
                    new TaskStateSnapshot(3, Values.of("spent", 8L)),
                    channel.read(KEY).toCompletableFuture().get());
            if (durable) assertEquals(terminalFrame, handle.taskStateSnapshots());
            else assertEquals(3, handle.taskStateSnapshots().get(KEY).revision());
            channel.close();
            assertThrows(
                    ExecutionException.class, () -> channel.read(KEY).toCompletableFuture().get());
        }
    }

    @Test
    void recoveredDynamicScopeIsNotRequiredToSettleItsCompletedChild() throws Exception {
        var fixture = fixture(true);
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle = engine.submitDurable(fixture.job()).toCompletableFuture().get();
            waiting(handle);
            var nodes = handle.nodeSnapshots();
            var channel = fixture.settlement().get();
            assertTrue(
                    channel.compareAndSet(KEY, 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get()
                            .applied());
            assertEquals(nodes, handle.nodeSnapshots());
            var settled =
                    handle.events().events().stream()
                            .filter(
                                    event ->
                                            event.taskEvent()
                                                    .filter(
                                                            value ->
                                                                    value.type()
                                                                            .equals(
                                                                                    "STATE_SETTLED"))
                                                    .isPresent())
                            .findFirst()
                            .orElseThrow();
            assertTrue(settled.node().orElseThrow().path().contains("item."));
            assertTrue(handle.cancel());
            handle.await();
            channel.close();
        }
    }

    @Test
    void updateDuringTerminalCommitWaitsForConfirmedTransferAndUsesTheSameRevision()
            throws Exception {
        var fixture = fixture(false);
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle = engine.submitDurable(fixture.job()).toCompletableFuture().get();
            waiting(handle);
            store.gate.set(commit -> commit.next().state() == RunState.CANCELLED);
            assertTrue(handle.cancel());
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            var pending = fixture.settlement().get().compareAndSet(KEY, 1, Values.of("spent", 5L));
            assertFalse(pending.toCompletableFuture().isDone());
            assertEquals(1, handle.taskStateSnapshots().get(KEY).revision());
            store.release.countDown();
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(pending.toCompletableFuture().get(7, TimeUnit.SECONDS).applied());
            assertEquals(
                    2, fixture.settlement().get().read(KEY).toCompletableFuture().get().revision());
            assertEquals(1, store.reconciliations.get());
            fixture.settlement().get().close();
        }
    }

    @Test
    void failedTerminalCommitDoesNotAuthorizeDeferredSettlement() throws Exception {
        var fixture = fixture(false);
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle = engine.submitDurable(fixture.job()).toCompletableFuture().get();
            waiting(handle);
            store.gate.set(commit -> commit.next().state() == RunState.CANCELLED);
            store.fail.set(true);
            assertTrue(handle.cancel());
            assertTrue(store.entered.await(5, TimeUnit.SECONDS));
            var pending = fixture.settlement().get().compareAndSet(KEY, 1, Values.of("spent", 5L));
            store.release.countDown();
            assertInstanceOf(
                    DurabilityException.class,
                    assertThrows(
                                    ExecutionException.class,
                                    () -> pending.toCompletableFuture().get(7, TimeUnit.SECONDS))
                            .getCause());
            assertEquals(0, store.reconciliations.get());
            assertThrows(
                    ExecutionException.class,
                    () -> handle.completion().toCompletableFuture().get());
            fixture.settlement().get().close();
        }
    }

    @Test
    void pausedOldChannelDoesNotUpgradeToResumedOwner() throws Exception {
        var fixture = fixture(false);
        try (var store = new Store();
                var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var handle = engine.submitDurable(fixture.job()).toCompletableFuture().get();
            waiting(handle);
            assertTrue(
                    fixture.settlement()
                            .get()
                            .compareAndSet(KEY, 1, Values.of("spent", 5L))
                            .toCompletableFuture()
                            .get()
                            .applied());
            engine.suspend(handle.id()).toCompletableFuture().get();
            assertThrows(
                    ExecutionException.class,
                    () ->
                            fixture.settlement()
                                    .get()
                                    .compareAndSet(KEY, 2, Values.empty())
                                    .toCompletableFuture()
                                    .get());
            var resumed = engine.resume(handle.id()).toCompletableFuture().get();
            waiting(resumed);
            assertEquals(
                    new TaskStateSnapshot(2, Values.of("spent", 5L)),
                    resumed.taskStateSnapshots().get(KEY));
            assertTrue(resumed.cancel());
            resumed.await();
            fixture.settlement().get().close();
        }
    }

    @Test
    void stillActiveOldOwnerSettlementIsFencedAfterAnotherEngineClaims() throws Exception {
        var fixture = fixture(false);
        try (var store = new Store();
                var first =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build());
                var second =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(store, fixture.graphs()))
                                        .build())) {
            var old = first.submitDurable(fixture.job()).toCompletableFuture().get();
            waiting(old);
            var resumed = second.resume(old.id()).toCompletableFuture().get();
            waiting(resumed);
            assertEquals(
                    DurabilityException.Reason.CONFLICT,
                    TerminalTaskStateTest.failure(
                                    fixture.settlement()
                                            .get()
                                            .compareAndSet(KEY, 1, Values.of("spent", 999L)))
                            .reason());
            assertEquals(1, resumed.taskStateSnapshots().get(KEY).revision());
            assertTrue(resumed.cancel());
            resumed.await();
            fixture.settlement().get().close();
        }
    }

    @Test
    void retainedMemorySettlementCanAccountAfterEngineCloseWithoutOwnedThreads() throws Exception {
        var fixture = fixture(false);
        var engine = MerakEngine.createAndStart(CONFIG);
        var handle = engine.submit(fixture.job());
        waiting(handle);
        var channel = fixture.settlement().get();
        engine.close();
        assertTrue(channel.isTerminalReconciliation());
        assertTrue(
                channel.compareAndSet(KEY, 1, Values.of("spent", 5L))
                        .toCompletableFuture()
                        .get()
                        .applied());
        assertEquals(2, handle.taskStateSnapshots().get(KEY).revision());
        channel.close();
    }
}
