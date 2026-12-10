package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class DynamicCheckpointTest {
    private final AtomicInteger factories = new AtomicInteger();

    private ActorAgentGraph body() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("body", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                values -> {
                                    factories.incrementAndGet();
                                    throw new AssertionError("Factory during hydration");
                                });
        return ActorAgentGraph.builder()
                .node("body", List.of(), tasks.bind(new TaskReference("body", "1"), Values.empty()))
                .build();
    }

    private static AttemptIdentity parent() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "parent"), 1, UUID.randomUUID(), 1, 1);
    }

    private static AttemptIdentity owned(AttemptIdentity parent) {
        return CheckpointValues.owned(parent, 2);
    }

    private static FanOutRequest request(int count) {
        var items = new ArrayList<FanOutItem>();
        for (int i = 0; i < count; i++)
            items.add(new FanOutItem("key." + i, Values.of("ordinal", i)));
        return new FanOutRequest("children", items);
    }

    private FanOutDefinition fanOut() {
        return new FanOutDefinition(
                "children",
                body(),
                new FanOutLimits(9, 9, 3, 3, 10000, 20000),
                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

    private LoopDefinition loop(int history) {
        return new LoopDefinition(
                "rounds", body(), new LoopLimits(3, 3, 3, 10000, history, 10000, 10000));
    }

    private static Values roundTrip(UUID id, Values checkpoint) {
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(data)) {
            store.initialize();
            var run =
                    new StoredRun(
                            id,
                            0,
                            1,
                            new GraphReference("graph", "1", 1, "a".repeat(64), "handlers.1"),
                            new TaskReference("dynamic", "1"),
                            Instant.now(),
                            Optional.empty(),
                            RunState.WAITING,
                            true,
                            checkpoint);
            assertTrue(store.create(run));
            return store.load(id).orElseThrow().checkpoint();
        }
    }

    @AfterEach
    void noHostFactoryRan() {
        assertEquals(0, factories.get());
    }

    @Test
    void fanOutPreservesInputOrderSealedBatchTokensActiveWindowAndSharedAdmittedNodes() {
        var parent = parent();
        var definition = fanOut();
        Values stateData, resourceData;
        List<FanOutState.Child> original;
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var state = FanOutState.prepare(parent, 0, definition, request(9), resources);
            original = state.takeReady(9);
            state.complete(
                    original.get(2),
                    MerakJobResult.Status.SUCCEEDED,
                    Values.of("value", 2),
                    Values.empty(),
                    null);
            stateData = state.checkpoint();
            resourceData = resources.checkpoint();
            assertEquals(10, budget.snapshot(0).admittedNodes());
        }
        var stored =
                roundTrip(
                        parent.node().runId(),
                        Values.copyOf(
                                Map.of(
                                        "state",
                                        stateData.asMap(),
                                        "resources",
                                        resourceData.asMap())));
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            resources.restore(CheckpointValues.object(CheckpointValues.get(stored, "resources")));
            var restored =
                    FanOutState.restore(
                            owned(parent),
                            definition,
                            CheckpointValues.object(CheckpointValues.get(stored, "state")));
            assertEquals(10, budget.snapshot(0).admittedNodes());
            assertEquals(2, restored.activeChildren().size());
            assertEquals(1, restored.snapshot().completedChildren());
            assertEquals(
                    FanOutState.Rejection.WRONG_PARENT,
                    restored.complete(
                                    original.get(0),
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            var first = restored.activeChildren().get(0);
            assertEquals(original.get(0).token(), first.token());
            assertEquals(original.get(0).path(), first.path());
            var active = new ArrayList<>(restored.activeChildren());
            active.addAll(restored.takeReady(9));
            assertEquals(3, active.size());
            while (!active.isEmpty()) {
                for (var child : active)
                    assertTrue(
                            restored.complete(
                                            child,
                                            MerakJobResult.Status.SUCCEEDED,
                                            Values.of("value", child.ordinal()),
                                            Values.empty(),
                                            null)
                                    .accepted());
                active = new ArrayList<>(restored.takeReady(9));
            }
            assertEquals(FanOutState.Phase.COMPLETED, restored.phase());
            assertEquals(9, restored.snapshot().completedChildren());
            for (int i = 0; i < 9; i++)
                assertEquals(
                        i,
                        restored.snapshot()
                                .children()
                                .get(i)
                                .output()
                                .require("value", Integer.class));
            assertEquals(10, budget.snapshot(0).admittedNodes());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"empty", "complete", "failed", "cancelled", "invalid_output"})
    void terminalFanOutImagesKeepTheirExactCountersAndNeverReopenChildren(String mode) {
        var parent = parent();
        var base = fanOut();
        var definition =
                new FanOutDefinition(
                        base.name(),
                        base.graph(),
                        base.limits(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition,
                            request(mode.equals("empty") ? 0 : 3),
                            resources);
            var active = state.takeReady(3);
            if (mode.equals("complete"))
                for (var child : active)
                    state.complete(
                            child,
                            MerakJobResult.Status.SUCCEEDED,
                            Values.of("value", child.ordinal()),
                            Values.empty(),
                            null);
            else if (mode.equals("failed"))
                state.complete(
                        active.get(0),
                        MerakJobResult.Status.FAILED,
                        Values.empty(),
                        Values.empty(),
                        new IllegalStateException("private_message"));
            else if (mode.equals("cancelled")) state.cancel();
            else if (mode.equals("invalid_output"))
                state.complete(
                        active.get(0),
                        MerakJobResult.Status.SUCCEEDED,
                        Values.of("bad", new Object()),
                        Values.empty(),
                        null);
            var restored = FanOutState.restore(owned(parent), definition, state.checkpoint());
            var expected = state.snapshot();
            var actual = restored.snapshot();
            assertEquals(expected.phase(), actual.phase());
            assertEquals(expected.children(), actual.children());
            assertEquals(expected.retainedOutputBytes(), actual.retainedOutputBytes());
            assertEquals(expected.completedChildren(), actual.completedChildren());
            assertEquals(expected.failedChildren(), actual.failedChildren());
            assertTrue(restored.takeReady(9).isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "failed", "cancelled", "invalid_output"})
    void terminalFanOutAccountingRejectsForgedChargedOutputsAndRetainedBytes(String mode) {
        var parent = parent();
        var base = fanOut();
        var definition =
                new FanOutDefinition(
                        base.name(),
                        base.graph(),
                        base.limits(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state = FanOutState.prepare(parent, 0, definition, request(3), resources);
            var children = state.takeReady(3);
            if (mode.equals("cancelled")) state.cancel();
            else if (mode.equals("invalid_output"))
                state.complete(
                        children.get(0),
                        MerakJobResult.Status.SUCCEEDED,
                        Values.of("bad", new Object()),
                        Values.empty(),
                        null);
            else if (mode.equals("failed"))
                state.complete(
                        children.get(0),
                        MerakJobResult.Status.FAILED,
                        Values.empty(),
                        Values.empty(),
                        null);
            else
                for (var child : children)
                    state.complete(
                            child,
                            MerakJobResult.Status.SUCCEEDED,
                            Values.empty(),
                            Values.empty(),
                            null);
            var data = state.checkpoint();
            assertNotNull(FanOutState.restore(owned(parent), definition, data));
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            FanOutState.restore(
                                    owned(parent),
                                    definition,
                                    with(
                                            data,
                                            "retainedBytes",
                                            state.snapshot().retainedOutputBytes() + 1)));
            var rows = new ArrayList<Object>(CheckpointValues.list(data, "children"));
            var first = CheckpointValues.object(rows.get(0));
            rows.set(0, with(first, "recorded", !CheckpointValues.flag(first, "recorded")).asMap());
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            FanOutState.restore(
                                    owned(parent), definition, with(data, "children", rows)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"next", "bytes", "active", "path", "contract", "owner"})
    void malformedFanOutStateRejectsBeforeDispatch(String mutation) {
        var parent = parent();
        var definition = fanOut();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state = FanOutState.prepare(parent, 0, definition, request(3), resources);
            state.takeReady(3);
            var data = state.checkpoint();
            var invalid =
                    switch (mutation) {
                        case "next" -> with(data, "next", 0);
                        case "bytes" -> with(data, "retainedBytes", 0);
                        case "active" -> with(data, "inFlight", 0);
                        case "owner" -> data;
                        case "contract" -> with(data, "contract", Map.of());
                        case "path" -> {
                            var rows =
                                    new ArrayList<Object>(CheckpointValues.list(data, "children"));
                            rows.set(
                                    0,
                                    with(
                                                    CheckpointValues.object(rows.get(0)),
                                                    "path",
                                                    "/private_data/")
                                            .asMap());
                            yield with(data, "children", rows);
                        }
                        default -> throw new AssertionError(mutation);
                    };
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            FanOutState.restore(
                                    mutation.equals("owner") ? parent : owned(parent),
                                    definition,
                                    invalid));
            assertEquals(3, state.activeChildren().size());
        }
    }

    @Test
    void loopKeepsCarryHistoryCurrentChildAndCumulativeAdmissionAcrossParentRetry() {
        var parent = parent();
        var definition = loop(1);
        Values stateData, resourceData;
        LoopState.Child original;
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder()
                                        .maxNodesPerRun(4)
                                        .build());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var state =
                    LoopState.prepare(
                            parent,
                            0,
                            definition,
                            new LoopRequest(
                                    "rounds", Values.of("n", 0), java.util.Optional.empty()),
                            resources);
            state.complete(state.child(), LoopStep.next(Values.of("n", 1)));
            state.complete(state.child(), LoopStep.next(Values.of("n", 2)));
            original = state.child();
            stateData = state.checkpoint();
            resourceData = resources.checkpoint();
            assertEquals(4, budget.snapshot(0).admittedNodes());
        }
        var stored =
                roundTrip(
                        parent.node().runId(),
                        Values.copyOf(
                                Map.of(
                                        "state",
                                        stateData.asMap(),
                                        "resources",
                                        resourceData.asMap())));
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder()
                                        .maxNodesPerRun(4)
                                        .build());
                var resources = budget.run(parent.node().runId())) {
            resources.restore(CheckpointValues.object(CheckpointValues.get(stored, "resources")));
            var restored =
                    LoopState.restore(
                            owned(parent),
                            definition,
                            resources,
                            CheckpointValues.object(CheckpointValues.get(stored, "state")));
            assertEquals(4, budget.snapshot(0).admittedNodes());
            assertEquals(original.token(), restored.child().token());
            assertEquals(original.path(), restored.child().path());
            assertEquals(3, restored.child().iteration());
            assertFalse(restored.complete(original, LoopStep.next(Values.of("n", 99))));
            assertTrue(
                    restored.complete(
                            restored.child(),
                            LoopStep.finish(Values.of("n", 3), Values.of("answer", 42))));
            var result = restored.result();
            assertEquals(3, result.iterations());
            assertEquals(2, result.droppedHistory());
            assertEquals(3, result.history().get(0).number());
            assertEquals(42, result.output().require("answer", Integer.class));
            var retryParent = new AttemptIdentity(parent.node(), 2, UUID.randomUUID(), 2, 10);
            assertThrows(
                    LoopLimitExceededException.class,
                    () ->
                            LoopState.prepare(
                                    retryParent,
                                    0,
                                    definition,
                                    new LoopRequest(
                                            "rounds", Values.empty(), java.util.Optional.empty()),
                                    resources));
            assertEquals(4, budget.snapshot(0).admittedNodes());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"zero", "complete", "failed", "cancelled", "no_history"})
    void terminalAndZeroIterationLoopImagesDoNotAdmitAnotherIteration(String mode) {
        var parent = parent();
        var definition = loop(mode.equals("no_history") ? 0 : 2);
        try (var oldBudget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = oldBudget.run(parent.node().runId())) {
            var request =
                    mode.equals("zero")
                            ? LoopRequest.finished(
                                    "rounds", Values.empty(), Values.of("answer", 42))
                            : new LoopRequest("rounds", Values.empty(), java.util.Optional.empty());
            var state = LoopState.prepare(parent, 0, definition, request, resources);
            if (mode.equals("failed")) state.fail(new IllegalArgumentException("private_message"));
            else if (mode.equals("cancelled")) state.cancel();
            else if (!mode.equals("zero"))
                state.complete(
                        state.child(), LoopStep.finish(Values.empty(), Values.of("answer", 42)));
            try (var newBudget =
                            new RuntimeResourceBudget(
                                    merak.RuntimeTestConfiguration.builder().build());
                    var restoredResources = newBudget.run(parent.node().runId())) {
                restoredResources.restore(resources.checkpoint());
                var restored =
                        LoopState.restore(
                                owned(parent), definition, restoredResources, state.checkpoint());
                assertEquals(state.snapshot().phase(), restored.snapshot().phase());
                assertEquals(
                        state.snapshot().startedIterations(),
                        restored.snapshot().startedIterations());
                assertThrows(IllegalStateException.class, restored::child);
                if (restored.snapshot().phase() == LoopSnapshot.Phase.COMPLETED)
                    assertEquals(state.result(), restored.result());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"counts", "history", "path", "admission", "contract"})
    void inconsistentLoopStateAndResourceLedgerCannotBeHydrated(String mutation) {
        var parent = parent();
        var definition = loop(2);
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    LoopState.prepare(
                            parent,
                            0,
                            definition,
                            new LoopRequest("rounds", Values.empty(), java.util.Optional.empty()),
                            resources);
            state.complete(state.child(), LoopStep.next(Values.of("n", 1)));
            var data = state.checkpoint();
            Values invalid =
                    switch (mutation) {
                        case "counts" -> withNested(data, "counts", "completed", 3);
                        case "admission" -> withNested(data, "counts", "admittedNodes", 0);
                        case "contract" -> with(data, "contract", Map.of());
                        case "history" -> with(data, "history", List.of());
                        case "path" ->
                                with(
                                        data,
                                        "current",
                                        List.of(
                                                with(
                                                                CheckpointValues.object(
                                                                        CheckpointValues.list(
                                                                                        data,
                                                                                        "current")
                                                                                .get(0)),
                                                                "path",
                                                                "/private_data/")
                                                        .asMap()));
                        default -> throw new AssertionError(mutation);
                    };
            assertThrows(
                    InvalidCheckpointException.class,
                    () -> LoopState.restore(owned(parent), definition, resources, invalid));
        }
    }

    @Test
    void resourceRestorationKeepsSpentAttemptsNodesWaitsAndHasNoTransientActorLeases() {
        var parent = parent();
        var configuration =
                merak.RuntimeTestConfiguration.builder()
                        .maxNodesPerRun(4)
                        .maxAttemptsPerRun(3)
                        .maxEventWaitsPerRun(2)
                        .build();
        var definition = loop(2);
        Values image;
        try (var budget = new RuntimeResourceBudget(configuration);
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            resources.admitLoopIteration(parent.node(), "rounds", definition.limits(), 1);
            resources.admitLoopIteration(parent.node(), "rounds", definition.limits(), 1);
            resources.admitAttempt();
            resources.admitAttempt();
            resources.acquireEventWait();
            resources.acquireEventWait();
            assertNotNull(resources.acquire(() -> {}, () -> {}));
            image = resources.checkpoint();
        }
        try (var budget = new RuntimeResourceBudget(configuration);
                var resources = budget.run(parent.node().runId())) {
            resources.restore(image);
            assertEquals(3, budget.snapshot(0).admittedNodes());
            assertEquals(2, budget.snapshot(0).retainedAttemptRecords());
            assertEquals(2, budget.snapshot(0).activeEventWaits());
            assertEquals(0, budget.snapshot(0).reservedNodeCells());
            assertThrows(IllegalStateException.class, () -> resources.restore(image));
            resources.admitAttempt();
            assertThrows(RejectedExecutionException.class, resources::admitAttempt);
            resources.admitLoopIteration(parent.node(), "rounds", definition.limits(), 1);
            assertThrows(
                    LoopLimitExceededException.class,
                    () ->
                            resources.admitLoopIteration(
                                    parent.node(), "rounds", definition.limits(), 1));
            var first = resources.claimRestoredEventWait();
            var second = resources.claimRestoredEventWait();
            assertThrows(IllegalStateException.class, resources::claimRestoredEventWait);
            first.run();
            first.run();
            assertEquals(1, budget.snapshot(0).activeEventWaits());
            second.run();
            assertEquals(0, budget.snapshot(0).activeEventWaits());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"attempts", "waits"})
    void failedGlobalQuotaAdmissionRollsBackEarlierReservationsAndLeavesRestoreRetryable(
            String dimension) {
        var parent = parent();
        Values image;
        try (var old = new RuntimeResourceBudget(merak.RuntimeTestConfiguration.builder().build());
                var resources = old.run(parent.node().runId())) {
            resources.admitNodes(3);
            resources.admitAttempt();
            resources.admitAttempt();
            resources.acquireEventWait();
            resources.acquireEventWait();
            image = resources.checkpoint();
        }
        var configuration =
                merak.RuntimeTestConfiguration.builder()
                        .maxAttemptsPerRun(dimension.equals("attempts") ? 1 : 3)
                        .maxEventWaitsPerRun(dimension.equals("waits") ? 1 : 3)
                        .build();
        try (var budget = new RuntimeResourceBudget(configuration);
                var resources = budget.run(parent.node().runId())) {
            assertThrows(RejectedExecutionException.class, () -> resources.restore(image));
            assertEquals(0, budget.snapshot(0).admittedNodes());
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
            assertEquals(0, budget.snapshot(0).activeEventWaits());
            var adjusted = with(with(image, "attemptRecords", 1), "eventWaits", 1);
            resources.restore(adjusted);
            assertEquals(3, budget.snapshot(0).admittedNodes());
        }
    }

    private static Values with(Values data, String key, Object value) {
        var result = new LinkedHashMap<>(data.asMap());
        result.put(key, value);
        return Values.copyOf(result);
    }

    private static Values withNested(Values data, String container, String key, Object value) {
        return with(
                data,
                container,
                with(CheckpointValues.object(CheckpointValues.get(data, container)), key, value)
                        .asMap());
    }
}
