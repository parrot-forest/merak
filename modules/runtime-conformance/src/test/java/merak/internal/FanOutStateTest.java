package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class FanOutStateTest {
    private static AttemptIdentity parent() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "parent"), 1, UUID.randomUUID(), 0, 1);
    }

    private static ActorAgentGraph template(int nodes) {
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < nodes; i++)
            builder.node(
                    "n" + i,
                    i == 0 ? List.of() : List.of("n" + (i - 1)),
                    () -> {
                        throw new AssertionError("Admission invoked factory");
                    });
        return builder.build();
    }

    private static FanOutDefinition definition(
            int children, int nodes, int concurrency, FanOutDefinition.FailurePolicy policy) {
        return new FanOutDefinition(
                "children",
                template(nodes),
                new FanOutLimits(children, 100, 3, concurrency, 1048576, 1048576),
                policy,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

    private static FanOutRequest request(int count) {
        var items = new ArrayList<FanOutItem>();
        for (int i = 0; i < count; i++) items.add(new FanOutItem("key" + i, Values.of("n", i)));
        return new FanOutRequest("children", items);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 7, 8, 9})
    void finiteBatchesAreSealedBeforeDispatchAndAggregateInInputOrderDespiteReverseCompletion(
            int count) {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder()
                                        .maxNodesPerRun(100)
                                        .build());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(9, 2, 3, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                            request(count),
                            resources);
            var initial = state.snapshot();
            assertTrue(initial.sealed());
            assertEquals(count, initial.expectedChildren());
            assertEquals(1 + count * 2, budget.snapshot(0).admittedNodes());
            var active = new ArrayList<FanOutState.Child>();
            for (; ; ) {
                active.addAll(state.takeReady(99));
                assertTrue(active.size() <= 3);
                if (active.isEmpty()) break;
                for (int index = active.size() - 1; index >= 0; index--) {
                    var child = active.get(index);
                    assertEquals(child.ordinal(), child.parameters().require("n", Integer.class));
                    assertTrue(
                            state.complete(
                                            child,
                                            MerakJobResult.Status.SUCCEEDED,
                                            Values.of("value", child.ordinal()),
                                            Values.empty(),
                                            null)
                                    .accepted());
                }
                active.clear();
            }
            var result = state.snapshot();
            assertEquals(FanOutState.Phase.COMPLETED, result.phase());
            assertEquals(count, result.completedChildren());
            assertEquals(0, result.inFlight());
            for (int i = 0; i < count; i++) {
                assertEquals(i, result.children().get(i).output().require("value", Integer.class));
                assertEquals("key" + i, result.children().get(i).key());
            }
            assertThrows(UnsupportedOperationException.class, () -> result.children().clear());
            if (count > 0) assertEquals(NodeState.PENDING, initial.children().get(0).state());
        }
    }

    @Test
    void invalidCountsDepthKeysSchemaAndInputBytesRejectBeforeChangingGlobalReservation() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var definition = definition(2, 2, 1, FanOutDefinition.FailurePolicy.FAIL_FAST);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 0, definition, request(3), resources));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 3, definition, request(1), resources));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, -1, definition, request(1), resources));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            FanOutState.prepare(
                                    parent,
                                    0,
                                    definition,
                                    new FanOutRequest("unknown", request(1).items()),
                                    resources));
            var duplicate =
                    new FanOutRequest(
                            "children",
                            List.of(
                                    new FanOutItem("same", Values.empty()),
                                    new FanOutItem("same", Values.empty())));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 0, definition, duplicate, resources));
            var nodeLimit =
                    new FanOutDefinition(
                            "children",
                            template(2),
                            new FanOutLimits(2, 3, 1, 1, 10000, 10000),
                            definition.failurePolicy(),
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 0, nodeLimit, request(2), resources));
            var inputLimit =
                    new FanOutDefinition(
                            "children",
                            template(1),
                            new FanOutLimits(2, 2, 1, 1, 10, 10000),
                            definition.failurePolicy(),
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 0, inputLimit, request(1), resources));
            var schema =
                    ActorAgentGraph.builder()
                            .inputSchema(
                                    ConfigurationSchema.of(
                                            "{\"type\":\"object\",\"required\":[\"n\"],\"properties\":{\"n\":{\"type\":\"integer\"}}}"))
                            .node(
                                    "n",
                                    List.of(),
                                    () -> {
                                        throw new AssertionError("Factory ran");
                                    })
                            .build();
            var schemaDefinition =
                    new FanOutDefinition(
                            "children",
                            schema,
                            definition.limits(),
                            definition.failurePolicy(),
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            FanOutState.prepare(
                                    parent,
                                    0,
                                    schemaDefinition,
                                    new FanOutRequest(
                                            "children",
                                            List.of(
                                                    new FanOutItem(
                                                            "bad", Values.of("n", "wrong")))),
                                    resources));
            assertEquals(1, budget.snapshot(0).admittedNodes());
            assertEquals(0, budget.snapshot(0).reservedNodeCells());
        }
    }

    @Test
    void expansionQuotaIsCumulativeAcrossBatchesAndSharedWithOtherRunsWithoutIntegerOverflow() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder()
                                        .maxNodesPerRun(4)
                                        .maxAdmittedNodes(5)
                                        .build());
                var resources = budget.run(parent.node().runId());
                var other = budget.run(UUID.randomUUID())) {
            resources.admitNodes(1);
            other.admitNodes(1);
            var definition = definition(3, 1, 1, FanOutDefinition.FailurePolicy.FAIL_FAST);
            FanOutState.prepare(parent, 0, definition, request(2), resources);
            assertEquals(4, budget.snapshot(0).admittedNodes());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> FanOutState.prepare(parent, 0, definition, request(2), resources));
            assertEquals(4, budget.snapshot(0).admittedNodes());
            FanOutState.prepare(parent, 0, definition, request(1), resources);
            assertEquals(5, budget.snapshot(0).admittedNodes());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> resources.admitExpansionNodes(Integer.MAX_VALUE));
            assertEquals(5, budget.snapshot(0).admittedNodes());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> FanOutState.prepare(parent, 0, definition, request(0), other));
            resources.seal();
            assertThrows(
                    CancellationException.class,
                    () -> FanOutState.prepare(parent, 0, definition, request(0), resources));
        }
    }

    @Test
    void failFastReturnsOnlyRunningChildrenToCancelAndSealsPendingRegistration() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(4, 1, 2, FanOutDefinition.FailurePolicy.FAIL_FAST),
                            request(4),
                            resources);
            var active = state.takeReady(4);
            assertEquals(2, active.size());
            assertTrue(state.takeReady(1).isEmpty());
            var error = new IllegalArgumentException("private error text");
            var transition =
                    state.complete(
                            active.get(1),
                            MerakJobResult.Status.FAILED,
                            Values.of("bad", 999),
                            Values.of("bad", 999),
                            error);
            assertEquals(List.of(active.get(0)), transition.cancel());
            assertTrue(transition.terminal());
            assertTrue(state.takeReady(4).isEmpty());
            var snapshot = state.snapshot();
            assertEquals(FanOutState.Phase.FAILED, snapshot.phase());
            assertEquals(1, snapshot.completedChildren());
            assertEquals(1, snapshot.failedChildren());
            assertEquals(FanOutState.Failure.CHILD_FAILED, snapshot.failure().orElseThrow());
            assertEquals(NodeState.CANCELLED, snapshot.children().get(3).state());
            assertTrue(
                    snapshot.children().stream()
                            .allMatch(row -> row.output().size() == 0 && row.result().size() == 0));
            assertEquals(
                    IllegalArgumentException.class.getName(),
                    snapshot.children().get(1).failureType().orElseThrow());
            assertFalse(
                    state.complete(
                                    active.get(0),
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.of("late", 1),
                                    Values.empty(),
                                    null)
                            .accepted());
            assertEquals(snapshot, state.snapshot());
        }
    }

    @Test
    void
            collectAllPreservesFailedCancelledAndTimedOutOutcomesWithoutHidingThemOrLeakingFailedValues() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(4, 1, 4, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                            request(4),
                            resources);
            var active = state.takeReady(4);
            var statuses =
                    List.of(
                            MerakJobResult.Status.SUCCEEDED,
                            MerakJobResult.Status.FAILED,
                            MerakJobResult.Status.CANCELLED,
                            MerakJobResult.Status.TIMED_OUT);
            for (int index = 3; index >= 0; index--) {
                assertTrue(
                        state.complete(
                                        active.get(index),
                                        statuses.get(index),
                                        Values.of("value", index),
                                        Values.of("result", index),
                                        index == 0 ? null : new IllegalStateException("private"))
                                .accepted());
                if (index > 0) assertEquals(FanOutState.Phase.RUNNING, state.snapshot().phase());
            }
            var snapshot = state.snapshot();
            assertEquals(FanOutState.Phase.COMPLETED, snapshot.phase());
            assertEquals(3, snapshot.failedChildren());
            assertEquals(4, snapshot.completedChildren());
            assertEquals(0, snapshot.children().get(0).output().require("value", Integer.class));
            for (int i = 1; i < 4; i++)
                assertTrue(snapshot.children().get(i).output().asMap().isEmpty());
        }
    }

    @Test
    void foreignParentTokenUnknownChildAndDuplicatesCannotCommitOrChangeTheAcceptedSnapshot() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(2, 1, 1, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                            request(2),
                            resources);
            var child = state.takeReady(1).get(0);
            var snapshot = state.snapshot();
            var wrongParent =
                    new FanOutState.Child(
                            parent(),
                            child.ordinal(),
                            child.key(),
                            child.token(),
                            child.path(),
                            child.parameters());
            var wrongToken =
                    new FanOutState.Child(
                            parent,
                            child.ordinal(),
                            child.key(),
                            UUID.randomUUID(),
                            child.path(),
                            child.parameters());
            var unknown =
                    new FanOutState.Child(
                            parent,
                            999,
                            child.key(),
                            child.token(),
                            child.path(),
                            child.parameters());
            assertEquals(
                    FanOutState.Rejection.WRONG_PARENT,
                    state.complete(
                                    wrongParent,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            assertEquals(
                    FanOutState.Rejection.WRONG_TOKEN,
                    state.complete(
                                    wrongToken,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            assertEquals(
                    FanOutState.Rejection.UNKNOWN_CHILD,
                    state.complete(
                                    unknown,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            assertEquals(snapshot, state.snapshot());
            assertTrue(
                    state.complete(
                                    child,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .accepted());
            snapshot = state.snapshot();
            assertEquals(
                    FanOutState.Rejection.DUPLICATE,
                    state.complete(
                                    child,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.of("wrong", 999),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            assertEquals(snapshot, state.snapshot());
        }
    }

    @Test
    void cumulativeOutputLimitCountsUtf8AndKeepsOnlyPreviouslyAcceptedFrozenValues() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var definition =
                    new FanOutDefinition(
                            "children",
                            template(1),
                            new FanOutLimits(2, 2, 1, 2, 10000, 500),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
            var state = FanOutState.prepare(parent, 0, definition, request(2), resources);
            var active = state.takeReady(2);
            var mutable = new ArrayList<>(List.of("数据".repeat(30)));
            var values = Values.of("data", mutable);
            assertTrue(
                    state.complete(
                                    active.get(0),
                                    MerakJobResult.Status.SUCCEEDED,
                                    values,
                                    Values.empty(),
                                    null)
                            .accepted());
            assertEquals(NodeState.SUCCEEDED, state.snapshot().children().get(0).state());
            int bytes = state.snapshot().retainedOutputBytes();
            assertTrue(bytes > 180);
            mutable.clear();
            assertTrue(
                    state.complete(
                                    active.get(1),
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.of("data", "数据".repeat(30)),
                                    Values.empty(),
                                    null)
                            .terminal());
            var snapshot = state.snapshot();
            assertEquals(FanOutState.Phase.FAILED, snapshot.phase());
            assertEquals(FanOutState.Failure.OUTPUT_LIMIT, snapshot.failure().orElseThrow());
            assertEquals(
                    List.of("数据".repeat(30)),
                    snapshot.children().get(0).output().require("data", List.class));
            assertTrue(snapshot.children().get(1).output().asMap().isEmpty());
            assertEquals(bytes, snapshot.retainedOutputBytes());
        }
    }

    @Test
    void inconsistentSuccessAndFailureMetadataIsRejectedWithoutCommittingAChild() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(1, 1, 1, FanOutDefinition.FailurePolicy.FAIL_FAST),
                            request(1),
                            resources);
            var child = state.takeReady(1).get(0);
            var snapshot = state.snapshot();
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            state.complete(
                                    child,
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.empty(),
                                    Values.empty(),
                                    new IllegalStateException("unexpected")));
            assertEquals(snapshot, state.snapshot());
        }
    }

    @Test
    void
            outputByteLimitAndInvalidPayloadAreHardFailuresEvenForCollectAllAndDoNotRetainThePayload() {
        var parent = parent();
        for (boolean invalid : List.of(false, true))
            try (var budget =
                            new RuntimeResourceBudget(
                                    merak.RuntimeTestConfiguration.builder().build());
                    var resources = budget.run(parent.node().runId())) {
                var definition =
                        new FanOutDefinition(
                                "children",
                                template(1),
                                new FanOutLimits(2, 2, 1, 2, 10000, 600),
                                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
                var state = FanOutState.prepare(parent, 0, definition, request(2), resources);
                var active = state.takeReady(2);
                Values payload = Values.of("large", invalid ? new Object() : "x".repeat(2000));
                var result =
                        state.complete(
                                active.get(0),
                                MerakJobResult.Status.SUCCEEDED,
                                payload,
                                Values.empty(),
                                null);
                assertEquals(List.of(active.get(1)), result.cancel());
                assertEquals(FanOutState.Phase.FAILED, state.snapshot().phase());
                assertEquals(
                        invalid
                                ? FanOutState.Failure.INVALID_OUTPUT
                                : FanOutState.Failure.OUTPUT_LIMIT,
                        state.snapshot().failure().orElseThrow());
                assertTrue(state.snapshot().children().get(0).output().asMap().isEmpty());
                assertTrue(state.snapshot().retainedOutputBytes() <= 600);
            }
    }

    @Test
    void parentCancellationStopsOnlyActiveChildrenAndLateCompletionsCannotReopenTheBatch() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var state =
                    FanOutState.prepare(
                            parent,
                            0,
                            definition(9, 1, 2, FanOutDefinition.FailurePolicy.COLLECT_ALL),
                            request(9),
                            resources);
            var active = state.takeReady(2);
            assertEquals(active, state.cancel().cancel());
            var snapshot = state.snapshot();
            assertEquals(FanOutState.Phase.CANCELLED, snapshot.phase());
            assertEquals(0, snapshot.inFlight());
            assertTrue(state.takeReady(99).isEmpty());
            assertTrue(
                    snapshot.children().stream()
                            .allMatch(outcome -> outcome.state() == NodeState.CANCELLED));
            assertFalse(state.cancel().accepted());
            assertFalse(
                    state.complete(
                                    active.get(0),
                                    MerakJobResult.Status.SUCCEEDED,
                                    Values.of("late", 999),
                                    Values.empty(),
                                    null)
                            .accepted());
            assertEquals(snapshot, state.snapshot());
        }
    }

    @Test
    void nestedAndRetriedParentsUseDistinctChildPathsWithoutLeakingBusinessKeysIntoIdentity() {
        var parent = parent();
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var resources = budget.run(parent.node().runId())) {
            var definition = definition(1, 1, 1, FanOutDefinition.FailurePolicy.FAIL_FAST);
            var request =
                    new FanOutRequest(
                            "children", List.of(new FanOutItem("private/key", Values.empty())));
            var first =
                    FanOutState.prepare(parent, 0, definition, request, resources)
                            .takeReady(1)
                            .get(0);
            var retried = new AttemptIdentity(parent.node(), 2, UUID.randomUUID(), 0, 2);
            var second =
                    FanOutState.prepare(retried, 0, definition, request, resources)
                            .takeReady(1)
                            .get(0);
            assertNotEquals(first.path(), second.path());
            assertFalse(first.path().contains("private"));
            assertEquals(parent.node().runId(), first.node("n0").runId());
            var nestedParent = new AttemptIdentity(first.node("n0"), 1, UUID.randomUUID(), 0, 3);
            var nested =
                    FanOutState.prepare(nestedParent, 1, definition, request, resources)
                            .takeReady(1)
                            .get(0);
            assertTrue(nested.path().startsWith(first.path()));
            assertNotEquals(first.node("n0"), nested.node("n0"));
        }
    }
}
