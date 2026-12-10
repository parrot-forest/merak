package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class LoopStateTest {
    private static AttemptIdentity parent() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "parent"), 1, UUID.randomUUID(), 0, 1);
    }

    private static ActorAgentGraph template() {
        return ActorAgentGraph.builder()
                .node(
                        "body",
                        List.of(),
                        () -> {
                            throw new AssertionError("Owner invoked task factory");
                        })
                .build();
    }

    private static LoopLimits limits(int history, int bytes) {
        return new LoopLimits(10, 10, 3, 10000, history, bytes, 10000);
    }

    @Test
    void historyUsesExactJsonByteBudgetAndDropsOnlyOldestCompletedRounds() {
        var parent = parent();
        int rowBytes =
                ExpansionValues.bytes(
                        new LoopResult.Iteration(1, LoopStep.Action.CONTINUE, Values.of("n", 1))
                                .document(),
                        10000);
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var state =
                    LoopState.prepare(
                            parent,
                            0,
                            new LoopDefinition("rounds", template(), limits(10, rowBytes * 2 + 3)),
                            new LoopRequest(
                                    "rounds", Values.of("n", 0), java.util.Optional.empty()),
                            resources);
            LoopState.Child old = state.child();
            for (int n = 1; n <= 5; n++) {
                var child = state.child();
                assertEquals(n, child.iteration());
                assertFalse(child.path().contains("key"));
                assertTrue(
                        state.complete(
                                child,
                                n == 5
                                        ? LoopStep.finish(Values.of("n", n), Values.empty())
                                        : LoopStep.next(Values.of("n", n))));
                assertEquals(1 + Math.min(5, n + 1), budget.snapshot(0).admittedNodes());
                assertFalse(state.complete(old, LoopStep.next(Values.empty())));
            }
            var result = state.result();
            assertEquals(3, result.droppedHistory());
            assertEquals(
                    List.of(4, 5),
                    result.history().stream().map(LoopResult.Iteration::number).toList());
            assertEquals(5, result.state().require("n", Integer.class));
            assertEquals(LoopSnapshot.Phase.COMPLETED, state.snapshot().phase());
            assertThrows(IllegalStateException.class, state::child);
            state.cancel();
            state.fail(new IllegalStateException());
            assertEquals(LoopSnapshot.Phase.COMPLETED, state.snapshot().phase());
        }
    }

    @Test
    void oldParentWrongTokenAndCancelledRoundCannotAdvanceOrAdmitMoreNodes() {
        var parent = parent();
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var state =
                    LoopState.prepare(
                            parent,
                            0,
                            new LoopDefinition("rounds", template(), limits(0, 10000)),
                            new LoopRequest("rounds", Values.empty(), java.util.Optional.empty()),
                            resources);
            var child = state.child();
            var before = state.snapshot();
            assertFalse(
                    state.complete(
                            new LoopState.Child(
                                    parent, 1, UUID.randomUUID(), child.path(), child.parameters()),
                            LoopStep.next(Values.empty())));
            assertFalse(
                    state.complete(
                            new LoopState.Child(
                                    parent(), 1, child.token(), child.path(), child.parameters()),
                            LoopStep.next(Values.empty())));
            assertEquals(before, state.snapshot());
            assertEquals(2, budget.snapshot(0).admittedNodes());
            state.cancel();
            var cancelled = state.snapshot();
            assertFalse(state.complete(child, LoopStep.next(Values.empty())));
            assertEquals(cancelled, state.snapshot());
            assertThrows(IllegalStateException.class, state::result);
            assertThrows(IllegalStateException.class, state::child);
            assertEquals(2, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    void wrongOwnerDepthInitialSchemaAndNodeLimitRejectBeforeAdmissionOrFactories() {
        var parent = parent();
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(parent.node().runId());
                var other = budget.run(UUID.randomUUID())) {
            resources.admitNodes(1);
            var definition = new LoopDefinition("rounds", template(), limits(2, 10000));
            var request = new LoopRequest("rounds", Values.empty(), java.util.Optional.empty());
            assertThrows(
                    InvalidLoopRequestException.class,
                    () -> LoopState.prepare(parent, 0, definition, request, other));
            assertThrows(
                    InvalidLoopRequestException.class,
                    () ->
                            LoopState.prepare(
                                    parent,
                                    0,
                                    definition,
                                    new LoopRequest(
                                            "unknown", Values.empty(), java.util.Optional.empty()),
                                    resources));
            assertThrows(
                    LoopLimitExceededException.class,
                    () -> LoopState.prepare(parent, 3, definition, request, resources));
            assertThrows(
                    LoopLimitExceededException.class,
                    () -> LoopState.prepare(parent, -1, definition, request, resources));
            var schema =
                    ActorAgentGraph.builder()
                            .inputSchema(
                                    ConfigurationSchema.of(
                                            "{\"type\":\"object\",\"required\":[\"n\"]}"))
                            .node(
                                    "body",
                                    List.of(),
                                    () -> {
                                        throw new AssertionError("Factory invoked");
                                    })
                            .build();
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            LoopState.prepare(
                                    parent,
                                    0,
                                    new LoopDefinition("rounds", schema, definition.limits()),
                                    request,
                                    resources));
            var wide =
                    ActorAgentGraph.builder()
                            .node("one", List.of(), () -> context -> {})
                            .node("two", List.of("one"), () -> context -> {})
                            .build();
            assertThrows(
                    LoopLimitExceededException.class,
                    () ->
                            LoopState.prepare(
                                    parent,
                                    0,
                                    new LoopDefinition(
                                            "rounds",
                                            wide,
                                            new LoopLimits(1, 1, 1, 10000, 1, 10000, 10000)),
                                    request,
                                    resources));
            assertEquals(1, budget.snapshot(0).admittedNodes());
            resources.seal();
            assertThrows(
                    java.util.concurrent.CancellationException.class,
                    () -> LoopState.prepare(parent, 0, definition, request, resources));
            assertEquals(1, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    void requestAndStepFreezeIndependentDefaultSlotAndResultRoundTrips() {
        var mutable = new ArrayList<>(List.of(1, 2));
        var value = new merak.core.base.ValueMap();
        value.setObject(mutable);
        value.setObject("named", mutable);
        var request = new LoopRequest("rounds", Values.from(value), java.util.Optional.empty());
        mutable.add(3);
        assertEquals(List.of(1, 2), request.initialState().defaultValue());
        assertEquals(List.of(1, 2), request.initialState().require("named", List.class));
        var step = LoopStep.finish(request.initialState(), Values.of("answer", 42));
        var parsed = LoopStep.from(step.toValues());
        assertEquals(List.of(1, 2), parsed.state().defaultValue());
        assertEquals(42, parsed.output().require("answer", Integer.class));
        var result =
                new LoopResult(
                        "rounds",
                        3,
                        parsed.state(),
                        parsed.output(),
                        List.of(
                                new LoopResult.Iteration(
                                        3, LoopStep.Action.FINISH, parsed.state())),
                        2);
        var decoded = LoopResult.from(result.toValues());
        assertEquals(3, decoded.iterations());
        assertEquals(2, decoded.droppedHistory());
        assertEquals(List.of(1, 2), decoded.state().defaultValue());
        assertThrows(UnsupportedOperationException.class, () -> decoded.history().clear());
        assertThrows(
                IllegalArgumentException.class,
                () -> new LoopResult("rounds", 3, Values.empty(), Values.empty(), List.of(), 0));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new LoopResult(
                                "rounds",
                                3,
                                Values.empty(),
                                Values.empty(),
                                List.of(
                                        new LoopResult.Iteration(
                                                1, LoopStep.Action.FINISH, Values.empty())),
                                2));
        assertThrows(
                IllegalArgumentException.class,
                () -> LoopStep.from(Values.of("loopStep", Map.of("formatVersion", 2))));
        assertThrows(
                IllegalArgumentException.class,
                () -> LoopResult.from(Values.of("loop", Map.of("formatVersion", 2))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new LoopRequest(
                                "rounds",
                                Values.of("unsafe", new Object()),
                                java.util.Optional.empty()));
    }

    @Test
    void retryCannotResetCumulativeLoopIterationsOrNodeAdmission() {
        var parent = parent();
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var definition =
                    new LoopDefinition(
                            "rounds", template(), new LoopLimits(2, 2, 3, 10000, 0, 10000, 10000));
            var first =
                    LoopState.prepare(
                            parent,
                            0,
                            definition,
                            new LoopRequest("rounds", Values.empty(), java.util.Optional.empty()),
                            resources);
            first.cancel();
            var next = new AttemptIdentity(parent.node(), 2, UUID.randomUUID(), 0, 3);
            var second =
                    LoopState.prepare(
                            next,
                            0,
                            definition,
                            new LoopRequest("rounds", Values.empty(), java.util.Optional.empty()),
                            resources);
            assertEquals(1, second.snapshot().startedIterations());
            assertEquals(2, second.snapshot().consumedIterations());
            assertEquals(2, second.snapshot().admittedNodes());
            assertThrows(
                    LoopLimitExceededException.class,
                    () -> second.complete(second.child(), LoopStep.next(Values.empty())));
            second.fail(new LoopLimitExceededException("limit"));
            assertEquals(LoopSnapshot.Phase.FAILED, second.snapshot().phase());
            assertEquals(3, budget.snapshot(0).admittedNodes());
            var third = new AttemptIdentity(parent.node(), 3, UUID.randomUUID(), 0, 4);
            assertThrows(
                    LoopLimitExceededException.class,
                    () ->
                            LoopState.prepare(
                                    third,
                                    0,
                                    definition,
                                    new LoopRequest(
                                            "rounds", Values.empty(), java.util.Optional.empty()),
                                    resources));
            assertEquals(3, budget.snapshot(0).admittedNodes());
        }
    }

    @Test
    void explicitInitialFinishRunsZeroIterationsAndCannotRegisterAfterSeal() {
        var parent = parent();
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(parent.node().runId())) {
            resources.admitNodes(1);
            var definition = new LoopDefinition("rounds", template(), limits(2, 10000));
            var request =
                    LoopRequest.finished(
                            "rounds", Values.of("initial", true), Values.of("answer", 42));
            var state = LoopState.prepare(parent, 0, definition, request, resources);
            assertEquals(1, budget.snapshot(0).admittedNodes());
            assertEquals(0, state.snapshot().startedIterations());
            assertEquals(0, state.snapshot().consumedIterations());
            var decoded = LoopResult.from(state.result().toValues());
            assertEquals(0, decoded.iterations());
            assertTrue(decoded.history().isEmpty());
            assertEquals(42, decoded.output().require("answer", Integer.class));
            assertThrows(IllegalStateException.class, state::child);
            resources.seal();
            assertThrows(
                    java.util.concurrent.CancellationException.class,
                    () -> LoopState.prepare(parent, 0, definition, request, resources));
        }
    }
}
