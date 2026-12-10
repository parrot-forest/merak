package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class BranchCoordinatorTest {
    private static java.util.function.Supplier<Task> forbidden() {
        return () -> {
            throw new AssertionError("Coordinator invoked a business factory");
        };
    }

    private static ActorAgentGraph diamond(JoinPolicy join) {
        return ActorAgentGraph.builder()
                .controlledNode(
                        "root",
                        List.of(),
                        NodeControls.branch(Map.of("yes", "left", "no", "right")),
                        forbidden())
                .node("left", List.of("root"), forbidden())
                .node("right", List.of("root"), forbidden())
                .controlledNode(
                        "join", List.of("left", "right"), NodeControls.join(join), forbidden())
                .build();
    }

    private static ExecutionCoordinator.Transition success(
            ExecutionCoordinator state, ExecutionCoordinator.Activation activation, int value) {
        return state.complete(
                UUID.randomUUID(),
                activation.attempt(),
                Values.of("value", value),
                Values.of("value", value),
                null);
    }

    @Test
    void eitherDiamondBranchEndsTheUnselectedPathAndAllTerminalJoinRunsOnce() {
        for (String selected : List.of("yes", "no")) {
            var state = new ExecutionCoordinator(diamond(JoinPolicy.ALL_TERMINAL));
            var root = state.takeReady(2).get(0);
            var event = UUID.randomUUID();
            assertTrue(
                    state.complete(
                                    event,
                                    root.attempt(),
                                    Values.empty(),
                                    Values.empty(),
                                    null,
                                    Optional.of(Set.of(selected)))
                            .accepted());
            assertEquals(
                    CompletionRejection.DUPLICATE_EVENT,
                    state.complete(event, root.attempt(), null, null, null)
                            .rejection()
                            .orElseThrow());
            assertEquals(
                    CompletionRejection.DUPLICATE_COMPLETION,
                    state.complete(UUID.randomUUID(), root.attempt(), null, null, null)
                            .rejection()
                            .orElseThrow());
            var chosen = state.takeReady(2);
            assertEquals(1, chosen.size());
            String taken = selected.equals("yes") ? "left" : "right";
            String skipped = taken.equals("left") ? "right" : "left";
            assertEquals(taken, chosen.get(0).node().id());
            assertEquals(NodeState.SKIPPED, state.nodeSnapshot(skipped).state());
            assertEquals(0, state.nodeSnapshot(skipped).attemptsStarted());
            success(state, chosen.get(0), 42);
            var join = state.takeReady(2).get(0);
            assertEquals("join", join.node().id());
            assertEquals(Set.of(taken), join.inputs().keySet());
            assertEquals(NodeState.SKIPPED, join.inputOutcomes().get(skipped).state());
            assertEquals(42, join.inherited().require("value", Integer.class));
            assertEquals(
                    MerakJobResult.Status.SUCCEEDED,
                    success(state, join, 42).terminal().orElseThrow().status());
            assertEquals(3, state.identitySnapshot().acceptedCompletions());
            assertTrue(state.takeReady(2).isEmpty());
        }
    }

    @Test
    void noSelectedExitsRecursivelySkipAllSuccessJoinAndTerminateWithoutMoreAttempts() {
        var state = new ExecutionCoordinator(diamond(JoinPolicy.ALL_SUCCESS));
        var root = state.takeReady(1).get(0);
        var terminal =
                state.complete(
                                UUID.randomUUID(),
                                root.attempt(),
                                Values.empty(),
                                Values.of("root", 1),
                                null,
                                Optional.of(Set.of()))
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertEquals(Set.of("root"), terminal.outputs().keySet());
        for (String skipped : List.of("left", "right", "join")) {
            assertEquals(NodeState.SKIPPED, state.nodeSnapshot(skipped).state());
            assertEquals(0, state.nodeSnapshot(skipped).attemptsStarted());
        }
        assertEquals(1, state.identitySnapshot().acceptedCompletions());
    }

    @Test
    @Timeout(10)
    void fiveThousandRecursiveSkippedNodesDoNotUseTheJavaCallStack() {
        var builder =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "root",
                                List.of(),
                                NodeControls.branch(Map.of("next", "n0")),
                                forbidden());
        for (int i = 0; i < 5000; i++)
            builder.node("n" + i, List.of(i == 0 ? "root" : "n" + (i - 1)), forbidden());
        var state = new ExecutionCoordinator(builder.build());
        var root = state.takeReady(1).get(0);
        var terminal =
                state.complete(
                                UUID.randomUUID(),
                                root.attempt(),
                                Values.empty(),
                                Values.empty(),
                                null,
                                Optional.of(Set.of()))
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertEquals(NodeState.SKIPPED, state.nodeSnapshot("n4999").state());
        assertEquals(1, state.identitySnapshot().acceptedCompletions());
        assertEquals(0, state.nodeSnapshot("n4999").attemptsStarted());
    }

    @Test
    void allTerminalDoesNotBypassFailFastAndEveryOutgoingFailureEdgeMustBeDeclared() {
        for (boolean another : List.of(false, true)) {
            var builder =
                    ActorAgentGraph.builder()
                            .node("source", List.of(), forbidden())
                            .controlledNode(
                                    "handler",
                                    List.of("source"),
                                    new NodeControls(
                                            Map.of(),
                                            JoinPolicy.ALL_TERMINAL,
                                            another ? Set.of("source") : Set.of()),
                                    forbidden());
            if (another) builder.node("unhandled", List.of("source"), forbidden());
            var state = new ExecutionCoordinator(builder.build());
            var source = state.takeReady(1).get(0);
            var cause = new IllegalArgumentException("body");
            var terminal =
                    state.complete(
                                    UUID.randomUUID(),
                                    source.attempt(),
                                    Values.empty(),
                                    Values.empty(),
                                    cause)
                            .terminal()
                            .orElseThrow();
            assertSame(cause, terminal.cause());
            assertEquals(MerakJobResult.Status.FAILED, terminal.status());
            assertEquals(0, state.nodeSnapshot("handler").attemptsStarted());
        }
    }

    @Test
    void explicitFailureHandlerGetsNoFailedValuesAndMayCompleteTheRunSuccessfully() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), forbidden())
                        .controlledNode(
                                "handler",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("source")),
                                forbidden())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = state.takeReady(1).get(0);
        assertTrue(
                state.complete(
                                UUID.randomUUID(),
                                source.attempt(),
                                Values.of("bad", 999),
                                Values.of("bad", 999),
                                new IllegalArgumentException("expected"))
                        .terminal()
                        .isEmpty());
        var handler = state.takeReady(1).get(0);
        assertTrue(handler.inputs().isEmpty());
        assertEquals(NodeState.FAILED, handler.inputOutcomes().get("source").state());
        assertEquals(
                IllegalArgumentException.class.getName(),
                handler.inputOutcomes().get("source").failureType().orElseThrow());
        var terminal = success(state, handler, 42).terminal().orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertTrue(terminal.result().get("bad").isEmpty());
        assertEquals(Set.of("handler"), terminal.outputs().keySet());
    }

    @Test
    void anySuccessFreezesTheFirstAcceptedWinnerEvenIfAnotherSourceCompletesBeforeDispatch() {
        for (String first : List.of("a", "b")) {
            var graph =
                    ActorAgentGraph.builder()
                            .node("a", List.of(), forbidden())
                            .node("b", List.of(), forbidden())
                            .controlledNode(
                                    "join",
                                    List.of("a", "b"),
                                    NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                    forbidden())
                            .build();
            var state = new ExecutionCoordinator(graph);
            var ready = state.takeReady(2);
            var winner =
                    ready.stream()
                            .filter(node -> node.node().id().equals(first))
                            .findFirst()
                            .orElseThrow();
            var other =
                    ready.stream()
                            .filter(node -> !node.node().id().equals(first))
                            .findFirst()
                            .orElseThrow();
            success(state, winner, 42);
            assertFalse(state.isFinished());
            success(state, other, 999);
            var join = state.takeReady(2).get(0);
            assertEquals(Optional.of(first), join.joinWinner());
            assertEquals(Set.of(first), join.inputs().keySet());
            assertEquals(NodeState.PENDING, join.inputOutcomes().get(other.node().id()).state());
            assertEquals(42, join.inherited().require("value", Integer.class));
            assertEquals(42, join.inputs().get(first).require("value", Integer.class));
            assertEquals(
                    MerakJobResult.Status.SUCCEEDED,
                    success(state, join, 42).terminal().orElseThrow().status());
        }
    }

    @Test
    void invalidRoutingSelectionDoesNotMutateCoordinatorState() {
        var state = new ExecutionCoordinator(diamond(JoinPolicy.ALL_SUCCESS));
        var root = state.takeReady(1).get(0);
        var before = state.identitySnapshot();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        state.complete(
                                UUID.randomUUID(),
                                root.attempt(),
                                Values.empty(),
                                Values.empty(),
                                null,
                                Optional.of(Set.of("unknown"))));
        assertEquals(before, state.identitySnapshot());
        assertEquals(NodeState.QUEUED, state.nodeSnapshot("root").state());
        assertTrue(
                state.complete(
                                UUID.randomUUID(),
                                root.attempt(),
                                Values.empty(),
                                Values.empty(),
                                null,
                                Optional.of(Set.of("yes")))
                        .accepted());
    }

    @Test
    void retryBudgetExpiryCanEnterAnExplicitFailureHandlerWithoutIssuingAnotherAttempt() {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("retry", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored -> {
                                    throw new AssertionError("factory");
                                });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(1),
                                Set.of(RetryPolicy.FailureKind.FAILURE)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "source",
                                List.of(),
                                policy,
                                registry.bind(descriptor.reference(), Values.empty()))
                        .controlledNode(
                                "handler",
                                List.of("source"),
                                new NodeControls(
                                        Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("source")),
                                forbidden())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = state.takeReady(1).get(0);
        assertTrue(state.retry(UUID.randomUUID(), source.attempt()).accepted());
        assertTrue(
                state.retryExpired(
                                source.attempt(),
                                new java.util.concurrent.TimeoutException("budget"))
                        .isEmpty());
        var handler = state.takeReady(1).get(0);
        assertEquals(NodeState.TIMED_OUT, handler.inputOutcomes().get("source").state());
        assertEquals(
                MerakJobResult.Status.SUCCEEDED,
                success(state, handler, 42).terminal().orElseThrow().status());
        assertEquals(1, state.nodeSnapshot("source").attemptsStarted());
    }
}
