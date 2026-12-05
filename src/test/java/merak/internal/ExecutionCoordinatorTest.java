package merak.internal;

import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.Values;
import merak.api.AttemptIdentity;
import merak.api.NodeIdentity;
import merak.api.CompletionRejection;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

class ExecutionCoordinatorTest {
    private static final Supplier<Task> NEVER_CONSTRUCT =
            () -> {
                throw new AssertionError("Coordinator must not construct user tasks");
            };

    private static ActorAgentGraph diamond() {
        return ActorAgentGraph.builder()
                .node("root", List.of(), NEVER_CONSTRUCT)
                .node("right", List.of("root"), NEVER_CONSTRUCT)
                .node("left", List.of("root"), NEVER_CONSTRUCT)
                .node("join", List.of("left", "right"), NEVER_CONSTRUCT)
                .build();
    }

    private static AttemptIdentity attempt(ExecutionCoordinator state, String id) {
        return state.attempt(id)
                .orElseGet(
                        () ->
                                new AttemptIdentity(
                                        NodeIdentity.root(state.identitySnapshot().runId(), id),
                                        1,
                                        UUID.randomUUID(),
                                        0,
                                        1));
    }

    private static ExecutionCoordinator.Transition complete(
            ExecutionCoordinator state,
            String id,
            Values output,
            Values result,
            Throwable failure) {
        return state.complete(UUID.randomUUID(), attempt(state, id), output, result, failure);
    }

    @Test
    void dependenciesInputsAndResultsUseTheirOwnStableOrders() {
        var state = new ExecutionCoordinator(diamond());
        assertEquals(
                List.of("root"),
                state.takeReady(2).stream().map(item -> item.node().id()).toList());
        assertTrue(
                complete(state, "root", Values.of("root", 1), Values.of("n", 1), null)
                        .terminal()
                        .isEmpty());
        assertEquals(
                List.of("right", "left"),
                state.takeReady(2).stream().map(item -> item.node().id()).toList());
        complete(state, "left", Values.of("left", 3), Values.of("n", 3), null);
        assertTrue(state.takeReady(2).isEmpty());
        complete(state, "right", Values.of("right", 2), Values.of("n", 2), null);
        var join = state.takeReady(2).get(0);
        assertEquals(List.of("left", "right"), List.copyOf(join.inputs().keySet()));
        assertEquals(3, join.inherited().require("n", Integer.class));
        assertThrows(UnsupportedOperationException.class, () -> join.inputs().clear());
        var terminal =
                complete(state, "join", Values.empty(), Values.of("n", 4), null)
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertEquals(
                List.of("root", "right", "left", "join"), List.copyOf(terminal.outputs().keySet()));
        assertEquals(4, terminal.result().require("n", Integer.class));
        assertThrows(UnsupportedOperationException.class, () -> terminal.outputs().clear());
        assertTrue(state.isFinished());
        assertTrue(state.takeReady(10).isEmpty());
    }

    @Test
    void duplicateUnknownAndUnstartedCompletionsDoNotReleaseDependencies() {
        var state = new ExecutionCoordinator(diamond());
        assertEquals(
                CompletionRejection.UNKNOWN_NODE,
                complete(state, "unknown", null, null, new IllegalStateException())
                        .rejection()
                        .orElseThrow());
        assertEquals(
                CompletionRejection.NOT_RUNNING,
                complete(state, "join", null, null, null).rejection().orElseThrow());
        state.takeReady(2);
        complete(state, "root", Values.empty(), Values.empty(), null);
        assertEquals(
                CompletionRejection.DUPLICATE_COMPLETION,
                complete(state, "root", null, null, null).rejection().orElseThrow());
        assertTrue(state.stopped(attempt(state, "root")).isEmpty());
        assertTrue(state.stopped(attempt(state, "unknown")).isEmpty());
        assertEquals(2, state.takeReady(2).size());
        assertFalse(state.isFinished());
    }

    @Test
    void failureKeepsOnlySuccessfulContributionsAndPublishesOneTerminal() {
        var state = new ExecutionCoordinator(diamond());
        state.takeReady(2);
        complete(state, "root", Values.of("root", 1), Values.of("partial", 1), null);
        state.takeReady(2);
        var failure = new IllegalStateException("left failed");
        var terminal = complete(state, "left", null, null, failure).terminal().orElseThrow();
        assertSame(failure, terminal.cause());
        assertEquals(MerakJobResult.Status.FAILED, terminal.status());
        assertEquals(List.of("root"), List.copyOf(terminal.outputs().keySet()));
        assertEquals(Values.of("partial", 1), terminal.result());
        assertEquals(
                CompletionRejection.TERMINAL,
                complete(state, "right", Values.empty(), Values.of("late", 2), null)
                        .rejection()
                        .orElseThrow());
        assertTrue(
                state.terminate(MerakJobResult.Status.CANCELLED, new CancellationException())
                        .isEmpty());
        assertTrue(state.stopped(attempt(state, "right")).isEmpty());
        assertTrue(state.takeReady(2).isEmpty());
    }

    @Test
    void cancellationAndUnexpectedNodeStopCannotBeOverwrittenByLateSuccess() {
        var state = new ExecutionCoordinator(diamond());
        state.takeReady(1);
        assertEquals(
                MerakJobResult.Status.FAILED,
                state.stopped(attempt(state, "root")).orElseThrow().status());
        assertEquals(
                CompletionRejection.TERMINAL,
                complete(state, "root", null, null, null).rejection().orElseThrow());
        var cancelled = new ExecutionCoordinator(diamond());
        assertEquals(
                MerakJobResult.Status.CANCELLED,
                cancelled
                        .terminate(MerakJobResult.Status.CANCELLED, new CancellationException())
                        .orElseThrow()
                        .status());
        assertTrue(cancelled.takeReady(2).isEmpty());
    }

    @Test
    void windowsBoundActivationAndInvalidTerminalRequestsDoNotMutateState() {
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 100; i++) builder.node("node" + i, List.of(), NEVER_CONSTRUCT);
        var state = new ExecutionCoordinator(builder.build());
        assertTrue(state.takeReady(0).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> state.takeReady(-1));
        assertThrows(
                IllegalStateException.class,
                () -> state.terminate(MerakJobResult.Status.SUCCEEDED, null));
        assertThrows(NullPointerException.class, () -> state.terminate(null, null));
        assertFalse(state.isFinished());
        assertEquals(4, state.takeReady(4).size());
        assertTrue(state.takeReady(4).isEmpty());
        complete(state, "node0", Values.empty(), Values.empty(), null);
        assertEquals(
                List.of("node4"),
                state.takeReady(4).stream().map(item -> item.node().id()).toList());
    }

    @Test
    void defaultOnlyContributionSurvivesEmptyNodesAndUnrelatedResultsStayExcluded() {
        var graph =
                ActorAgentGraph.builder()
                        .node("leaf", List.of("middle"), NEVER_CONSTRUCT)
                        .node("unrelated", List.of(), NEVER_CONSTRUCT)
                        .node("root", List.of(), NEVER_CONSTRUCT)
                        .node("middle", List.of("root"), NEVER_CONSTRUCT)
                        .build();
        var state = new ExecutionCoordinator(graph);
        state.takeReady(3);
        complete(state, "unrelated", Values.empty(), Values.of("foreign", 99), null);
        var defaultOnly = new merak.core.base.ValueMap();
        defaultOnly.setObject(42);
        complete(state, "root", Values.empty(), Values.from(defaultOnly), null);
        var middle = state.takeReady(1).get(0);
        assertEquals(0, middle.inherited().size());
        assertEquals(42, middle.inherited().defaultValue());
        complete(state, "middle", Values.empty(), Values.empty(), null);
        var leaf = state.takeReady(1).get(0);
        assertEquals(42, leaf.inherited().defaultValue());
        assertEquals(0, leaf.inherited().size());
        var failure = new IllegalStateException("failed contribution must stay private");
        var terminal =
                complete(state, "leaf", Values.of("bad", 1), Values.of("bad", 1), failure)
                        .terminal()
                        .orElseThrow();
        assertSame(failure, terminal.cause());
        assertEquals(Values.of("foreign", 99).asMap(), terminal.result().asMap());
        assertEquals(42, terminal.result().defaultValue());
    }

    @Test
    void randomCompletionOrdersPreserveAncestorOnlyDeclarationOrderedMerges() {
        for (int seed = 0; seed < 10; seed++) {
            var random = new java.util.Random(seed);
            var order = new java.util.ArrayList<Integer>();
            for (int i = 0; i < 48; i++) order.add(i);
            java.util.Collections.shuffle(order, random);
            var builder = ActorAgentGraph.builder();
            for (int index : order) {
                var dependencies = new java.util.ArrayList<String>();
                for (int i = 0; i < index; i++)
                    if (random.nextInt(7) == 0) dependencies.add("v" + i);
                builder.node("v" + index, dependencies, NEVER_CONSTRUCT);
            }
            var graph = builder.build();
            var results = new java.util.LinkedHashMap<String, Values>();
            for (String id : graph.nodes().keySet()) {
                int i = Integer.parseInt(id.substring(1));
                var values = new merak.core.base.ValueMap();
                if (i % 4 == 1 || i % 4 == 3) values.setObject("shared", i);
                if (i % 4 >= 2) values.setObject(i);
                results.put(id, Values.from(values));
            }
            var state = new ExecutionCoordinator(graph);
            var active = new java.util.ArrayList<ExecutionCoordinator.Activation>();
            while (!state.isFinished()) {
                active.addAll(state.takeReady(8));
                assertFalse(active.isEmpty());
                var activation = active.remove(random.nextInt(active.size()));
                var ancestors = new java.util.HashSet<String>();
                var queue = new java.util.ArrayDeque<>(activation.node().dependencies());
                while (!queue.isEmpty()) {
                    String id = queue.remove();
                    if (ancestors.add(id)) queue.addAll(graph.nodes().get(id).dependencies());
                }
                assertEquals(
                        Values.mergeAll(
                                results.entrySet().stream()
                                        .filter(entry -> ancestors.contains(entry.getKey()))
                                        .map(java.util.Map.Entry::getValue)
                                        .toList()),
                        activation.inherited(),
                        "seed=" + seed);
                var transition =
                        state.complete(
                                UUID.randomUUID(),
                                activation.attempt(),
                                Values.empty(),
                                results.get(activation.node().id()),
                                null);
                assertTrue(transition.accepted());
                transition
                        .terminal()
                        .ifPresent(
                                terminal -> {
                                    assertEquals(
                                            MerakJobResult.Status.SUCCEEDED, terminal.status());
                                    assertEquals(
                                            Values.mergeAll(results.values()), terminal.result());
                                });
            }
            assertTrue(active.isEmpty());
        }
    }

    @Test
    void retryBudgetExpiryHasTheSameTerminalForBackoffAndReadyResourceWait() {
        for (boolean released : List.of(false, true)) {
            var state =
                    new ExecutionCoordinator(
                            ActorAgentGraph.builder()
                                    .node("n", List.of(), NEVER_CONSTRUCT)
                                    .build());
            var attempt = state.takeReady(1).get(0).attempt();
            assertTrue(state.retry(UUID.randomUUID(), attempt).accepted());
            if (released) assertTrue(state.releaseRetry(attempt));
            var before = state.identitySnapshot();
            assertThrows(NullPointerException.class, () -> state.retryExpired(attempt, null));
            assertEquals(before, state.identitySnapshot());
            var failure =
                    new merak.api.AttemptTimeoutException(
                            attempt, merak.api.AttemptTimeoutException.Phase.RETRY_BUDGET);
            var terminal = state.retryExpired(attempt, failure).orElseThrow();
            assertSame(failure, terminal.cause());
            assertEquals(MerakJobResult.Status.FAILED, terminal.status());
            assertEquals(merak.api.NodeState.TIMED_OUT, state.nodeSnapshot("n").state());
            assertEquals(
                    merak.api.AttemptState.FAILED,
                    state.nodeSnapshot("n").latestAttempt().orElseThrow().state());
            assertTrue(state.takeReady(1).isEmpty());
            assertFalse(state.releaseRetry(attempt));
            assertTrue(state.retryExpired(attempt, failure).isEmpty());
        }
    }
}
