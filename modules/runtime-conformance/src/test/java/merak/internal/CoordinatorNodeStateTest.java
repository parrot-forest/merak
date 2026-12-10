package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class CoordinatorNodeStateTest {
    @Test
    void asyncWaitingReleasesSchedulingSlotsOnceAndOldAttemptsCannotDiscountNewWork() {
        var state =
                new ExecutionCoordinator(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), () -> context -> fail())
                                .node("b", List.of(), () -> context -> fail())
                                .node("c", List.of(), () -> context -> fail())
                                .node("d", List.of(), () -> context -> fail())
                                .build());
        var a = state.takeReady(1).get(0).attempt();
        assertTrue(state.started(a));
        assertFalse(state.hasReady(1));
        assertTrue(state.waiting(a, NodeState.ASYNC_WAIT));
        var snapshot = state.identitySnapshot();
        assertFalse(state.waiting(a, NodeState.ASYNC_WAIT));
        assertEquals(snapshot, state.identitySnapshot());
        var b = state.takeReady(1).get(0).attempt();
        assertFalse(state.hasReady(1));
        assertTrue(state.started(b));
        assertTrue(state.waiting(b, NodeState.ASYNC_WAIT));
        assertTrue(state.hasReady(1));
        assertTrue(state.waiting(a, NodeState.RUNNING));
        assertFalse(state.hasReady(1));
        assertTrue(state.retry(UUID.randomUUID(), a).accepted());
        assertTrue(state.hasReady(1));
        assertFalse(state.waiting(a, NodeState.ASYNC_WAIT));
        var c = state.takeReady(1).get(0).attempt();
        assertTrue(state.started(c));
        assertFalse(state.hasReady(1));
        assertTrue(state.waiting(c, NodeState.ASYNC_WAIT));
        assertTrue(
                state.complete(UUID.randomUUID(), b, Values.empty(), Values.empty(), null)
                        .accepted());
        assertTrue(state.hasReady(1));
        assertFalse(state.waiting(b, NodeState.ASYNC_WAIT));
        state.terminate(MerakJobResult.Status.CANCELLED, null);
        assertFalse(state.hasReady(1));
        assertFalse(state.waiting(c, NodeState.RUNNING));
    }

    private static ExecutionCoordinator state() {
        return new ExecutionCoordinator(
                ActorAgentGraph.builder()
                        .node("first", List.of(), () -> context -> fail("No task may run here"))
                        .node(
                                "last",
                                List.of("first"),
                                () -> context -> fail("No task may run here"))
                        .build());
    }

    @Test
    void retryCreatesNewAttemptAndRejectsOldMessagesWithoutPublishingFailedContribution() {
        var state = state();
        assertEquals(NodeState.READY, state.nodeSnapshot("first").state());
        assertEquals(NodeState.PENDING, state.nodeSnapshot("last").state());
        var first = state.takeReady(1).get(0).attempt();
        var event = UUID.randomUUID();
        assertTrue(state.retry(event, first).accepted());
        var failed = state.nodeSnapshot("first");
        assertEquals(NodeState.RETRY_WAIT, failed.state());
        assertEquals(AttemptState.FAILED, failed.latestAttempt().orElseThrow().state());
        assertTrue(state.takeReady(1).isEmpty());
        assertEquals(NodeState.PENDING, state.nodeSnapshot("last").state());
        assertEquals(
                CompletionRejection.DUPLICATE_EVENT,
                state.retry(event, first).rejection().orElseThrow());
        assertEquals(
                CompletionRejection.DUPLICATE_COMPLETION,
                state.complete(UUID.randomUUID(), first, null, null, null)
                        .rejection()
                        .orElseThrow());
        assertTrue(state.releaseRetry(first));
        assertFalse(state.releaseRetry(first));
        var second = state.takeReady(1).get(0);
        assertEquals(2, second.attempt().number());
        assertNotEquals(first.id(), second.attempt().id());
        assertTrue(second.inherited().asMap().isEmpty());
        assertTrue(second.inputs().isEmpty());
        assertFalse(state.releaseRetry(first));
        assertFalse(state.started(first));
        assertEquals(
                CompletionRejection.WRONG_ATTEMPT,
                state.complete(
                                UUID.randomUUID(),
                                first,
                                Values.of("wrong", 1),
                                Values.of("wrong", 1),
                                null)
                        .rejection()
                        .orElseThrow());
        assertTrue(
                state.complete(
                                UUID.randomUUID(),
                                second.attempt(),
                                Values.of("ok", 2),
                                Values.of("ok", 2),
                                null)
                        .accepted());
        var last = state.takeReady(1).get(0);
        assertEquals(Values.of("ok", 2), last.inherited());
        assertFalse(last.inherited().asMap().containsKey("wrong"));
        var terminal =
                state.complete(
                                UUID.randomUUID(),
                                last.attempt(),
                                Values.empty(),
                                Values.empty(),
                                null)
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertEquals(NodeState.SUCCEEDED, state.nodeSnapshot("first").state());
        assertEquals(AttemptState.FAILED, failed.latestAttempt().orElseThrow().state());
        assertEquals(2, state.nodeSnapshot("first").attemptsStarted());
    }

    @Test
    void cancellationDuringBackoffPreservesFailedAttemptAndCannotRestartIt() {
        var state = state();
        var attempt = state.takeReady(1).get(0).attempt();
        state.retry(UUID.randomUUID(), attempt);
        state.terminate(
                MerakJobResult.Status.CANCELLED, new java.util.concurrent.CancellationException());
        assertEquals(NodeState.CANCELLED, state.nodeSnapshot("first").state());
        assertEquals(
                AttemptState.FAILED,
                state.nodeSnapshot("first").latestAttempt().orElseThrow().state());
        assertEquals(NodeState.CANCELLED, state.nodeSnapshot("last").state());
        assertFalse(state.releaseRetry(attempt));
        assertTrue(state.takeReady(1).isEmpty());
        assertFalse(state.started(attempt));
    }

    @Test
    void eventWaitAndAsyncWaitDoNotCommitOrReleaseDependencies() {
        var state = state();
        var attempt = state.takeReady(1).get(0).attempt();
        assertEquals(NodeState.QUEUED, state.nodeSnapshot("first").state());
        assertTrue(state.started(attempt));
        assertFalse(state.started(attempt));
        assertTrue(state.waiting(attempt, NodeState.ASYNC_WAIT));
        assertEquals(NodeState.ASYNC_WAIT, state.nodeSnapshot("first").state());
        assertTrue(state.takeReady(1).isEmpty());
        assertTrue(state.waiting(attempt, NodeState.RUNNING));
        assertTrue(state.waiting(attempt, NodeState.WAITING_EVENT));
        state.terminate(
                MerakJobResult.Status.TIMED_OUT, new java.util.concurrent.TimeoutException());
        assertEquals(NodeState.TIMED_OUT, state.nodeSnapshot("first").state());
        assertEquals(
                AttemptState.TIMED_OUT,
                state.nodeSnapshot("first").latestAttempt().orElseThrow().state());
        assertEquals(NodeState.TIMED_OUT, state.nodeSnapshot("last").state());
        assertFalse(state.waiting(attempt, NodeState.RUNNING));
    }
}
