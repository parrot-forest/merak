package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.CompletionRejection;
import merak.api.NodeIdentity;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class ExecutionIdentityTest {
    private static ExecutionCoordinator state() {
        return new ExecutionCoordinator(
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () ->
                                        context -> {
                                            throw new AssertionError();
                                        })
                        .node(
                                "two",
                                List.of(),
                                () ->
                                        context -> {
                                            throw new AssertionError();
                                        })
                        .node(
                                "join",
                                List.of("one", "two"),
                                () ->
                                        context -> {
                                            throw new AssertionError();
                                        })
                        .build());
    }

    private static AttemptIdentity changed(
            AttemptIdentity original,
            NodeIdentity node,
            long number,
            UUID id,
            long epoch,
            long revision) {
        return new AttemptIdentity(node, number, id, epoch, revision);
    }

    private static void reject(
            ExecutionCoordinator state, AttemptIdentity attempt, CompletionRejection reason) {
        var before = state.identitySnapshot();
        var transition =
                state.complete(
                        UUID.randomUUID(),
                        attempt,
                        null,
                        null,
                        new AssertionError("must not commit"));
        assertFalse(transition.accepted());
        assertTrue(transition.terminal().isEmpty());
        assertEquals(reason, transition.rejection().orElseThrow());
        var after = state.identitySnapshot();
        assertEquals(before.revision(), after.revision());
        assertEquals(before.lastSequence() + 1, after.lastSequence());
        assertEquals(before.acceptedCompletions(), after.acceptedCompletions());
        assertEquals(before.rejected(reason) + 1, after.rejected(reason));
        assertFalse(state.isFinished());
        assertTrue(state.takeReady(2).isEmpty());
    }

    @Test
    void allIdentityDimensionsAreValidatedBeforeDataOrDependencyChanges() {
        var state = state();
        var attempts = state.takeReady(2);
        var one = attempts.get(0).attempt();
        reject(
                state,
                changed(
                        one,
                        NodeIdentity.root(UUID.randomUUID(), "one"),
                        1,
                        one.id(),
                        0,
                        one.createdRevision()),
                CompletionRejection.WRONG_RUN);
        reject(
                state,
                changed(
                        one,
                        NodeIdentity.root(one.node().runId(), "absent"),
                        1,
                        one.id(),
                        0,
                        one.createdRevision()),
                CompletionRejection.UNKNOWN_NODE);
        reject(
                state,
                changed(
                        one,
                        new NodeIdentity(one.node().runId(), "/child", "one", 0, 0),
                        1,
                        one.id(),
                        0,
                        one.createdRevision()),
                CompletionRejection.WRONG_NODE_INSTANCE);
        reject(
                state,
                changed(
                        one,
                        new NodeIdentity(one.node().runId(), "/", "one", 1, 0),
                        1,
                        one.id(),
                        0,
                        one.createdRevision()),
                CompletionRejection.WRONG_NODE_INSTANCE);
        reject(
                state,
                changed(one, one.node(), 1, one.id(), 1, one.createdRevision()),
                CompletionRejection.WRONG_OWNER_EPOCH);
        reject(
                state,
                changed(one, one.node(), 2, one.id(), 0, one.createdRevision()),
                CompletionRejection.WRONG_ATTEMPT);
        reject(
                state,
                changed(one, one.node(), 1, UUID.randomUUID(), 0, one.createdRevision()),
                CompletionRejection.WRONG_ATTEMPT);
        reject(
                state,
                changed(one, one.node(), 1, one.id(), 0, one.createdRevision() + 1),
                CompletionRejection.WRONG_ATTEMPT);
        // 并行激活推进了owner修订；完成校验使用创建修订，不能误拒先激活节点。
        assertTrue(
                state.complete(UUID.randomUUID(), one, Values.empty(), Values.empty(), null)
                        .accepted());
        assertTrue(
                state.complete(
                                UUID.randomUUID(),
                                attempts.get(1).attempt(),
                                Values.empty(),
                                Values.empty(),
                                null)
                        .accepted());
        assertEquals("join", state.takeReady(2).get(0).node().id());
    }

    @Test
    void eventReplayAndRepeatedAttemptHaveDistinctReasonsAndCannotReleaseJoinTwice() {
        var state = state();
        var activations = state.takeReady(2);
        var one = activations.get(0).attempt();
        var two = activations.get(1).attempt();
        var event = UUID.randomUUID();
        assertTrue(
                state.complete(event, one, Values.empty(), Values.of("value", 1), null).accepted());
        long revision = state.identitySnapshot().revision();
        assertEquals(
                CompletionRejection.DUPLICATE_EVENT,
                state.complete(event, one, null, null, null).rejection().orElseThrow());
        assertEquals(
                CompletionRejection.DUPLICATE_EVENT,
                state.complete(event, two, null, null, null).rejection().orElseThrow());
        assertEquals(
                CompletionRejection.DUPLICATE_COMPLETION,
                state.complete(UUID.randomUUID(), one, null, null, null).rejection().orElseThrow());
        assertEquals(revision, state.identitySnapshot().revision());
        assertTrue(state.takeReady(2).isEmpty());
        assertTrue(
                state.complete(UUID.randomUUID(), two, Values.empty(), Values.of("value", 2), null)
                        .accepted());
        var join = state.takeReady(2).get(0);
        assertEquals(2, join.inherited().require("value", Integer.class));
        var terminal =
                state.complete(
                                UUID.randomUUID(),
                                join.attempt(),
                                Values.empty(),
                                Values.of("value", 3),
                                null)
                        .terminal()
                        .orElseThrow();
        var before = state.identitySnapshot();
        assertEquals(
                CompletionRejection.TERMINAL,
                state.complete(event, two, null, null, new AssertionError())
                        .rejection()
                        .orElseThrow());
        assertEquals(before.revision(), state.identitySnapshot().revision());
        assertEquals(3, terminal.result().require("value", Integer.class));
        assertEquals(3, state.identitySnapshot().acceptedCompletions());
        assertTrue(state.takeReady(2).isEmpty());
    }

    @Test
    void rejectedTrafficDoesNotRetainEventsOrOverwriteImmutableSnapshots() {
        var state = state();
        var one = state.takeReady(2).get(0).attempt();
        var before = state.identitySnapshot();
        var wrong = changed(one, one.node(), 2, UUID.randomUUID(), 0, one.createdRevision());
        var event = UUID.randomUUID();
        for (int i = 0; i < 10_000; i++)
            state.complete(i == 0 ? event : UUID.randomUUID(), wrong, null, null, null);
        var after = state.identitySnapshot();
        assertEquals(0, after.acceptedCompletions());
        assertEquals(1, after.rejections().size());
        assertEquals(10_000, after.rejected(CompletionRejection.WRONG_ATTEMPT));
        assertEquals(before.revision(), after.revision());
        assertEquals(before.lastSequence() + 10_000, after.lastSequence());
        assertTrue(before.rejections().isEmpty());
        assertEquals(0, before.acceptedCompletions());
        assertThrows(UnsupportedOperationException.class, () -> after.rejections().clear());
        assertTrue(state.complete(event, one, Values.empty(), Values.empty(), null).accepted());
    }

    @Test
    void forgedActorStopCannotTerminateRun() {
        var state = state();
        var one = state.takeReady(2).get(0).attempt();
        var before = state.identitySnapshot();
        assertTrue(
                state.stopped(changed(one, one.node(), 2, one.id(), 0, one.createdRevision()))
                        .isEmpty());
        assertFalse(state.isFinished());
        assertEquals(before.revision(), state.identitySnapshot().revision());
        assertEquals(1, state.identitySnapshot().rejected(CompletionRejection.WRONG_ATTEMPT));
        assertTrue(state.stopped(one).isPresent());
        assertTrue(state.isFinished());
    }
}
