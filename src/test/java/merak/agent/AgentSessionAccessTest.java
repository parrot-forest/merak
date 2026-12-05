package merak.agent;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentSessionAccessTest {
    private static final String CONTRACT = "a".repeat(64);
    private static final AgentLimits LIMITS = AgentLimits.defaults();

    private static final class Access implements TaskStateAccess {
        TaskStateSnapshot current;
        boolean terminal;
        int writes;
        CompletableFuture<Update> pending;

        Access(boolean sealed, boolean terminal) {
            var session = new AgentSessionState(CONTRACT, LIMITS, List.of());
            if (sealed) session.close();
            current = new TaskStateSnapshot(7, session.checkpoint());
            this.terminal = terminal;
        }

        @Override
        public boolean isTerminalReconciliation() {
            return terminal;
        }

        @Override
        public CompletionStage<TaskStateSnapshot> read(String key) {
            return CompletableFuture.completedStage(current);
        }

        @Override
        public CompletionStage<Update> compareAndSet(String key, long expected, Values next) {
            assertEquals(current.revision(), expected);
            writes++;
            pending = new CompletableFuture<>();
            return pending;
        }

        AgentSessionAccess ledger() {
            return new AgentSessionAccess(this, CONTRACT, LIMITS, List.of());
        }
    }

    @Test
    void repeatedTerminalCleanupOfSealedSessionDoesNotWriteOrAdvanceRevision() {
        var access = new Access(true, true);
        var before = access.current;
        var result =
                access.ledger()
                        .update(
                                state -> {
                                    state.close();
                                    return Values.empty();
                                })
                        .toCompletableFuture();
        assertTrue(result.isDone());
        assertEquals(7, result.join().revision());
        assertTrue(result.join().usage().sealed());
        assertEquals(0, access.writes);
        assertSame(before, access.current);
    }

    @Test
    void ordinaryUnchangedTransitionStillWaitsForCommitConfirmation() {
        var access = new Access(false, false);
        var result = access.ledger().update(state -> Values.empty()).toCompletableFuture();
        assertFalse(result.isDone());
        assertEquals(1, access.writes);
        access.pending.complete(
                new TaskStateAccess.Update(true, new TaskStateSnapshot(8, access.current.data())));
        assertEquals(8, result.join().revision());
    }

    @Test
    void terminalCleanupOfUnsealedSessionCommitsTheSeal() {
        var access = new Access(false, true);
        var result = access.ledger().update(state -> Values.empty()).toCompletableFuture();
        assertFalse(result.isDone());
        assertEquals(1, access.writes);
        var sealed = new AgentSessionState(CONTRACT, LIMITS, List.of());
        sealed.close();
        access.pending.complete(
                new TaskStateAccess.Update(true, new TaskStateSnapshot(8, sealed.checkpoint())));
        assertEquals(8, result.join().revision());
        assertTrue(result.join().usage().sealed());
    }

    @Test
    void cleanupRacingFinalizationReusesConfirmedSealAfterConflict() {
        var access = new Access(false, false);
        var result =
                access.ledger()
                        .update(
                                state -> {
                                    state.close();
                                    return Values.empty();
                                })
                        .toCompletableFuture();
        assertFalse(result.isDone());
        access.terminal = true;
        var sealed = new AgentSessionState(CONTRACT, LIMITS, List.of());
        sealed.close();
        access.current = new TaskStateSnapshot(8, sealed.checkpoint());
        access.pending.complete(new TaskStateAccess.Update(false, access.current));
        assertTrue(result.isDone());
        assertEquals(8, result.join().revision());
        assertEquals(1, access.writes);
    }

    @Test
    void failedTerminalReadCannotBecomeAReceipt() {
        var failure = new IllegalStateException("stale owner");
        var access =
                new TaskStateAccess() {
                    @Override
                    public boolean isTerminalReconciliation() {
                        return true;
                    }

                    @Override
                    public CompletionStage<TaskStateSnapshot> read(String key) {
                        return CompletableFuture.failedStage(failure);
                    }

                    @Override
                    public CompletionStage<Update> compareAndSet(
                            String key, long expected, Values next) {
                        throw new AssertionError();
                    }
                };
        var result =
                new AgentSessionAccess(access, CONTRACT, LIMITS, List.of())
                        .update(state -> Values.empty())
                        .toCompletableFuture();
        assertSame(failure, assertThrows(CompletionException.class, result::join).getCause());
    }
}
