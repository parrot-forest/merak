package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class CleanupJournalTest {
    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "n"), 1, UUID.randomUUID(), 0, 1);
    }

    @Test
    void boundedHistoryRetainsNewestSummariesAndOldSnapshotsDoNotChange() {
        var journal = new CleanupJournal(2);
        var attempt = attempt();
        journal.record(
                attempt, CleanupDiagnostic.Phase.POST, new IllegalStateException("first"), false);
        var before = journal.snapshot();
        journal.record(
                attempt,
                CleanupDiagnostic.Phase.POST,
                new IllegalArgumentException("second"),
                true);
        journal.record(
                attempt,
                CleanupDiagnostic.Phase.ABANDONED,
                new IllegalStateException("third"),
                true);
        var after = journal.snapshot();
        assertEquals(3, after.recorded());
        assertEquals(1, after.dropped());
        assertEquals(
                List.of(2L, 3L),
                after.diagnostics().stream().map(CleanupDiagnostic::sequence).toList());
        assertEquals("second", after.diagnostics().get(0).message());
        assertEquals("", after.diagnostics().get(1).message());
        assertEquals(1, before.diagnostics().size());
        assertEquals("first", before.diagnostics().get(0).message());
        assertTrue(after.diagnostics().get(0).recordedAfterTerminal());
        assertFalse(before.diagnostics().get(0).recordedAfterTerminal());
        assertThrows(UnsupportedOperationException.class, () -> after.diagnostics().clear());
        assertThrows(IllegalArgumentException.class, () -> new CleanupJournal(0));
    }

    @Test
    void textIsBoundedAndThrowingMessageDoesNotHideTheFailureTypeOrAbandonment() {
        var journal = new CleanupJournal(4);
        var attempt = attempt();
        journal.record(
                attempt,
                CleanupDiagnostic.Phase.POST,
                new IllegalStateException("x".repeat(10000)),
                true);
        var hostile =
                new IllegalArgumentException() {
                    @Override
                    public String getMessage() {
                        throw new AssertionError("message");
                    }
                };
        journal.record(attempt, CleanupDiagnostic.Phase.POST, hostile, false);
        journal.record(attempt, CleanupDiagnostic.Phase.ABANDONED, hostile, true);
        journal.record(attempt, CleanupDiagnostic.Phase.POST, new IllegalStateException(), false);
        assertEquals(512, journal.snapshot().diagnostics().get(0).message().length());
        assertEquals(
                hostile.getClass().getName(),
                journal.snapshot().diagnostics().get(1).failureType());
        assertEquals("<message unavailable>", journal.snapshot().diagnostics().get(1).message());
        assertEquals("", journal.snapshot().diagnostics().get(2).message());
        assertEquals("", journal.snapshot().diagnostics().get(3).message());
    }

    @Test
    @Timeout(10)
    void concurrentWritersKeepOneTotalOrderAndExactDropCount() throws Exception {
        var journal = new CleanupJournal(7);
        var pool = Executors.newFixedThreadPool(8);
        var attempt = attempt();
        try {
            var jobs = new ArrayList<Future<?>>();
            for (int i = 0; i < 8; i++)
                jobs.add(
                        pool.submit(
                                () -> {
                                    for (int j = 0; j < 100; j++)
                                        journal.record(
                                                attempt,
                                                CleanupDiagnostic.Phase.POST,
                                                new IllegalStateException(),
                                                true);
                                }));
            for (var job : jobs) job.get();
            var snapshot = journal.snapshot();
            assertEquals(800, snapshot.recorded());
            assertEquals(793, snapshot.dropped());
            assertEquals(7, snapshot.diagnostics().size());
            assertEquals(
                    List.of(794L, 795L, 796L, 797L, 798L, 799L, 800L),
                    snapshot.diagnostics().stream().map(CleanupDiagnostic::sequence).toList());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @Timeout(10)
    void retainedSnapshotDoesNotKeepTheThrowableOrItsBusinessPayload() throws Exception {
        var journal = new CleanupJournal(2);
        var queue = new ReferenceQueue<Object>();
        var references = recordPayload(journal, queue);
        var snapshot = journal.snapshot();
        assertEquals("post", snapshot.diagnostics().get(0).message());
        for (int i = 0;
                i < 30 && references.stream().anyMatch(reference -> reference.get() != null);
                i++) {
            System.gc();
            queue.remove(100);
        }
        assertTrue(
                references.stream().allMatch(reference -> reference.get() == null),
                "Summaries must not retain Throwable or payload");
        assertEquals(1, snapshot.diagnostics().size());
    }

    private static List<WeakReference<Object>> recordPayload(
            CleanupJournal journal, ReferenceQueue<Object> queue) {
        var payload = new Object();
        class PayloadFailure extends RuntimeException {
            private final Object retained;

            PayloadFailure(Object retained) {
                super("post");
                this.retained = retained;
            }
        }
        var failure = new PayloadFailure(payload);
        journal.record(attempt(), CleanupDiagnostic.Phase.POST, failure, true);
        return List.of(new WeakReference<>(payload, queue), new WeakReference<>(failure, queue));
    }
}
