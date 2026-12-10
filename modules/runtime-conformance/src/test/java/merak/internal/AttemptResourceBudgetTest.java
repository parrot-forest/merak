package merak.internal;

import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class AttemptResourceBudgetTest {
    @Test
    void recoveryExecutionsUseTheSameGlobalCapacityWithoutConsumingLogicalAttempts() {
        try (var budget = budget(2, 5);
                var a = budget.run(UUID.randomUUID());
                var b = budget.run(UUID.randomUUID())) {
            a.admitAttempt();
            a.admitAttempt();
            a.resizeRecoveryRecords(2);
            b.admitAttempt();
            assertEquals(5, budget.snapshot(0).retainedAttemptRecords());
            assertThrows(RejectedExecutionException.class, () -> a.resizeRecoveryRecords(3));
            assertEquals(2, a.recoveryRecords());
            assertThrows(RejectedExecutionException.class, b::admitAttempt);
            assertThrows(RejectedExecutionException.class, a::admitAttempt);
            a.resizeRecoveryRecords(1);
            b.admitAttempt();
            assertEquals(5, budget.snapshot(0).retainedAttemptRecords());
            var image = a.checkpoint();
            assertEquals(2, CheckpointValues.number(image, "attemptRecords"));
            assertEquals(1, CheckpointValues.number(image, "recoveryRecords"));
            assertEquals(5, CheckpointValues.number(image, "formatVersion"));
            a.seal();
            assertThrows(CancellationException.class, () -> a.resizeRecoveryRecords(2));
            a.close();
            a.close();
            assertEquals(2, budget.snapshot(0).retainedAttemptRecords());
            b.close();
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        }
    }

    @Test
    void releasingAdditionalRecordsKeepsTheSingleFormatAndClosedBudgetStillReleasesThem() {
        try (var budget = budget(1, 4);
                var run = budget.run(UUID.randomUUID())) {
            run.admitAttempt();
            run.resizeRecoveryRecords(3);
            run.resizeRecoveryRecords(0);
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "formatVersion"));
            run.resizeRecoveryRecords(2);
            budget.close();
            assertThrows(RejectedExecutionException.class, () -> run.resizeRecoveryRecords(3));
            assertThrows(IllegalArgumentException.class, () -> run.resizeRecoveryRecords(-1));
            run.close();
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        }
    }

    @Test
    @Timeout(10)
    void concurrentRecoveryReservationsCompeteWithOtherRunsLogicalRecords() throws Exception {
        try (var budget = budget(1, 7)) {
            var runs = new ArrayList<RunResources>();
            var pool = Executors.newFixedThreadPool(6);
            var start = new CountDownLatch(1);
            var accepted = new AtomicInteger();
            try {
                for (int i = 0; i < 6; i++) {
                    var run = budget.run(UUID.randomUUID());
                    run.admitAttempt();
                    runs.add(run);
                }
                var work = new ArrayList<Future<?>>();
                for (var run : runs)
                    work.add(
                            pool.submit(
                                    () -> {
                                        try {
                                            start.await();
                                            try {
                                                run.resizeRecoveryRecords(1);
                                                accepted.incrementAndGet();
                                            } catch (RejectedExecutionException expected) {
                                            }
                                        } catch (InterruptedException failure) {
                                            throw new AssertionError(failure);
                                        }
                                    }));
                start.countDown();
                for (var task : work) task.get(5, TimeUnit.SECONDS);
                assertEquals(1, accepted.get());
                assertEquals(7, budget.snapshot(0).retainedAttemptRecords());
                assertEquals(5, budget.snapshot(0).attemptAdmissionRejections());
            } finally {
                pool.shutdownNow();
                runs.forEach(RunResources::close);
            }
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        }
    }

    private static RuntimeResourceBudget budget(int perRun, int total) {
        return new RuntimeResourceBudget(
                merak.RuntimeTestConfiguration.builder()
                        .maxAttemptsPerRun(perRun)
                        .maxRetainedAttemptRecords(total)
                        .build());
    }

    @Test
    void perRunAndGlobalReservationsAreCumulativeUntilRunCloseAndRejectionDoesNotConsumeCapacity() {
        try (var budget = budget(2, 3);
                var a = budget.run(UUID.randomUUID());
                var b = budget.run(UUID.randomUUID())) {
            a.admitAttempt();
            a.admitAttempt();
            assertThrows(RejectedExecutionException.class, a::admitAttempt);
            assertEquals(2, budget.snapshot(0).retainedAttemptRecords());
            b.admitAttempt();
            assertThrows(RejectedExecutionException.class, b::admitAttempt);
            assertEquals(3, budget.snapshot(0).retainedAttemptRecords());
            assertEquals(2, budget.snapshot(0).attemptAdmissionRejections());
            a.seal();
            assertThrows(CancellationException.class, a::admitAttempt);
            assertEquals(3, budget.snapshot(0).retainedAttemptRecords());
            a.close();
            a.close();
            assertEquals(1, budget.snapshot(0).retainedAttemptRecords());
            b.admitAttempt();
            assertEquals(2, budget.snapshot(0).retainedAttemptRecords());
        }
    }

    @Test
    void closedBudgetRejectsAdmissionButAllowsIdempotentRunRelease() {
        var budget = budget(3, 3);
        var run = budget.run(UUID.randomUUID());
        run.admitAttempt();
        budget.close();
        assertThrows(RejectedExecutionException.class, run::admitAttempt);
        assertEquals(1, budget.snapshot(0).retainedAttemptRecords());
        run.close();
        run.close();
        assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        assertThrows(IllegalArgumentException.class, () -> budget.resizeAttemptRecords(1, 0));
        assertThrows(IllegalArgumentException.class, () -> budget.resizeAttemptRecords(0, -1));
    }

    @Test
    void integerBoundaryRejectsBeforeOverflowAndConfigurationsMustBePositive() {
        try (var budget = budget(Integer.MAX_VALUE, Integer.MAX_VALUE)) {
            budget.resizeAttemptRecords(0, Integer.MAX_VALUE);
            assertThrows(
                    RejectedExecutionException.class,
                    () -> budget.resizeAttemptRecords(Integer.MAX_VALUE, 1L + Integer.MAX_VALUE));
            assertEquals(Integer.MAX_VALUE, budget.snapshot(0).retainedAttemptRecords());
            budget.resizeAttemptRecords(Integer.MAX_VALUE, 0);
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .maxAttemptsPerRun(0)
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .maxRetainedAttemptRecords(0)
                                .build()
                                .validate());
    }

    @Test
    @Timeout(10)
    void concurrentRunsCannotExceedTotalRecordCapacityAndAllClosePathsRelease() throws Exception {
        try (var budget = budget(100, 7)) {
            var runs = new ArrayList<RunResources>();
            var pool = Executors.newFixedThreadPool(12);
            var accepted = new AtomicInteger();
            var gate = new CountDownLatch(1);
            var jobs = new ArrayList<Future<?>>();
            try {
                for (int i = 0; i < 12; i++) {
                    var run = budget.run(UUID.randomUUID());
                    runs.add(run);
                    jobs.add(
                            pool.submit(
                                    () -> {
                                        try {
                                            gate.await();
                                            for (int j = 0; j < 10; j++) {
                                                try {
                                                    run.admitAttempt();
                                                    accepted.incrementAndGet();
                                                } catch (RejectedExecutionException expected) {
                                                }
                                            }
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    }));
                }
                gate.countDown();
                for (var job : jobs) job.get();
                assertEquals(7, accepted.get());
                assertEquals(7, budget.snapshot(0).retainedAttemptRecords());
                assertEquals(113, budget.snapshot(0).attemptAdmissionRejections());
            } finally {
                pool.shutdownNow();
                runs.forEach(RunResources::close);
            }
            assertEquals(0, budget.snapshot(0).retainedAttemptRecords());
        }
    }
}
