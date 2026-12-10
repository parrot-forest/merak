package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import static org.junit.jupiter.api.Assertions.*;

class ExpansionReservationRestoreTest {
    @Test
    void aZeroCostPatchCanAttachAnEmptyReservationWithExplicitZeroCounters() {
        var id = UUID.randomUUID();
        Values image;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(1);
            run.reserveExpansionNodes(0);
            image = run.checkpoint();
            assertEquals(5, CheckpointValues.number(image, "formatVersion"));
        }
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.restoreDeferred(image);
            var pending = run.claimRestoredExpansionNodes(0);
            run.admitRestored();
            pending.commit();
            pending.close();
            assertEquals(1, global.snapshot(0).admittedNodes());
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "formatVersion"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reservationsAndTheirReleaseUseTheSameFormatWithOrWithoutGraphEvolution(boolean evolving) {
        var id = UUID.randomUUID();
        Values image;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(1);
            if (evolving)
                run.evolutionBudget()
                        .validate(
                                merak.graph.GraphEvolutionLimits.defaults(),
                                new AttemptIdentity(
                                        new NodeIdentity(id, "/", "planner", 0, 0),
                                        1,
                                        UUID.randomUUID(),
                                        0,
                                        1),
                                0,
                                "a".repeat(64),
                                EvolutionBudget.ValidationKind.PREPARE);
            run.reserveExpansionNodes(1);
            image = run.checkpoint();
            assertEquals(5, CheckpointValues.number(image, "formatVersion"));
            assertEquals(0, CheckpointValues.number(image, "recoveryRecords"));
        }
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.restoreDeferred(image);
            var pending = run.claimRestoredExpansionNodes(1);
            run.admitRestored();
            assertEquals(2, global.snapshot(0).admittedNodes());
            pending.close();
            assertEquals(1, global.snapshot(0).admittedNodes());
            var released = run.checkpoint();
            assertEquals(5, CheckpointValues.number(released, "formatVersion"));
            assertEquals(0, CheckpointValues.number(released, "reservedNodes"));
            assertEquals(0, CheckpointValues.number(released, "recoveryRecords"));
            assertEquals(evolving, released.get("evolution").isPresent());
        }
    }

    private static Values image(UUID id) {
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(2);
            run.admitAttempt();
            run.resizeRecoveryRecords(2);
            run.acquireEventWait();
            run.reserveExpansionNodes(3);
            run.reserveExpansionNodes(2);
            return run.checkpoint();
        }
    }

    private static Values with(Values image, String key, Object value) {
        var fields = new LinkedHashMap<>(image.asMap());
        fields.put(key, value);
        return Values.copyOf(fields);
    }

    @Test
    void snapshotRetainsPendingNodesSeparatelyWithoutConvertingThemToAdmittedWork() {
        var id = UUID.randomUUID();
        var image = image(id);
        assertEquals(5, CheckpointValues.number(image, "formatVersion"));
        assertEquals(2, CheckpointValues.number(image, "nodes"));
        assertEquals(5, CheckpointValues.number(image, "reservedNodes"));
        assertEquals(2, CheckpointValues.number(image, "recoveryRecords"));
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID());
                var run = global.run(id)) {
            other.admitNodes(1);
            var before = global.snapshot(0);
            run.restoreDeferred(image);
            var first = run.claimRestoredExpansionNodes(3);
            var second = run.claimRestoredExpansionNodes(2);
            assertThrows(IllegalStateException.class, () -> run.claimRestoredExpansionNodes(1));
            assertEquals(before, global.snapshot(0));
            assertThrows(IllegalStateException.class, first::commit);
            run.admitRestored();
            assertEquals(8, global.snapshot(0).admittedNodes());
            first.commit();
            assertThrows(java.util.concurrent.CancellationException.class, first::commit);
            first.close();
            assertEquals(8, global.snapshot(0).admittedNodes());
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "nodes"));
            assertEquals(2, CheckpointValues.number(run.checkpoint(), "reservedNodes"));
            second.close();
            second.close();
            assertEquals(6, global.snapshot(0).admittedNodes());
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "formatVersion"));
            run.close();
            first.close();
            second.close();
            assertEquals(1, global.snapshot(0).admittedNodes());
        }
    }

    @Test
    void everyRestoredReservationMustBeAttachedBeforeGlobalAdmission() {
        var id = UUID.randomUUID();
        var image = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.restoreDeferred(image);
            run.claimRestoredExpansionNodes(3);
            assertThrows(IllegalStateException.class, run::admitRestored);
            assertEquals(0, global.snapshot(0).admittedNodes());
            run.claimRestoredExpansionNodes(2);
            run.admitRestored();
            assertEquals(7, global.snapshot(0).admittedNodes());
        }
    }

    @Test
    void abandoningPreflightAndLateHandlesCannotReleaseAnotherRunsQuota() {
        var id = UUID.randomUUID();
        var image = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID());
                var run = global.run(id)) {
            other.admitNodes(4);
            other.admitAttempt();
            var before = global.snapshot(0);
            run.restoreDeferred(image);
            var first = run.claimRestoredExpansionNodes(3);
            var second = run.claimRestoredExpansionNodes(2);
            first.close();
            assertEquals(before, global.snapshot(0));
            run.close();
            second.close();
            assertThrows(java.util.concurrent.CancellationException.class, second::commit);
            assertEquals(before, global.snapshot(0));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"nodes", "attempts", "events"})
    void failedAdmissionRollsBackAllChargesAndFencesOldHandlesBeforeRetry(String failure) {
        var id = UUID.randomUUID();
        var image = image(id);
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .maxNodesPerRun(7)
                        .maxAdmittedNodes(failure.equals("nodes") ? 7 : 16)
                        .maxAttemptsPerRun(2)
                        .maxRetainedAttemptRecords(failure.equals("attempts") ? 3 : 16)
                        .maxEventWaits(1)
                        .build();
        try (var global = new RuntimeResourceBudget(config);
                var other = global.run(UUID.randomUUID());
                var run = global.run(id)) {
            other.admitNodes(1);
            if (failure.equals("attempts")) other.admitAttempt();
            if (failure.equals("events")) other.acquireEventWait();
            var before = global.snapshot(0);
            run.restoreDeferred(image);
            var first = run.claimRestoredExpansionNodes(3);
            var second = run.claimRestoredExpansionNodes(2);
            assertThrows(RejectedExecutionException.class, run::admitRestored);
            assertEquals(before.admittedNodes(), global.snapshot(0).admittedNodes());
            assertEquals(
                    before.retainedAttemptRecords(), global.snapshot(0).retainedAttemptRecords());
            assertEquals(before.activeEventWaits(), global.snapshot(0).activeEventWaits());
            other.close();
            run.restoreDeferred(image);
            var current = run.claimRestoredExpansionNodes(5);
            run.admitRestored();
            first.close();
            second.close();
            assertThrows(java.util.concurrent.CancellationException.class, first::commit);
            assertEquals(7, global.snapshot(0).admittedNodes());
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "reservedNodes"));
            current.commit();
            assertEquals(7, CheckpointValues.number(run.checkpoint(), "nodes"));
            assertEquals(5, CheckpointValues.number(run.checkpoint(), "formatVersion"));
        }
    }

    @Test
    void missingInvalidDowngradedOrOverflowingReservationDataIsRejectedLocally() {
        var id = UUID.randomUUID();
        var image = image(id);
        var missing = new LinkedHashMap<>(image.asMap());
        missing.remove("reservedNodes");
        var missingRecovery = new LinkedHashMap<>(image.asMap());
        missingRecovery.remove("recoveryRecords");
        var invalid =
                List.of(
                        Values.copyOf(missing),
                        Values.copyOf(missingRecovery),
                        with(image, "reservedNodes", -1),
                        with(image, "reservedNodes", Integer.MAX_VALUE),
                        with(image, "reservedNodes", "5"),
                        with(image, "formatVersion", 3),
                        with(image, "unexpected", 1));
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID())) {
            other.admitNodes(2);
            var before = global.snapshot(0);
            for (var candidate : invalid)
                try (var run = global.run(id)) {
                    assertThrows(
                            InvalidCheckpointException.class, () -> run.restoreDeferred(candidate));
                    assertEquals(before, global.snapshot(0));
                }
        }
    }

    @Test
    void anExplicitZeroReservationCannotSatisfyAWorkflowThatRequiresFivePendingNodes() {
        var id = UUID.randomUUID();
        var image = with(image(id), "reservedNodes", 0);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID());
                var restored = global.run(id)) {
            other.admitNodes(2);
            var before = global.snapshot(0);
            restored.restoreDeferred(image);
            assertThrows(
                    IllegalStateException.class, () -> restored.claimRestoredExpansionNodes(5));
            assertEquals(before, global.snapshot(0));
        }
    }

    @Test
    void sealedAndClosedRunsCannotCommitReservationsAndReleaseEachChargeOnlyOnce() {
        var id = UUID.randomUUID();
        var image = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.restoreDeferred(image);
            var first = run.claimRestoredExpansionNodes(3);
            var second = run.claimRestoredExpansionNodes(2);
            run.admitRestored();
            run.seal();
            assertThrows(java.util.concurrent.CancellationException.class, first::commit);
            first.close();
            assertEquals(4, global.snapshot(0).admittedNodes());
            run.close();
            second.close();
            assertThrows(java.util.concurrent.CancellationException.class, second::commit);
            assertEquals(0, global.snapshot(0).admittedNodes());
            assertEquals(0, global.snapshot(0).retainedAttemptRecords());
            assertEquals(0, global.snapshot(0).activeEventWaits());
        }
    }
}
