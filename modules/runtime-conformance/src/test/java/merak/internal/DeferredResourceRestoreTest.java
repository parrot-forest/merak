package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.LoopLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import static org.junit.jupiter.api.Assertions.*;

class DeferredResourceRestoreTest {
    private static Values recoveryImage(UUID id) {
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var source = global.run(id)) {
            source.admitNodes(1);
            source.admitAttempt();
            source.admitAttempt();
            source.resizeRecoveryRecords(2);
            source.acquireEventWait();
            return source.checkpoint();
        }
    }

    private static Values with(Values value, String key, Object next) {
        var data = new LinkedHashMap<>(value.asMap());
        data.put(key, next);
        return Values.copyOf(data);
    }

    @Test
    void recoveryRecordPreflightIsLocalAndOlderDataIsRejectedBeforeGlobalAdmission() {
        var id = UUID.randomUUID();
        var image = recoveryImage(id);
        var data = new LinkedHashMap<>(image.asMap());
        data.remove("recoveryRecords");
        data.put("formatVersion", 1);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID())) {
            other.admitAttempt();
            var before = global.snapshot(0);
            try (var invalid = global.run(id)) {
                invalid.restoreDeferred(image);
                assertThrows(
                        InvalidCheckpointException.class, () -> invalid.restoreRecoveryRecords(1));
                assertEquals(before, global.snapshot(0));
            }
            assertEquals(before, global.snapshot(0));
            try (var old = global.run(id)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> old.restoreDeferred(Values.copyOf(data)));
                assertEquals(before, global.snapshot(0));
            }
            try (var restored = global.run(id)) {
                restored.restoreDeferred(image);
                restored.restoreRecoveryRecords(2);
                assertEquals(before, global.snapshot(0));
                restored.admitRestored();
                assertEquals(5, global.snapshot(0).retainedAttemptRecords());
                assertEquals(2, restored.recoveryRecords());
                assertEquals(5, CheckpointValues.number(restored.checkpoint(), "formatVersion"));
            }
            assertEquals(1, global.snapshot(0).retainedAttemptRecords());
        }
    }

    @Test
    void failureAtExtraRecordsOrLaterEventAdmissionRollsBackEveryReservation() {
        for (boolean eventFailure : new boolean[] {false, true}) {
            var id = UUID.randomUUID();
            var image = recoveryImage(id);
            var config =
                    merak.RuntimeTestConfiguration.builder()
                            .maxAttemptsPerRun(2)
                            .maxRetainedAttemptRecords(eventFailure ? 8 : 4)
                            .maxEventWaits(1)
                            .build();
            try (var global = new RuntimeResourceBudget(config);
                    var other = global.run(UUID.randomUUID());
                    var restored = global.run(id)) {
                other.admitNodes(1);
                other.admitAttempt();
                other.acquireEventWait();
                var before = global.snapshot(0);
                restored.restoreDeferred(image);
                restored.restoreRecoveryRecords(2);
                assertThrows(RejectedExecutionException.class, restored::admitRestored);
                assertEquals(before.admittedNodes(), global.snapshot(0).admittedNodes());
                assertEquals(
                        before.retainedAttemptRecords(),
                        global.snapshot(0).retainedAttemptRecords());
                assertEquals(before.activeEventWaits(), global.snapshot(0).activeEventWaits());
                other.close();
                restored.restoreDeferred(image);
                restored.restoreRecoveryRecords(2);
                restored.admitRestored();
                assertEquals(4, global.snapshot(0).retainedAttemptRecords());
                assertEquals(1, global.snapshot(0).activeEventWaits());
            }
        }
    }

    @Test
    void missingInvalidOrUnknownRecoveryFieldsAreRejectedWithoutTouchingOtherRuns() {
        var id = UUID.randomUUID();
        var image = recoveryImage(id);
        var missing = new LinkedHashMap<>(image.asMap());
        missing.remove("recoveryRecords");
        var invalid =
                List.of(
                        Values.copyOf(missing),
                        with(image, "recoveryRecords", -1),
                        with(image, "unknown", true),
                        with(image, "formatVersion", 2));
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID())) {
            other.admitAttempt();
            var before = global.snapshot(0);
            for (var row : invalid)
                try (var restored = global.run(id)) {
                    assertThrows(
                            InvalidCheckpointException.class, () -> restored.restoreDeferred(row));
                    assertEquals(before, global.snapshot(0));
                }
            try (var mismatched = global.run(id)) {
                mismatched.restoreDeferred(with(image, "recoveryRecords", 0));
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> mismatched.restoreRecoveryRecords(2));
                assertEquals(before, global.snapshot(0));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 6, Integer.MAX_VALUE})
    void unsupportedResourceFormatsCannotTakeOrReleaseAnotherRunsCapacity(int version) {
        var id = UUID.randomUUID();
        var image = recoveryImage(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID());
                var restored = global.run(id)) {
            other.admitNodes(2);
            other.admitAttempt();
            var before = global.snapshot(0);
            var failure =
                    assertThrows(
                            InvalidCheckpointException.class,
                            () -> restored.restoreDeferred(with(image, "formatVersion", version)));
            assertEquals(InvalidCheckpointException.Reason.DATA, failure.reason());
            assertEquals(before, global.snapshot(0));
            restored.close();
            assertEquals(before, global.snapshot(0));
        }
    }

    @Test
    void zeroRecoveryAndReservationCountersMustBeExplicitlySavedAndRestored() {
        var id = UUID.randomUUID();
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var source = global.run(id)) {
            source.admitNodes(1);
            var image = source.checkpoint();
            assertEquals(5, CheckpointValues.number(image, "formatVersion"));
            assertEquals(0, CheckpointValues.number(image, "reservedNodes"));
            assertEquals(0, CheckpointValues.number(image, "recoveryRecords"));
            assertFalse(CheckpointValues.flag(image, "evolutionUsed"));
            source.close();
            for (var field : List.of("reservedNodes", "recoveryRecords", "evolutionUsed")) {
                var missing = new LinkedHashMap<>(image.asMap());
                missing.remove(field);
                try (var invalid = global.run(id)) {
                    assertThrows(
                            InvalidCheckpointException.class,
                            () -> invalid.restoreDeferred(Values.copyOf(missing)));
                    assertEquals(0, global.snapshot(0).admittedNodes());
                }
            }
            try (var restored = global.run(id)) {
                restored.restoreDeferred(image);
                restored.restoreRecoveryRecords(0);
                restored.admitRestored();
                assertEquals(image, restored.checkpoint());
                assertEquals(1, global.snapshot(0).admittedNodes());
            }
            assertEquals(0, global.snapshot(0).admittedNodes());
        }
    }

    private static Values image(UUID id) {
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var source = global.run(id)) {
            source.admitNodes(1);
            source.admitAttempt();
            source.acquireEventWait();
            source.admitLoopIteration(
                    NodeIdentity.root(id, "loop"), "rounds", LoopLimits.defaults(), 2);
            return source.checkpoint();
        }
    }

    @Test
    void preflightReadsLoopMetadataWithoutTakingGlobalCapacityAndAdmitsOnlyAfterValidation() {
        var id = UUID.randomUUID();
        var image = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var restored = global.run(id)) {
            restored.restoreDeferred(image);
            assertEquals(0, global.snapshot(0).admittedNodes());
            assertEquals(0, global.snapshot(0).retainedAttemptRecords());
            assertEquals(0, global.snapshot(0).activeEventWaits());
            assertEquals(
                    new RunResources.LoopAdmission(1, 2),
                    restored.loopAdmission(NodeIdentity.root(id, "loop"), "rounds"));
            var release = restored.claimRestoredEventWait();
            assertThrows(IllegalStateException.class, restored::checkpoint);
            restored.admitRestored();
            assertEquals(3, global.snapshot(0).admittedNodes());
            assertEquals(1, global.snapshot(0).retainedAttemptRecords());
            assertEquals(1, global.snapshot(0).activeEventWaits());
            release.run();
            release.run();
            assertEquals(0, global.snapshot(0).activeEventWaits());
        }
    }

    @Test
    void failedPreflightCloseCannotReleaseAnotherRunsCapacity() {
        var id = UUID.randomUUID();
        var image = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var other = global.run(UUID.randomUUID())) {
            other.admitNodes(2);
            other.admitAttempt();
            other.acquireEventWait();
            try (var invalid = global.run(id)) {
                invalid.restoreDeferred(image);
            }
            assertEquals(2, global.snapshot(0).admittedNodes());
            assertEquals(1, global.snapshot(0).retainedAttemptRecords());
            assertEquals(1, global.snapshot(0).activeEventWaits());
        }
    }

    @Test
    void finalAdmissionFailureRollsBackAndAllowsARealRetryAfterCapacityBecomesAvailable() {
        var id = UUID.randomUUID();
        var image = image(id);
        var config =
                merak.RuntimeTestConfiguration.builder()
                        .maxNodesPerRun(3)
                        .maxAdmittedNodes(3)
                        .build();
        try (var global = new RuntimeResourceBudget(config);
                var other = global.run(UUID.randomUUID());
                var restored = global.run(id)) {
            other.admitNodes(1);
            restored.restoreDeferred(image);
            assertEquals(1, global.snapshot(0).admittedNodes());
            assertThrows(RejectedExecutionException.class, restored::admitRestored);
            assertEquals(1, global.snapshot(0).admittedNodes());
            assertEquals(0, global.snapshot(0).retainedAttemptRecords());
            other.close();
            restored.restoreDeferred(image);
            restored.admitRestored();
            assertEquals(3, global.snapshot(0).admittedNodes());
            assertEquals(1, global.snapshot(0).activeEventWaits());
        }
    }
}
