package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.LoopLimits;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;
import static org.junit.jupiter.api.Assertions.*;

class DeferredResourceRestoreTest {
    private static Values recoveryImage(UUID id) {
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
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
    void recoveryRecordPreflightIsLocalAndLegacyDataIsRecountedBeforeGlobalAdmission() {
        var id = UUID.randomUUID();
        var image = recoveryImage(id);
        var data = new LinkedHashMap<>(image.asMap());
        data.remove("recoveryRecords");
        data.put("formatVersion", 1);
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var other = global.run(UUID.randomUUID())) {
            other.admitAttempt();
            var before = global.snapshot(0);
            try (var invalid = global.run(id)) {
                invalid.restoreDeferred(image);
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> invalid.restoreRecoveryRecords(1, false));
                assertEquals(before, global.snapshot(0));
            }
            assertEquals(before, global.snapshot(0));
            try (var restored = global.run(id)) {
                restored.restoreDeferred(Values.copyOf(data));
                restored.restoreRecoveryRecords(2, true);
                assertEquals(before, global.snapshot(0));
                restored.admitRestored();
                assertEquals(5, global.snapshot(0).retainedAttemptRecords());
                assertEquals(2, restored.recoveryRecords());
                assertEquals(3, CheckpointValues.number(restored.checkpoint(), "formatVersion"));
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
                    MerakConfigurator.builder()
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
                restored.restoreRecoveryRecords(2, false);
                assertThrows(RejectedExecutionException.class, restored::admitRestored);
                assertEquals(before.admittedNodes(), global.snapshot(0).admittedNodes());
                assertEquals(
                        before.retainedAttemptRecords(),
                        global.snapshot(0).retainedAttemptRecords());
                assertEquals(before.activeEventWaits(), global.snapshot(0).activeEventWaits());
                other.close();
                restored.restoreDeferred(image);
                restored.restoreRecoveryRecords(2, false);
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
                        with(image, "recoveryRecords", 0),
                        with(image, "recoveryRecords", -1),
                        with(image, "unknown", true),
                        with(image, "formatVersion", 2));
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var other = global.run(UUID.randomUUID())) {
            other.admitAttempt();
            var before = global.snapshot(0);
            for (var row : invalid)
                try (var restored = global.run(id)) {
                    assertThrows(
                            InvalidCheckpointException.class, () -> restored.restoreDeferred(row));
                    assertEquals(before, global.snapshot(0));
                }
        }
    }

    private static Values image(UUID id) {
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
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
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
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
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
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
        var config = MerakConfigurator.builder().maxNodesPerRun(3).maxAdmittedNodes(3).build();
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
