package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionBudgetCheckpointTest {
    private static final GraphEvolutionLimits LIMITS =
            new GraphEvolutionLimits(100, 5, 5, 8, 1, 10, 10, 100, 1, 3);

    private static AttemptIdentity source(UUID runId) {
        return new AttemptIdentity(
                new NodeIdentity(runId, "/", "planner", 0, 0), 1, UUID.randomUUID(), 0, 1);
    }

    @Test
    void oneFormatRequiresExplicitSourcesAndHoldCountsForEveryLedgerShape() {
        var source = source(UUID.randomUUID());
        for (boolean proposal : List.of(false, true)) {
            for (boolean validation : List.of(false, true)) {
                for (int holds : List.of(0, 2)) {
                    var budget = new EvolutionBudget();
                    if (proposal) budget.propose(LIMITS, 20);
                    if (validation)
                        budget.validate(
                                LIMITS,
                                source,
                                0,
                                "a".repeat(64),
                                EvolutionBudget.ValidationKind.PREPARE);
                    budget.recordHoldIssues(holds);
                    var image = budget.checkpoint();
                    assertEquals(4, CheckpointValues.number(image, "formatVersion"));
                    assertEquals(holds, CheckpointValues.number(image, "holdIssues"));
                    assertEquals(
                            validation ? 1 : 0,
                            CheckpointValues.list(image, "validationSources").size());
                    var restored = EvolutionBudget.restore(image);
                    assertEquals(image, restored.checkpoint());
                    restored.recordHoldIssues(holds + 1);
                    assertEquals(holds + 1, restored.holdIssues());
                    assertThrows(
                            IllegalStateException.class, () -> restored.recordHoldIssues(holds));
                    for (String field : List.of("validationSources", "holdIssues")) {
                        var incomplete = new LinkedHashMap<>(image.asMap());
                        incomplete.remove(field);
                        assertThrows(
                                InvalidCheckpointException.class,
                                () -> EvolutionBudget.restore(Values.copyOf(incomplete)),
                                field);
                    }
                    for (int version : List.of(1, 2, 3, 5)) {
                        assertEquals(
                                InvalidCheckpointException.Reason.DATA,
                                assertThrows(
                                                InvalidCheckpointException.class,
                                                () ->
                                                        EvolutionBudget.restore(
                                                                with(
                                                                        image,
                                                                        "formatVersion",
                                                                        version)))
                                        .reason());
                    }
                }
            }
        }
    }

    @Test
    void sourcedPreparationValidationsKeepTheirOrderAcrossProposalsAndRestoration()
            throws Exception {
        var source = source(UUID.randomUUID());
        var budget = new EvolutionBudget();
        var limits = GraphEvolutionLimits.defaults();
        budget.validate(limits, source, 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
        budget.propose(limits, 20);
        budget.validate(limits, source, 1, "b".repeat(64), EvolutionBudget.ValidationKind.STOP);
        var image = budget.checkpoint();
        assertEquals(4, CheckpointValues.number(image, "formatVersion"));
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var restored =
                EvolutionBudget.restore(
                        CheckpointValues.object(
                                mapper.readValue(
                                        mapper.writeValueAsBytes(image.asMap()), Map.class)));
        assertEquals(budget.validationSources(), restored.validationSources());
        assertTrue(restored.accountedValidations());
        assertEquals(
                List.of(1L, 3L),
                restored.validationSources().stream()
                        .map(EvolutionBudget.Validation::ordinal)
                        .toList());
        assertThrows(
                UnsupportedOperationException.class, () -> restored.validationSources().clear());
        restored.validate(limits, source, 1, "b".repeat(64), EvolutionBudget.ValidationKind.STOP);
        assertEquals(4, restored.validationSources().get(2).ordinal());
        assertEquals(4, CheckpointValues.number(restored.checkpoint(), "validations"));
        assertEquals(2, budget.validationSources().size());
        assertEquals(3, CheckpointValues.number(image, "validations"));
    }

    @Test
    void aRejectedOrMalformedSourcedValidationDoesNotPublishAnAuditRecordOrConsumeBudget() {
        var source = source(UUID.randomUUID());
        var budget = new EvolutionBudget();
        budget.validate(LIMITS, source, 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
        var before = budget.checkpoint();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        budget.validate(
                                LIMITS,
                                source,
                                -1,
                                "a".repeat(64),
                                EvolutionBudget.ValidationKind.PREPARE));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        budget.validate(
                                LIMITS, source, 0, "bad", EvolutionBudget.ValidationKind.PREPARE));
        assertEquals(before, budget.checkpoint());
        budget.validate(LIMITS, source, 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
        budget.validate(LIMITS, source, 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
        var full = budget.checkpoint();
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.validate(
                                LIMITS,
                                source,
                                0,
                                "a".repeat(64),
                                EvolutionBudget.ValidationKind.PREPARE));
        assertEquals(full, budget.checkpoint());
    }

    @Test
    void malformedSourcedAuditIsRejectedBeforeResourceAdmissionAndDoesNotPoisonAValidRestore() {
        var id = UUID.randomUUID();
        Values image;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(1);
            run.admitAttempt();
            var budget = run.evolutionBudget();
            budget.validate(
                    GraphEvolutionLimits.defaults(),
                    source(id),
                    0,
                    "a".repeat(64),
                    EvolutionBudget.ValidationKind.PREPARE);
            budget.validate(
                    GraphEvolutionLimits.defaults(),
                    source(id),
                    0,
                    "b".repeat(64),
                    EvolutionBudget.ValidationKind.STOP);
            image = run.checkpoint();
        }
        var ledger = CheckpointValues.object(CheckpointValues.get(image, "evolution"));
        var rows = CheckpointValues.list(ledger, "validationSources");
        var row = CheckpointValues.object(rows.get(0));
        var badLedgers = new ArrayList<Values>();
        for (var entry :
                Map.<String, Object>of(
                                "ordinal",
                                0,
                                "topologyRevision",
                                -1,
                                "policyHash",
                                "invalid",
                                "kind",
                                "UNKNOWN",
                                "unexpected",
                                true)
                        .entrySet())
            badLedgers.add(
                    with(
                            ledger,
                            "validationSources",
                            List.of(
                                    with(row, entry.getKey(), entry.getValue()).asMap(),
                                    rows.get(1))));
        badLedgers.add(with(ledger, "validationSources", List.of()));
        badLedgers.add(with(ledger, "validationSources", List.of(rows.get(0))));
        badLedgers.add(with(ledger, "validationSources", List.of(rows.get(0), rows.get(0))));
        badLedgers.add(with(ledger, "validationSources", List.of(rows.get(1), rows.get(0))));
        badLedgers.add(with(ledger, "validations", 3));
        badLedgers.add(with(ledger, "formatVersion", 1));
        var missing = new LinkedHashMap<>(ledger.asMap());
        missing.remove("validationSources");
        badLedgers.add(Values.copyOf(missing));
        for (var bad : badLedgers)
            try (var global =
                            new RuntimeResourceBudget(
                                    merak.RuntimeTestConfiguration.builder().build());
                    var recovered = global.run(id)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> recovered.restore(with(image, "evolution", bad.asMap())));
                assertEquals(0, global.snapshot(0).admittedNodes());
                assertEquals(0, global.snapshot(0).retainedAttemptRecords());
                assertTrue(recovered.evolutionUsageView().get().isEmpty());
                recovered.restore(image);
                assertEquals(
                        2, recovered.evolutionUsageView().get().orElseThrow().validationAttempts());
            }
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void resourceCheckpointMustNotForgetCommittedEvolutionCostsOrReopenConsumedOperationBudget(
            GraphEvolutionMode mode) throws Exception {
        var id = UUID.randomUUID();
        Values image;
        GraphEvolutionUsage expected;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(3);
            run.admitAttempt();
            var budget = run.evolutionBudget();
            budget.propose(LIMITS, 100);
            budget.apply(budget.candidate(LIMITS, new GraphStructureCost(5, 4, 2), mode, 1, 7));
            budget.validate(
                    LIMITS, source(id), 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
            run.publishEvolutionUsage();
            expected = run.evolutionUsageView().get().orElseThrow();
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            image =
                    CheckpointValues.object(
                            mapper.readValue(
                                    mapper.writeValueAsBytes(run.checkpoint().asMap()), Map.class));
        }
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var recovered = global.run(id)) {
            recovered.restore(image);
            assertEquals(
                    Optional.of(expected),
                    recovered.evolutionUsageView().get(),
                    "Recovery must not reset the cumulative evolution ledger");
            assertThrows(
                    GraphEvolutionException.class,
                    () -> recovered.evolutionBudget().propose(LIMITS, 1));
            assertEquals(3, global.snapshot(0).admittedNodes());
            assertEquals(1, global.snapshot(0).retainedAttemptRecords());
            recovered.close();
            var sealed = recovered.evolutionUsageView().get().orElseThrow();
            assertEquals(expected.generatedNodes(), sealed.generatedNodes());
            assertEquals(expected.proposedOperations(), sealed.proposedOperations());
            assertTrue(sealed.sealed());
            assertEquals(0, global.snapshot(0).admittedNodes());
        }
    }

    private static Values with(Values original, String name, Object value) {
        var data = new LinkedHashMap<>(original.asMap());
        data.put(name, value);
        return Values.copyOf(data);
    }

    private static Values image(UUID id) {
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(3);
            run.admitAttempt();
            run.admitAttempt();
            run.acquireEventWait();
            run.acquireEventWait();
            var budget = run.evolutionBudget();
            budget.propose(LIMITS, 100);
            budget.apply(
                    budget.candidate(
                            LIMITS,
                            new GraphStructureCost(5, 4, 2),
                            GraphEvolutionMode.REWRITE_SELF,
                            1,
                            7));
            budget.validate(
                    LIMITS, source(id), 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
            return run.checkpoint();
        }
    }

    static java.util.stream.Stream<Arguments> invalidCounters() {
        return java.util.stream.Stream.of(
                Arguments.of("formatVersion", 2),
                Arguments.of("validations", -1),
                Arguments.of("validations", 0),
                Arguments.of("validations", (long) Integer.MAX_VALUE + 1),
                Arguments.of("validations", 2.0),
                Arguments.of("proposals", 3),
                Arguments.of("applied", 2),
                Arguments.of("applied", 0),
                Arguments.of("bytes", -1),
                Arguments.of("bytes", (long) Integer.MAX_VALUE + 1),
                Arguments.of("nodes", -1),
                Arguments.of("edges", (long) Integer.MAX_VALUE + 1),
                Arguments.of("segments", 1),
                Arguments.of("rewrites", 2),
                Arguments.of("scopeDepth", 65),
                Arguments.of("scopeDepth", 0),
                Arguments.of("templateDepth", 0),
                Arguments.of("templateDepth", 65),
                Arguments.of("generation", -1),
                Arguments.of("generation", "7"),
                Arguments.of("unknown", 1));
    }

    @ParameterizedTest
    @MethodSource("invalidCounters")
    void invalidLedgerCannotAcquireGlobalResourcesOrPreventSubsequentValidRestoration(
            String field, Object value) {
        var id = UUID.randomUUID();
        var original = image(id);
        var ledger = CheckpointValues.object(CheckpointValues.get(original, "evolution"));
        var invalid = with(original, "evolution", with(ledger, field, value).asMap());
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var recovered = global.run(id)) {
            assertThrows(InvalidCheckpointException.class, () -> recovered.restore(invalid));
            assertEquals(0, global.snapshot(0).admittedNodes());
            assertEquals(0, global.snapshot(0).retainedAttemptRecords());
            assertEquals(0, global.snapshot(0).activeEventWaits());
            assertTrue(recovered.evolutionUsageView().get().isEmpty());
            recovered.restore(original);
            assertEquals(1, recovered.evolutionUsageView().get().orElseThrow().appliedOperations());
        }
    }

    @Test
    void unusedBudgetsUseTheSameFormatAndExplicitlySaveZeroCounters() {
        var id = UUID.randomUUID();
        Values image;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.admitNodes(1);
            run.evolutionBudget();
            image = run.checkpoint();
            assertEquals(5, image.require("formatVersion", Integer.class));
            assertEquals(0, CheckpointValues.number(image, "reservedNodes"));
            assertEquals(0, CheckpointValues.number(image, "recoveryRecords"));
            assertFalse(CheckpointValues.flag(image, "evolutionUsed"));
            assertEquals(
                    Set.of(
                            "formatVersion",
                            "runId",
                            "nodes",
                            "attemptRecords",
                            "eventWaits",
                            "sealed",
                            "loops",
                            "reservedNodes",
                            "recoveryRecords",
                            "evolutionUsed"),
                    image.asMap().keySet());
        }
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var recovered = global.run(id)) {
            recovered.restore(image);
            assertEquals(image, recovered.checkpoint());
            assertTrue(recovered.evolutionUsageView().get().isEmpty());
        }
    }

    @Test
    void validationOnlyConsumptionSurvivesAndRestoredBudgetsRequireFreshAdmissionCandidates() {
        var id = UUID.randomUUID();
        Values image;
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var run = global.run(id)) {
            run.evolutionBudget()
                    .validate(
                            LIMITS,
                            source(id),
                            0,
                            "a".repeat(64),
                            EvolutionBudget.ValidationKind.PREPARE);
            image = run.checkpoint();
            assertEquals(5, image.require("formatVersion", Integer.class));
            assertTrue(CheckpointValues.flag(image, "evolutionUsed"));
        }
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var recovered = global.run(id)) {
            recovered.restore(image);
            assertEquals(
                    1, recovered.evolutionUsageView().get().orElseThrow().validationAttempts());
            assertEquals(
                    0, recovered.evolutionUsageView().get().orElseThrow().proposedOperations());
            var budget = recovered.evolutionBudget();
            budget.propose(LIMITS, 100);
            var candidate =
                    budget.candidate(
                            LIMITS,
                            new GraphStructureCost(1, 0, 1),
                            GraphEvolutionMode.PATCH_SCOPE,
                            0,
                            Long.MAX_VALUE);
            var pending = recovered.reserveExpansionNodes(1);
            var reserved = recovered.checkpoint();
            assertEquals(5, reserved.require("formatVersion", Integer.class));
            assertEquals(1, CheckpointValues.number(reserved, "reservedNodes"));
            assertEquals(
                    0,
                    CheckpointValues.number(
                            CheckpointValues.object(CheckpointValues.get(reserved, "evolution")),
                            "applied"));
            pending.close();
            var restored =
                    EvolutionBudget.restore(
                            CheckpointValues.object(
                                    CheckpointValues.get(recovered.checkpoint(), "evolution")));
            assertThrows(IllegalStateException.class, () -> restored.apply(candidate));
            assertEquals(0, restored.snapshot(id, 0, 0, 0, false).appliedOperations());
            restored.apply(
                    restored.candidate(
                            LIMITS,
                            new GraphStructureCost(1, 0, 1),
                            GraphEvolutionMode.PATCH_SCOPE,
                            0,
                            Long.MAX_VALUE));
            var saved = EvolutionBudget.restore(restored.checkpoint());
            assertEquals(Long.MAX_VALUE, saved.snapshot(id, 0, 0, 0, false).maxNodeGeneration());
        }
    }

    @Test
    void missingFieldsOldFormatsAndUnusedLedgersAreRejectedBeforeAdmission() {
        var id = UUID.randomUUID();
        var original = image(id);
        var missing = new LinkedHashMap<>(original.asMap());
        missing.remove("evolution");
        var ledger =
                new LinkedHashMap<>(
                        CheckpointValues.object(CheckpointValues.get(original, "evolution"))
                                .asMap());
        ledger.remove("generation");
        for (var invalid :
                List.of(
                        Values.copyOf(missing),
                        with(original, "formatVersion", 1),
                        with(original, "formatVersion", 3),
                        with(original, "evolutionUsed", false),
                        with(original, "evolution", ledger),
                        with(original, "evolution", new EvolutionBudget().checkpoint().asMap()))) {
            try (var global =
                            new RuntimeResourceBudget(
                                    merak.RuntimeTestConfiguration.builder().build());
                    var recovered = global.run(id)) {
                assertThrows(InvalidCheckpointException.class, () -> recovered.restore(invalid));
                assertEquals(0, global.snapshot(0).admittedNodes());
            }
        }
    }

    @Test
    void failedGlobalAdmissionRollsBackEarlierReservationsWithoutPublishingTheLedger() {
        var id = UUID.randomUUID();
        var original = image(id);
        var small = merak.RuntimeTestConfiguration.builder().maxAttemptsPerRun(1).build();
        try (var global = new RuntimeResourceBudget(small);
                var recovered = global.run(id)) {
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class,
                    () -> recovered.restore(original));
            assertEquals(0, global.snapshot(0).admittedNodes());
            assertEquals(0, global.snapshot(0).retainedAttemptRecords());
            assertTrue(recovered.evolutionUsageView().get().isEmpty());
            recovered.restore(with(original, "attemptRecords", 1));
            assertEquals(5, recovered.evolutionUsageView().get().orElseThrow().generatedNodes());
            assertEquals(1, recovered.evolutionUsageView().get().orElseThrow().attemptRecords());
        }
    }

    @Test
    void restorationRequiresFreshLedgerAndRestoredCountersStillRespectSmallerHostLimits() {
        var id = UUID.randomUUID();
        var original = image(id);
        try (var global =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder().build());
                var recovered = global.run(id)) {
            recovered
                    .evolutionBudget()
                    .validate(
                            LIMITS,
                            source(id),
                            0,
                            "a".repeat(64),
                            EvolutionBudget.ValidationKind.PREPARE);
            assertThrows(IllegalStateException.class, () -> recovered.restore(original));
            assertEquals(0, global.snapshot(0).admittedNodes());
        }
        var restored =
                EvolutionBudget.restore(
                        CheckpointValues.object(CheckpointValues.get(original, "evolution")));
        var smaller = new GraphEvolutionLimits(1, 1, 0, 1, 1, 1, 0, 1, 1, 1);
        assertThrows(GraphEvolutionException.class, () -> restored.propose(smaller, 0));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        restored.validate(
                                smaller,
                                source(id),
                                0,
                                "a".repeat(64),
                                EvolutionBudget.ValidationKind.PREPARE));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        restored.candidate(
                                smaller,
                                new GraphStructureCost(0, 0, 1),
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                0));
    }
}
