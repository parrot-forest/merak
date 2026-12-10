package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionBudgetTest {
    private static GraphEvolutionLimits limits() {
        return new GraphEvolutionLimits(100, 5, 5, 8, 4, 10, 10, 400, 2, 8);
    }

    private static GraphEvolutionUsage snapshot(EvolutionBudget budget) {
        return budget.snapshot(new UUID(0, 1), 0, 0, 0, false);
    }

    private static void validateBudget(EvolutionBudget budget, GraphEvolutionLimits limits) {
        var source =
                new AttemptIdentity(
                        new NodeIdentity(new UUID(0, 1), "/", "planner", 0, 0),
                        1,
                        UUID.randomUUID(),
                        0,
                        1);
        budget.validate(limits, source, 0, "a".repeat(64), EvolutionBudget.ValidationKind.PREPARE);
    }

    @Test
    void
            proposalAndPreparationCountersAreMonotonicAndRejectedAdmissionDoesNotApplyCandidateCosts() {
        var budget = new EvolutionBudget();
        assertFalse(budget.used());
        validateBudget(budget, limits());
        budget.propose(limits(), 100);
        var before = snapshot(budget);
        var candidate =
                budget.candidate(
                        limits(),
                        new GraphStructureCost(5, 3, 2),
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        1,
                        0);
        assertEquals(before, snapshot(budget));
        budget.apply(candidate);
        assertTrue(budget.used());
        var applied = snapshot(budget);
        assertEquals(2, applied.validationAttempts());
        assertEquals(1, applied.proposedOperations());
        assertEquals(1, applied.appliedOperations());
        assertEquals(5, applied.generatedNodes());
        assertEquals(3, applied.generatedEdges());
        assertEquals(3, applied.deepestScope());
        assertEquals(2, applied.deepestTemplate());
        assertThrows(IllegalStateException.class, () -> budget.apply(candidate));
        assertEquals(applied, snapshot(budget));
        budget.propose(limits(), 100);
        var second = snapshot(budget);
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits(),
                                new GraphStructureCost(6, 1, 1),
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                1));
        assertEquals(second, snapshot(budget));
    }

    @Test
    void staleBudgetCandidatesCannotCommitAfterAnotherProposalOrSuccessfulCandidate() {
        var budget = new EvolutionBudget();
        budget.propose(limits(), 100);
        var one =
                budget.candidate(
                        limits(),
                        new GraphStructureCost(1, 0, 1),
                        GraphEvolutionMode.PATCH_SCOPE,
                        0,
                        2);
        budget.propose(limits(), 100);
        assertThrows(IllegalStateException.class, () -> budget.apply(one));
        var current =
                budget.candidate(
                        limits(),
                        new GraphStructureCost(1, 0, 1),
                        GraphEvolutionMode.PATCH_SCOPE,
                        0,
                        2);
        budget.apply(current);
        assertEquals(2, snapshot(budget).maxNodeGeneration());
        assertEquals(1, snapshot(budget).appliedOperations());
        assertThrows(IllegalStateException.class, () -> budget.apply(current));
    }

    @Test
    void cumulativeEdgesNodesBytesSegmentsAndValidationLimitsNeverRefundCommittedConsumption() {
        var budget = new EvolutionBudget();
        for (int i = 0; i < 2; i++) {
            budget.propose(limits(), 100);
            budget.apply(
                    budget.candidate(
                            limits(),
                            new GraphStructureCost(5, 5, 1),
                            GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                            0,
                            0));
        }
        budget.propose(limits(), 100);
        var before = snapshot(budget);
        for (GraphEvolutionMode mode : GraphEvolutionMode.values())
            assertThrows(
                    GraphEvolutionException.class,
                    () -> budget.candidate(limits(), new GraphStructureCost(1, 0, 1), mode, 0, 0));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits(),
                                new GraphStructureCost(0, 1, 1),
                                GraphEvolutionMode.REWRITE_SELF,
                                0,
                                0));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits(),
                                new GraphStructureCost(0, 0, 1),
                                GraphEvolutionMode.CONTINUE_WITH_GRAPH,
                                0,
                                0));
        assertEquals(before, snapshot(budget));
        budget.propose(limits(), 100);
        var four = snapshot(budget);
        assertThrows(GraphEvolutionException.class, () -> budget.propose(limits(), 1));
        assertEquals(four, snapshot(budget));
        for (int i = 0; i < 4; i++) validateBudget(budget, limits());
        var full = snapshot(budget);
        assertThrows(GraphEvolutionException.class, () -> validateBudget(budget, limits()));
        assertEquals(full, snapshot(budget));
        var bytes = new EvolutionBudget();
        bytes.propose(limits(), 350);
        assertThrows(GraphEvolutionException.class, () -> bytes.propose(limits(), 51));
        assertEquals(350, snapshot(bytes).documentBytes());
    }

    @Test
    void arithmeticChecksWorkAtIntegerLimitAndRespectSmallerNestedPolicies() {
        var limits =
                new GraphEvolutionLimits(
                        1,
                        Integer.MAX_VALUE,
                        Integer.MAX_VALUE,
                        64,
                        2,
                        Integer.MAX_VALUE,
                        Integer.MAX_VALUE,
                        2,
                        2,
                        2);
        var budget = new EvolutionBudget();
        budget.propose(limits, 1);
        budget.apply(
                budget.candidate(
                        limits,
                        new GraphStructureCost(Integer.MAX_VALUE, Integer.MAX_VALUE, 64),
                        GraphEvolutionMode.REWRITE_SELF,
                        0,
                        Long.MAX_VALUE));
        budget.propose(limits, 1);
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits,
                                new GraphStructureCost(1, 0, 1),
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                0));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits,
                                new GraphStructureCost(0, 0, 1),
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                64,
                                0));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        budget.candidate(
                                limits(),
                                new GraphStructureCost(0, 0, 1),
                                GraphEvolutionMode.PATCH_SCOPE,
                                0,
                                0));
        assertEquals(Integer.MAX_VALUE, snapshot(budget).generatedNodes());
        assertEquals(Long.MAX_VALUE, snapshot(budget).maxNodeGeneration());
    }

    @Test
    void runResourceViewKeepsOnlyImmutableCumulativeCountersAfterGlobalResourcesAreReleased() {
        try (var global =
                new RuntimeResourceBudget(
                        merak.RuntimeTestConfiguration.builder()
                                .maxNodesPerRun(20)
                                .maxAdmittedNodes(20)
                                .build())) {
            var run = global.run(UUID.randomUUID());
            var view = run.evolutionUsageView();
            assertTrue(view.get().isEmpty());
            run.admitNodes(2);
            run.admitAttempt();
            var budget = run.evolutionBudget();
            budget.propose(limits(), 100);
            budget.apply(
                    budget.candidate(
                            limits(),
                            new GraphStructureCost(5, 3, 2),
                            GraphEvolutionMode.EXECUTE_SUBGRAPH,
                            0,
                            0));
            run.publishEvolutionUsage();
            var snapshot = view.get().orElseThrow();
            assertEquals(2, snapshot.admittedNodes());
            assertEquals(1, snapshot.attemptRecords());
            assertEquals(5, snapshot.generatedNodes());
            var reservation = run.reserveExpansionNodes(3);
            assertEquals(3, view.get().orElseThrow().reservedCandidateNodes());
            assertEquals(2, view.get().orElseThrow().admittedNodes());
            reservation.close();
            assertEquals(0, view.get().orElseThrow().reservedCandidateNodes());
            assertEquals(2, global.snapshot(0).admittedNodes());
            var accepted = run.reserveExpansionNodes(1);
            accepted.commit();
            accepted.close();
            run.admitAttempt();
            run.close();
            assertEquals(0, global.snapshot(0).admittedNodes());
            var closed = view.get().orElseThrow();
            assertEquals(3, closed.admittedNodes());
            assertEquals(2, closed.attemptRecords());
            assertTrue(closed.sealed());
            assertEquals(0, closed.reservedCandidateNodes());
            run.close();
            assertEquals(closed, view.get().orElseThrow());
            assertEquals(2, snapshot.admittedNodes());
            assertFalse(snapshot.sealed());
        }
    }

    @Test
    void unusedStaticRunDoesNotFabricateEvolutionUsage() {
        try (var global =
                new RuntimeResourceBudget(merak.RuntimeTestConfiguration.builder().build())) {
            var run = global.run(UUID.randomUUID());
            var view = run.evolutionUsageView();
            run.admitNodes(1);
            run.admitAttempt();
            run.close();
            assertTrue(view.get().isEmpty());
        }
    }
}
