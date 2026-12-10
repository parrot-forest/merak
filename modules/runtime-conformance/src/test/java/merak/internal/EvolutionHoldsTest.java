package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolutionHoldsTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void releasingAStoppedReadyRetryCannotLeaveItsCancelledInstanceInTheDispatchQueue(
            boolean confirm) {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("retry", List.of(), factory())
                        .node("unrelated", List.of(), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var issued = state.takeReady(3, 2);
        var source = issued.get(0);
        var retry = issued.get(1);
        assertTrue(state.started(source.attempt()));
        assertTrue(state.started(retry.attempt()));
        assertTrue(state.retry(UUID.randomUUID(), retry.attempt()).accepted());
        assertTrue(state.releaseRetry(retry.attempt()));
        assertEquals(NodeState.READY, state.nodeSnapshot("retry").state());
        var ledger = new EvolutionHolds();
        var prepared =
                ledger.prepare(
                        source.attempt(),
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("retry"), Duration.ofSeconds(10)),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(prepared);
        if (confirm) {
            state.confirmStopping(prepared.leaseId());
            prepared = ledger.confirm(prepared.leaseId(), state.index().topologySnapshot());
            state.confirmedHold(prepared);
        }
        assertTrue(state.releaseHold(prepared.leaseId()).isEmpty());
        assertEquals(NodeState.CANCELLED, state.nodeSnapshot("retry").state());
        assertEquals(
                AttemptState.FAILED,
                state.nodeSnapshot("retry").latestAttempt().orElseThrow().state());
        var ready = assertDoesNotThrow(() -> state.takeReady(3));
        assertEquals(
                List.of("unrelated"),
                ready.stream().map(activation -> activation.node().id()).toList());
        assertEquals(1, state.nodeSnapshot("retry").attemptsStarted());
    }

    private static java.util.function.Supplier<Task> factory() {
        return () -> {
            throw new AssertionError("Hold invoked a factory");
        };
    }

    private record Fixture(
            ExecutionCoordinator state,
            ExecutionCoordinator.Activation source,
            EvolutionHolds ledger) {}

    private static Fixture fixture() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("other", List.of(), factory())
                        .node("future", List.of(), factory())
                        .node("pending", List.of("future"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = state.takeReady(1).get(0);
        assertTrue(state.started(source.attempt()));
        return new Fixture(state, source, new EvolutionHolds());
    }

    private static PreparedEvolution hold(Fixture fixture, Set<String> nodes) {
        var prepared =
                fixture.ledger()
                        .prepare(
                                fixture.source().attempt(),
                                new PrepareEvolutionRequest(
                                        0, nodes, Duration.ofMinutes(1), null, false),
                                fixture.state().index().topologySnapshot(),
                                GraphEvolutionHoldLimits.defaults(),
                                Instant.now(),
                                System.nanoTime());
        fixture.state().hold(prepared);
        return prepared;
    }

    @Test
    void heldReadyNodesDoNotDispatchAndOtherReadyWorkIsNotStarved() {
        var fixture = fixture();
        var before = fixture.state().index().topologySnapshot();
        var prepared = hold(fixture, Set.of("future", "pending"));
        assertEquals(0, fixture.state().topologyRevision());
        assertTrue(before.holds().isEmpty());
        assertEquals(
                Set.of(prepared.leaseId()),
                fixture.state().index().topologySnapshot().holds().keySet());
        var others = fixture.state().takeReady(4);
        assertEquals(List.of("other"), others.stream().map(a -> a.node().id()).toList());
        assertFalse(fixture.state().hasReady(4));
        assertEquals(NodeState.READY, fixture.state().nodeSnapshot("future").state());
        assertEquals(0, fixture.state().nodeSnapshot("future").attemptsStarted());
        assertTrue(fixture.state().releaseHold(prepared.leaseId()).isEmpty());
        assertEquals("future", fixture.state().takeReady(4).get(0).node().id());
        assertTrue(fixture.state().index().topologySnapshot().holds().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> prepared.members().clear());
    }

    @Test
    void heldPendingJoinDefersInputTerminalAndSourceCompletionReleasesItWithoutAWorker() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .controlledNode(
                                "branch",
                                List.of(),
                                NodeControls.branch(Map.of("go", "future")),
                                factory())
                        .node("future", List.of("branch"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = state.takeReady(2, 1).get(0);
        assertTrue(state.started(source.attempt()));
        var branch = state.takeReady(2, 1).get(0);
        var ledger = new EvolutionHolds();
        var hold =
                ledger.prepare(
                        source.attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("future"), Duration.ofMinutes(1), null, false),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(hold);
        state.complete(
                UUID.randomUUID(),
                branch.attempt(),
                Values.empty(),
                Values.empty(),
                null,
                Optional.of(Set.of()));
        assertEquals(NodeState.PENDING, state.nodeSnapshot("future").state());
        var terminal =
                state.complete(
                                UUID.randomUUID(),
                                source.attempt(),
                                Values.empty(),
                                Values.of("source", 7),
                                null)
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
        assertEquals(NodeState.SKIPPED, state.nodeSnapshot("future").state());
        assertEquals(0, state.nodeSnapshot("future").attemptsStarted());
        assertTrue(state.index().topologySnapshot().holds().isEmpty());
    }

    @Test
    void unknownSourceTargetsQueuedNodesOverlapAndWrongRevisionFailWithoutPartialHolds() {
        var fixture = fixture();
        for (var nodes : List.of(Set.of("source"), Set.of("unknown")))
            assertThrows(GraphEvolutionException.class, () -> hold(fixture, nodes));
        assertTrue(fixture.state().index().topologySnapshot().holds().isEmpty());
        assertEquals(
                GraphEvolutionException.Reason.REVISION_CONFLICT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        fixture.ledger()
                                                .prepare(
                                                        fixture.source().attempt(),
                                                        new PrepareEvolutionRequest(
                                                                1,
                                                                Set.of("future"),
                                                                Duration.ofSeconds(1),
                                                                null,
                                                                false),
                                                        fixture.state().index().topologySnapshot(),
                                                        GraphEvolutionHoldLimits.defaults(),
                                                        Instant.now(),
                                                        System.nanoTime()))
                        .reason());
        hold(fixture, Set.of("future"));
        assertEquals(
                GraphEvolutionException.Reason.HOLD_CONFLICT,
                assertThrows(
                                GraphEvolutionException.class,
                                () -> hold(fixture, Set.of("pending", "future")))
                        .reason());
        assertEquals(1, fixture.state().index().topologySnapshot().holds().size());
        assertEquals(
                List.of("other"),
                fixture.state().takeReady(4).stream().map(a -> a.node().id()).toList());
        assertEquals(
                GraphEvolutionException.Reason.TARGET_STARTED,
                assertThrows(GraphEvolutionException.class, () -> hold(fixture, Set.of("other")))
                        .reason());
    }

    @Test
    void holdAuthorityIsBoundToTheActualAttemptAndOnlyItsPreparedMembersMayChange() {
        var fixture = fixture();
        var prepared = hold(fixture, Set.of("future"));
        var original = fixture.state().graph();
        var replacement =
                new ActorAgentGraph.Node(
                        "future",
                        Set.of("source"),
                        List.of(factory()),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        var nodes = new ArrayList<>(original.nodes().values());
        nodes.set(2, replacement);
        var change =
                fixture.state()
                        .preparePatch(
                                original.withNodes(nodes),
                                0,
                                fixture.source().attempt(),
                                Set.of("future"));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        fixture.ledger()
                                .validatePatch(
                                        null, fixture.source().attempt(), change, Instant.now()));
        assertDoesNotThrow(
                () ->
                        fixture.ledger()
                                .validatePatch(
                                        prepared.leaseId(),
                                        fixture.source().attempt(),
                                        change,
                                        Instant.now()));
        var other = fixture.state().takeReady(4).get(0);
        assertTrue(fixture.state().started(other.attempt()));
        assertEquals(
                GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        fixture.ledger()
                                                .require(
                                                        prepared.leaseId(),
                                                        other.attempt(),
                                                        0,
                                                        Instant.now()))
                        .reason());
        nodes = new ArrayList<>(original.nodes().values());
        nodes.set(
                3,
                new ActorAgentGraph.Node(
                        "pending",
                        Set.of("source"),
                        List.of(factory()),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty()));
        var outside =
                fixture.state()
                        .preparePatch(
                                original.withNodes(nodes),
                                0,
                                fixture.source().attempt(),
                                Set.of("pending"));
        assertEquals(
                GraphEvolutionException.Reason.INVALID_BOUNDARY,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        fixture.ledger()
                                                .validatePatch(
                                                        prepared.leaseId(),
                                                        fixture.source().attempt(),
                                                        outside,
                                                        Instant.now()))
                        .reason());
    }

    @Test
    void expiryUsesBothMonotonicAndWallBoundsAndNeverExtendsAnOldLease() {
        var fixture = fixture();
        var prepared = hold(fixture, Set.of("future"));
        assertEquals(
                GraphEvolutionException.Reason.HOLD_EXPIRED,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        fixture.ledger()
                                                .require(
                                                        prepared.leaseId(),
                                                        fixture.source().attempt(),
                                                        0,
                                                        prepared.expiresAt()))
                        .reason());
        var expired = new EvolutionHolds();
        var wall = Instant.now();
        var early =
                expired.prepare(
                        fixture.source().attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("pending"), Duration.ofSeconds(1), null, false),
                        fixture.state().index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        wall,
                        System.nanoTime() - Duration.ofSeconds(2).toNanos());
        assertTrue(expired.get(early.leaseId()).orElseThrow().expired(wall.minusSeconds(100)));
        assertEquals(List.of(early.leaseId()), expired.expired(wall));
    }

    @Test
    void releaseDoesNotResetTheCumulativeQuotaAndTtlCannotExceedHostLimits() {
        var fixture = fixture();
        var limits = new GraphEvolutionHoldLimits(1, 1, 1, Duration.ofSeconds(1));
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        fixture.ledger()
                                .prepare(
                                        fixture.source().attempt(),
                                        new PrepareEvolutionRequest(
                                                0,
                                                Set.of("future"),
                                                Duration.ofSeconds(2),
                                                null,
                                                false),
                                        fixture.state().index().topologySnapshot(),
                                        limits,
                                        Instant.now(),
                                        System.nanoTime()));
        var prepared =
                fixture.ledger()
                        .prepare(
                                fixture.source().attempt(),
                                new PrepareEvolutionRequest(
                                        0, Set.of("future"), Duration.ofSeconds(1), null, false),
                                fixture.state().index().topologySnapshot(),
                                limits,
                                Instant.now(),
                                System.nanoTime());
        fixture.ledger().remove(prepared.leaseId());
        assertEquals(1, fixture.ledger().issuedCount());
        assertEquals(
                GraphEvolutionException.Reason.LIMIT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        fixture.ledger()
                                                .prepare(
                                                        fixture.source().attempt(),
                                                        new PrepareEvolutionRequest(
                                                                0,
                                                                Set.of("pending"),
                                                                Duration.ofSeconds(1),
                                                                null,
                                                                false),
                                                        fixture.state().index().topologySnapshot(),
                                                        limits,
                                                        Instant.now(),
                                                        System.nanoTime()))
                        .reason());
    }

    @Test
    void requestAndSnapshotDataAreFrozenAndTheHoldChangesTheFullProposalIdentity() {
        var fixture = fixture();
        var prepared = hold(fixture, Set.of("future"));
        var patch = GraphPatch.builder().removeNode("pending").build();
        assertNotEquals(
                GraphEvolutionRequest.patch("x", 0, patch).proposalHash(),
                GraphEvolutionRequest.patch("x", prepared, patch).proposalHash());
        assertThrows(
                IllegalArgumentException.class,
                () -> new PrepareEvolutionRequest(0, Set.of(), Duration.ofSeconds(1), null, false));
        assertThrows(
                IllegalArgumentException.class,
                () -> new PrepareEvolutionRequest(0, Set.of("future"), Duration.ZERO, null, false));
        assertThrows(
                IllegalArgumentException.class,
                () -> new GraphEvolutionHoldLimits(2, 1, 1, Duration.ofSeconds(1)));
        assertThrows(InvalidCheckpointException.class, () -> fixture.state().checkpoint());
    }

    @Test
    void
            stoppingReplacesTheTargetsHoldAtFullActiveCapacityWithoutExtendingItsTtlOrRefundingQuota() {
        var fixture = fixture();
        var state = fixture.state();
        var ledger = fixture.ledger();
        var first =
                ledger.prepare(
                        fixture.source().attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("future"), Duration.ofSeconds(10), null, false),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(first);
        var other = state.takeReady(4).get(0);
        assertTrue(state.started(other.attempt()));
        var limits = new GraphEvolutionHoldLimits(1, 2, 3, Duration.ofMinutes(1));
        var request =
                PrepareEvolutionRequest.stopping(
                        0, Set.of("source", "future"), Duration.ofSeconds(20));
        assertEquals(
                Set.of(first.leaseId()),
                ledger.closingFor(request, state.index().topologySnapshot()));
        long oldRemaining = ledger.get(first.leaseId()).orElseThrow().deadline().remainingNanos();
        var replacement =
                ledger.prepare(
                        other.attempt(),
                        request,
                        state.index().topologySnapshot(),
                        limits,
                        Instant.now(),
                        System.nanoTime());
        state.hold(replacement);
        ledger.remove(first.leaseId());
        assertFalse(replacement.expiresAt().isAfter(first.expiresAt()));
        assertTrue(
                ledger.get(replacement.leaseId()).orElseThrow().deadline().remainingNanos()
                        <= oldRemaining);
        assertEquals(
                Set.of(replacement.leaseId()), state.index().topologySnapshot().holds().keySet());
        assertFalse(state.hasReady(4));
        assertEquals(2, ledger.issuedCount());
        state.releaseHold(replacement.leaseId());
        ledger.remove(replacement.leaseId());
        assertEquals(
                GraphEvolutionException.Reason.LIMIT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        ledger.prepare(
                                                other.attempt(),
                                                new PrepareEvolutionRequest(
                                                        0,
                                                        Set.of("pending"),
                                                        Duration.ofSeconds(1),
                                                        null,
                                                        false),
                                                state.index().topologySnapshot(),
                                                limits,
                                                Instant.now(),
                                                System.nanoTime()))
                        .reason());
    }

    @Test
    void holdReplacementCannotReleaseAnUnrelatedOwnersRegionOrMutateAnythingOnRejection() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("other", List.of(), factory())
                        .node("stranger", List.of(), factory())
                        .node("future", List.of(), factory())
                        .node("private", List.of(), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var issued = state.takeReady(5, 3);
        issued.forEach(activation -> assertTrue(state.started(activation.attempt())));
        var ledger = new EvolutionHolds();
        var first =
                ledger.prepare(
                        issued.get(0).attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("future"), Duration.ofSeconds(10), null, false),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(first);
        var secret =
                ledger.prepare(
                        issued.get(2).attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("private"), Duration.ofSeconds(10), null, false),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(secret);
        var before = state.index().topologySnapshot();
        assertEquals(
                GraphEvolutionException.Reason.HOLD_CONFLICT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        ledger.prepare(
                                                issued.get(1).attempt(),
                                                PrepareEvolutionRequest.stopping(
                                                        0,
                                                        Set.of("source", "future", "private"),
                                                        Duration.ofSeconds(5)),
                                                before,
                                                GraphEvolutionHoldLimits.defaults(),
                                                Instant.now(),
                                                System.nanoTime()))
                        .reason());
        assertEquals(before, state.index().topologySnapshot());
        assertEquals(2, ledger.issuedCount());
        assertEquals(
                Set.of(first.leaseId(), secret.leaseId()),
                state.index().topologySnapshot().holds().keySet());
        assertFalse(state.hasReady(5));
    }

    @Test
    void retiringAnOldHoldOnlyTransfersRequestedMembersAndResolvesTheOthers() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("other", List.of(), factory())
                        .node("gate", List.of(), factory())
                        .node("kept", List.of("gate"), factory())
                        .node("released", List.of("gate"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var issued = state.takeReady(5, 3);
        issued.forEach(activation -> assertTrue(state.started(activation.attempt())));
        var ledger = new EvolutionHolds();
        var old =
                ledger.prepare(
                        issued.get(0).attempt(),
                        new PrepareEvolutionRequest(
                                0, Set.of("kept", "released"), Duration.ofSeconds(10), null, false),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(old);
        state.complete(
                UUID.randomUUID(), issued.get(2).attempt(), Values.empty(), Values.empty(), null);
        assertEquals(NodeState.PENDING, state.nodeSnapshot("released").state());
        var replacement =
                ledger.prepare(
                        issued.get(1).attempt(),
                        PrepareEvolutionRequest.stopping(
                                0, Set.of("source", "kept"), Duration.ofSeconds(20)),
                        state.index().topologySnapshot(),
                        GraphEvolutionHoldLimits.defaults(),
                        Instant.now(),
                        System.nanoTime());
        state.hold(replacement);
        ledger.remove(old.leaseId());
        assertEquals(NodeState.PENDING, state.nodeSnapshot("kept").state());
        assertEquals(NodeState.READY, state.nodeSnapshot("released").state());
        assertEquals(
                List.of("released"),
                state.takeReady(5).stream().map(activation -> activation.node().id()).toList());
    }
}
