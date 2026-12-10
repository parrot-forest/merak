package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.dispatch.DispatchCounters;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class DispatchGateTest {
    @Test
    void batchAdmissionDoesNotBlockAWorkerClaimingAnUnrelatedLease() throws Exception {
        var gate = new DispatchGate();
        var target = gate.issue(attempt());
        var unrelated = gate.issue(attempt());
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(2);
        var batch =
                workers.submit(
                        () ->
                                gate.revokeAtomically(
                                        List.of(target),
                                        () -> {
                                            entered.countDown();
                                            try {
                                                assertTrue(release.await(5, TimeUnit.SECONDS));
                                            } catch (InterruptedException failure) {
                                                Thread.currentThread().interrupt();
                                                throw new AssertionError(failure);
                                            }
                                        },
                                        () -> true));
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var claimed = workers.submit(unrelated::claim);
            try {
                assertTrue(claimed.get(1, TimeUnit.SECONDS));
            } catch (TimeoutException failure) {
                fail("Unrelated dispatch was blocked by another region's admission", failure);
            }
        } finally {
            release.countDown();
            try {
                assertTrue(batch.get(5, TimeUnit.SECONDS));
            } finally {
                workers.shutdownNow();
            }
        }
        assertEquals(DispatchGate.State.REVOKED, target.state());
        assertEquals(DispatchGate.State.CLAIMED, unrelated.state());
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "queued"), 1, UUID.randomUUID(), 0, 1);
    }

    @Test
    void issuedLeaseHasExactlyOneClaimOrRevocationAndClaimedOrFinishedWorkCannotBeRetracted() {
        var gate = new DispatchGate();
        var claimed = gate.issue(attempt());
        assertTrue(claimed.claim());
        assertFalse(claimed.claim());
        assertFalse(claimed.revoke());
        claimed.finish();
        assertEquals(DispatchGate.State.FINISHED, claimed.state());
        assertFalse(claimed.revoke());
        assertFalse(claimed.claim());
        var revoked = gate.issue(attempt());
        assertTrue(revoked.revoke());
        assertFalse(revoked.claim());
        assertFalse(revoked.revoke());
        revoked.finish();
        assertEquals(DispatchGate.State.REVOKED, revoked.state());
    }

    @Test
    void aClaimedMemberRejectsTheWholeBatchBeforeAnyOtherLeaseOrAdmissionChanges() {
        var gate = new DispatchGate();
        var first = gate.issue(attempt());
        var second = gate.issue(attempt());
        assertTrue(second.claim());
        var calls = new AtomicInteger();
        assertEquals(
                GraphEvolutionException.Reason.TARGET_STARTED,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        gate.revokeAtomically(
                                                List.of(first, second),
                                                calls::incrementAndGet,
                                                calls::incrementAndGet))
                        .reason());
        assertEquals(0, calls.get());
        assertEquals(DispatchGate.State.ISSUED, first.state());
        assertTrue(first.claim());
    }

    @Test
    void resourceRejectionDoesNotPartiallyRevokeTheQueuedTargets() {
        var gate = new DispatchGate();
        var first = gate.issue(attempt());
        var second = gate.issue(attempt());
        var commits = new AtomicInteger();
        assertThrows(
                RejectedExecutionException.class,
                () ->
                        gate.revokeAtomically(
                                List.of(first, second),
                                () -> {
                                    throw new RejectedExecutionException("quota");
                                },
                                commits::incrementAndGet));
        assertEquals(0, commits.get());
        assertTrue(first.claim());
        assertTrue(second.claim());
    }

    @Test
    void duplicateOrForeignLeasesAreNotAnOwnerRevocationProof() {
        var gate = new DispatchGate();
        var first = gate.issue(attempt());
        var foreign = new DispatchGate().issue(attempt());
        assertThrows(
                GraphEvolutionException.class,
                () -> gate.revokeAtomically(List.of(first, first), () -> fail(), () -> fail()));
        assertThrows(
                GraphEvolutionException.class,
                () -> gate.revokeAtomically(List.of(first, foreign), () -> fail(), () -> fail()));
        assertTrue(first.claim());
        assertTrue(foreign.claim());
    }

    @Test
    void oneThousandWorkerClaimAndOwnerRevokeRacesNeverHaveTwoWinners() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 1000; i++) {
                var gate = new DispatchGate();
                var lease = gate.issue(attempt());
                var barrier = new CyclicBarrier(2);
                var claim =
                        executor.submit(
                                () -> {
                                    barrier.await();
                                    return lease.claim();
                                });
                var revoke =
                        executor.submit(
                                () -> {
                                    barrier.await();
                                    return lease.revoke();
                                });
                assertNotEquals(claim.get(5, TimeUnit.SECONDS), revoke.get(5, TimeUnit.SECONDS));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static java.util.stream.Stream<Arguments> invalidBatches() {
        return java.util.stream.IntStream.of(2, 4, 16)
                .boxed()
                .flatMap(
                        width ->
                                java.util.stream.IntStream.of(0, width / 2, width - 1)
                                        .distinct()
                                        .boxed()
                                        .flatMap(
                                                position ->
                                                        java.util.stream.Stream.of(
                                                                        "claimed",
                                                                        "finished",
                                                                        "revoked",
                                                                        "duplicate",
                                                                        "foreign")
                                                                .map(
                                                                        kind ->
                                                                                Arguments.of(
                                                                                        width,
                                                                                        position,
                                                                                        kind))));
    }

    @ParameterizedTest
    @MethodSource("invalidBatches")
    void anInvalidMemberAtAnyBatchPositionCannotRevokeOtherMembersOrRunAdmission(
            int width, int position, String kind) {
        var gate = new DispatchGate();
        var original = new ArrayList<DispatchGate.Lease>();
        for (int n = 0; n < width; n++) original.add(gate.issue(attempt()));
        var batch = new ArrayList<>(original);
        var member = batch.get(position);
        switch (kind) {
            case "claimed" -> assertTrue(member.claim());
            case "finished" -> {
                assertTrue(member.claim());
                member.finish();
            }
            case "revoked" -> assertTrue(member.revoke());
            case "duplicate" -> batch.set(position, original.get((position + 1) % width));
            case "foreign" -> batch.set(position, new DispatchGate().issue(attempt()));
            default -> throw new AssertionError(kind);
        }
        var before = original.stream().map(DispatchGate.Lease::state).toList();
        var admission = new AtomicInteger();
        var commits = new AtomicInteger();
        assertEquals(
                GraphEvolutionException.Reason.TARGET_STARTED,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        gate.revokeAtomically(
                                                batch,
                                                admission::incrementAndGet,
                                                commits::incrementAndGet))
                        .reason());
        assertEquals(before, original.stream().map(DispatchGate.Lease::state).toList());
        assertEquals(0, admission.get());
        assertEquals(0, commits.get());
        for (var lease : original)
            if (lease.state() == DispatchGate.State.ISSUED) assertTrue(lease.claim());
        if (kind.equals("foreign")) assertTrue(batch.get(position).claim());
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 4, 16})
    void oneWorkerClaimRacingAWholeBatchHasOnlyAnAllRevokedOrUnchangedBatchOutcome(int width)
            throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            for (int repeat = 0; repeat < 100; repeat++) {
                var gate = new DispatchGate();
                var leases = new ArrayList<DispatchGate.Lease>();
                for (int n = 0; n < width; n++) leases.add(gate.issue(attempt()));
                var selected = leases.get(repeat % width);
                var start = new CyclicBarrier(2);
                var admission = new AtomicInteger();
                var commits = new AtomicInteger();
                var worker =
                        executor.submit(
                                () -> {
                                    start.await();
                                    return selected.claim();
                                });
                var owner =
                        executor.submit(
                                () -> {
                                    start.await();
                                    try {
                                        return gate.revokeAtomically(
                                                leases,
                                                admission::incrementAndGet,
                                                () -> {
                                                    commits.incrementAndGet();
                                                    return true;
                                                });
                                    } catch (GraphEvolutionException rejected) {
                                        assertEquals(
                                                GraphEvolutionException.Reason.TARGET_STARTED,
                                                rejected.reason());
                                        return false;
                                    }
                                });
                boolean claimed = worker.get(5, TimeUnit.SECONDS),
                        revoked = owner.get(5, TimeUnit.SECONDS);
                assertNotEquals(claimed, revoked);
                assertEquals(revoked ? 1 : 0, admission.get());
                assertEquals(admission.get(), commits.get());
                for (var lease : leases)
                    assertEquals(
                            revoked
                                    ? DispatchGate.State.REVOKED
                                    : lease == selected
                                            ? DispatchGate.State.CLAIMED
                                            : DispatchGate.State.ISSUED,
                            lease.state());
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ownerRejectsClaimedOrFinishedDispatchEvenBeforeTheStartedMessageArrives(boolean finished) {
        java.util.function.Supplier<Task> factory =
                () -> {
                    throw new AssertionError("Coordinator must not invoke host factories");
                };
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory)
                        .node("first", List.of(), factory)
                        .node("other", List.of(), factory)
                        .build();
        var coordinator = new ExecutionCoordinator(graph);
        var ready = coordinator.takeReady(3);
        var source = ready.get(0);
        assertTrue(coordinator.started(source.attempt()));
        var gate = new DispatchGate();
        var first = gate.issue(ready.get(1).attempt());
        var other = gate.issue(ready.get(2).attempt());
        assertTrue(first.claim());
        if (finished) first.finish();
        var before = coordinator.index().topologySnapshot();
        assertEquals(NodeState.QUEUED, before.active().get("first").node().state());
        var eligible =
                java.util.stream.Stream.of(first, other)
                        .filter(lease -> lease.state() == DispatchGate.State.ISSUED)
                        .map(lease -> lease.attempt().node().nodeId())
                        .collect(java.util.stream.Collectors.toSet());
        assertEquals(Set.of("other"), eligible);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                new ActorAgentGraph.Node(
                                        "first",
                                        Set.of("source"),
                                        List.of(factory),
                                        merak.graph.NodeBindings.none(),
                                        merak.graph.NodeExecutionPolicy.defaults(),
                                        merak.graph.NodeControls.defaults(),
                                        java.util.Map.of(),
                                        java.util.Map.of(),
                                        java.util.Optional.empty()),
                                new ActorAgentGraph.Node(
                                        "other",
                                        Set.of("source"),
                                        List.of(factory),
                                        merak.graph.NodeBindings.none(),
                                        merak.graph.NodeExecutionPolicy.defaults(),
                                        merak.graph.NodeControls.defaults(),
                                        java.util.Map.of(),
                                        java.util.Map.of(),
                                        java.util.Optional.empty())));
        assertEquals(
                GraphEvolutionException.Reason.TARGET_STARTED,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        coordinator.preparePatch(
                                                candidate,
                                                0,
                                                source.attempt(),
                                                Set.of("first", "other"),
                                                eligible))
                        .reason());
        assertEquals(before, coordinator.index().topologySnapshot());
        assertEquals(DispatchGate.State.ISSUED, other.state());
        assertTrue(other.claim());
        assertEquals(
                finished ? DispatchGate.State.FINISHED : DispatchGate.State.CLAIMED, first.state());
    }

    @Test
    void realQueuedWorkLosingItsLeaseNeverCallsFactoryPreExecuteOrBusiness() throws Exception {
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try (var work =
                new WorkScope(
                        new ThreadPoolTaskDispatcher(workers, new DispatchCounters(), false),
                        java.util.Map.of(),
                        null,
                        null,
                        null)) {
            var blocker =
                    work.submit(
                            () -> {
                                entered.countDown();
                                try {
                                    assertTrue(release.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException failure) {
                                    Thread.currentThread().interrupt();
                                }
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var gate = new DispatchGate();
            var lease = gate.issue(attempt());
            var queued =
                    work.submit(
                            () -> {
                                if (!lease.claim()) return;
                                calls.incrementAndGet();
                            });
            gate.revokeAtomically(List.of(lease), () -> {}, () -> true);
            release.countDown();
            blocker.get(5, TimeUnit.SECONDS);
            queued.get(5, TimeUnit.SECONDS);
            assertEquals(0, calls.get());
            assertEquals(DispatchGate.State.REVOKED, lease.state());
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void queuedCoordinatorTargetIsReplacedOnlyInsideTheSameAtomicRevocation() {
        java.util.function.Supplier<Task> factory =
                () -> {
                    throw new AssertionError("Factory invoked");
                };
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory)
                        .node("queued", List.of(), factory)
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = state.takeReady(2, 1).get(0);
        assertTrue(state.started(source.attempt()));
        var queued = state.takeReady(2, 1).get(0);
        var gate = new DispatchGate();
        var lease = gate.issue(queued.attempt());
        var replacement =
                new ActorAgentGraph.Node(
                        "queued",
                        Set.of("source"),
                        List.of(factory),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        var candidate = graph.withNodes(List.of(graph.nodes().get("source"), replacement));
        var change =
                state.preparePatch(
                        candidate, 0, source.attempt(), Set.of("queued"), Set.of("queued"));
        gate.revokeAtomically(
                List.of(lease),
                () -> {},
                () ->
                        state.completePatch(
                                UUID.randomUUID(),
                                source.attempt(),
                                change,
                                Values.of("source", 7),
                                Values.empty()));
        assertFalse(lease.claim());
        var retired =
                state.index()
                        .topologySnapshots()
                        .get("/")
                        .retired()
                        .values()
                        .iterator()
                        .next()
                        .node();
        assertEquals(NodeState.CANCELLED, retired.state());
        assertEquals(AttemptState.CANCELLED, retired.latestAttempt().orElseThrow().state());
        assertEquals(1, retired.attemptsStarted());
        assertEquals(
                CompletionRejection.WRONG_NODE_INSTANCE,
                state.complete(
                                UUID.randomUUID(),
                                queued.attempt(),
                                Values.empty(),
                                Values.empty(),
                                null)
                        .rejection()
                        .orElseThrow());
        var next = state.takeReady(1).get(0);
        assertEquals(1, next.attempt().node().generation());
        assertEquals(7, next.inputs().get("source").require("source", Integer.class));
    }
}
