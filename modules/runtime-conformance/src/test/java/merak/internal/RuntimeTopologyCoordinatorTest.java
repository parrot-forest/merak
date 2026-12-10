package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class RuntimeTopologyCoordinatorTest {
    private static java.util.function.Supplier<Task> factory() {
        return () -> {
            throw new AssertionError("Coordinator invoked factory");
        };
    }

    private static ActorAgentGraph.Node node(String id, String... dependencies) {
        return new ActorAgentGraph.Node(
                id,
                new LinkedHashSet<>(List.of(dependencies)),
                List.of(factory()),
                merak.graph.NodeBindings.none(),
                merak.graph.NodeExecutionPolicy.defaults(),
                merak.graph.NodeControls.defaults(),
                java.util.Map.of(),
                java.util.Map.of(),
                java.util.Optional.empty());
    }

    private static ExecutionCoordinator.Activation start(
            ExecutionCoordinator state, String id, long window) {
        var activation = state.takeReady(window, 1).get(0);
        assertEquals(id, activation.node().id());
        assertTrue(state.started(activation.attempt()));
        return activation;
    }

    private static ExecutionCoordinator.Transition success(
            ExecutionCoordinator state, ExecutionCoordinator.Activation activation) {
        return state.complete(
                UUID.randomUUID(),
                activation.attempt(),
                Values.of("x", 42),
                Values.of("x", 42),
                null);
    }

    @Test
    void sourceResultNewDependenciesAndNewRevisionAreCommittedTogether() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("draft", List.of("source"), factory())
                        .node("sink", List.of("draft"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = start(state, "source", 1);
        var before = state.index().topologySnapshots().get("/");
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                node("verify", "source"),
                                node("sink", "verify")));
        var change = state.preparePatch(candidate, 0, source.attempt(), Set.of());
        assertEquals(before, state.index().topologySnapshots().get("/"));
        assertEquals(0, state.topologyRevision());
        assertTrue(state.takeReady(1).isEmpty());
        var event = UUID.randomUUID();
        assertTrue(
                state.completePatch(
                                event,
                                source.attempt(),
                                change,
                                Values.of("x", 7),
                                Values.of("source", 9))
                        .accepted());
        assertEquals(1, state.topologyRevision());
        var topology = state.index().topologySnapshots().get("/");
        assertEquals(Set.of("source", "verify", "sink"), topology.active().keySet());
        assertEquals(2, topology.retired().size());
        assertTrue(
                topology.retired().values().stream()
                        .allMatch(
                                instance ->
                                        instance.node().attemptsStarted() == 0
                                                && instance.node().state() == NodeState.PENDING));
        var verify = start(state, "verify", 1);
        assertEquals(7, verify.inputs().get("source").require("x", Integer.class));
        assertEquals(9, verify.inherited().require("source", Integer.class));
        success(state, verify);
        var sink = start(state, "sink", 1);
        assertEquals(Set.of("verify"), sink.inputs().keySet());
        assertEquals(
                MerakJobResult.Status.SUCCEEDED,
                success(state, sink).terminal().orElseThrow().status());
        assertEquals(NodeState.RUNNING, before.active().get("source").node().state());
        assertEquals(
                CompletionRejection.TERMINAL,
                state.completePatch(event, source.attempt(), change, Values.empty(), Values.empty())
                        .rejection()
                        .orElseThrow());
    }

    @Test
    void unaffectedInFlightAttemptIsAcceptedAfterTopologyRevisionChanges() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("other", List.of(), factory())
                        .node("future", List.of("source", "other"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = start(state, "source", 2);
        var other = start(state, "other", 2);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                graph.nodes().get("other"),
                                node("future", "source", "other"),
                                node("new", "future")));
        var change = state.preparePatch(candidate, 0, source.attempt(), Set.of("future"));
        state.completePatch(
                UUID.randomUUID(), source.attempt(), change, Values.empty(), Values.empty());
        assertTrue(success(state, other).accepted());
        assertEquals(NodeState.SUCCEEDED, state.nodeSnapshot("other").state());
        var future = start(state, "future", 1);
        assertEquals(Set.of("source", "other"), future.inputs().keySet());
        success(state, future);
        assertTrue(success(state, start(state, "new", 1)).terminal().isPresent());
    }

    @Test
    void readyRegionCanBeRemovedWithoutLyingAboutSuccessAndNewHistoricalRootBecomesReady() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("ready", List.of(), factory())
                        .node("future", List.of("source"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = start(state, "source", 1);
        assertEquals(NodeState.READY, state.nodeSnapshot("ready").state());
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                graph.nodes().get("future"),
                                node("fresh")));
        var change = state.preparePatch(candidate, 0, source.attempt(), Set.of());
        state.completePatch(
                UUID.randomUUID(), source.attempt(), change, Values.empty(), Values.empty());
        assertFalse(state.index().snapshots().containsKey("ready"));
        var retired =
                state.index().topologySnapshots().get("/").retired().values().iterator().next();
        assertEquals(NodeState.READY, retired.node().state());
        assertEquals(0, retired.node().attemptsStarted());
        var activations = state.takeReady(3);
        assertEquals(
                Set.of("future", "fresh"),
                activations.stream()
                        .map(a -> a.node().id())
                        .collect(java.util.stream.Collectors.toSet()));
    }

    @Test
    void newEdgesConsumeHistoricalBranchSelectionWithoutForgingASelectedOutput() {
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "branch",
                                List.of(),
                                NodeControls.branch(Map.of("chosen", "old")),
                                factory())
                        .node("source", List.of(), factory())
                        .node("old", List.of("branch"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var branch = start(state, "branch", 2);
        var source = start(state, "source", 2);
        state.complete(
                UUID.randomUUID(),
                branch.attempt(),
                Values.of("private", 1),
                Values.empty(),
                null,
                Optional.of(Set.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        graph.withNodes(
                                List.of(
                                        graph.nodes().get("branch"),
                                        graph.nodes().get("source"),
                                        graph.nodes().get("old"),
                                        node("new", "branch"))));
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("branch"),
                                graph.nodes().get("source"),
                                graph.nodes().get("old"),
                                node("new", "old"),
                                node("tail", "source")));
        var change = state.preparePatch(candidate, 0, source.attempt(), Set.of());
        state.completePatch(
                UUID.randomUUID(), source.attempt(), change, Values.empty(), Values.empty());
        assertEquals(NodeState.SKIPPED, state.nodeSnapshot("new").state());
        assertEquals(0, state.nodeSnapshot("new").attemptsStarted());
        assertEquals(List.of("tail"), state.takeReady(2).stream().map(a -> a.node().id()).toList());
    }

    @Test
    void newAnyJoinSelectsHistoricalInputsDeterministicallyAndKeepsTheWinnerFrozen() {
        var graph =
                ActorAgentGraph.builder()
                        .node("a", List.of(), factory())
                        .node("b", List.of(), factory())
                        .node("source", List.of(), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var a = start(state, "a", 3);
        var b = start(state, "b", 3);
        var source = start(state, "source", 3);
        success(state, b);
        success(state, a);
        var join =
                new ActorAgentGraph.Node(
                        "join",
                        new LinkedHashSet<>(List.of("a", "b")),
                        List.of(factory()),
                        NodeBindings.none(),
                        NodeExecutionPolicy.defaults(),
                        NodeControls.join(JoinPolicy.ANY_SUCCESS),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("a"),
                                graph.nodes().get("b"),
                                graph.nodes().get("source"),
                                join));
        state.completePatch(
                UUID.randomUUID(),
                source.attempt(),
                state.preparePatch(candidate, 0, source.attempt(), Set.of()),
                Values.empty(),
                Values.empty());
        var ready = start(state, "join", 1);
        assertEquals(Optional.of("a"), ready.joinWinner());
        assertEquals(Set.of("a"), ready.inputs().keySet());
    }

    @Test
    void queuedTargetsAndStaleCandidateAreRejectedWithoutChangingTopologyOrReady() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("queued", List.of(), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = start(state, "source", 2);
        var queued = state.takeReady(2).get(0);
        var candidate = graph.withNodes(List.of(graph.nodes().get("source"), node("queued")));
        assertEquals(
                GraphEvolutionException.Reason.TARGET_STARTED,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        state.preparePatch(
                                                candidate, 0, source.attempt(), Set.of("queued")))
                        .reason());
        assertEquals(0, state.topologyRevision());
        assertTrue(success(state, queued).accepted());
        var added =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                graph.nodes().get("queued"),
                                node("new", "source")));
        assertEquals(
                GraphEvolutionException.Reason.REVISION_CONFLICT,
                assertThrows(
                                GraphEvolutionException.class,
                                () -> state.preparePatch(added, 1, source.attempt(), Set.of()))
                        .reason());
        assertEquals(0, state.topologyRevision());
        assertFalse(state.graph().nodes().containsKey("new"));
    }

    @Test
    void replacedLogicalIdRejectsOldGenerationEvenWithAnOtherwiseMatchingAttemptToken() {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), factory())
                        .node("future", List.of("source"), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var source = start(state, "source", 1);
        var candidate =
                graph.withNodes(List.of(graph.nodes().get("source"), node("future", "source")));
        state.completePatch(
                UUID.randomUUID(),
                source.attempt(),
                state.preparePatch(candidate, 0, source.attempt(), Set.of("future")),
                Values.empty(),
                Values.empty());
        var future = start(state, "future", 1);
        assertEquals(1, future.attempt().node().generation());
        var identity = future.attempt().node();
        var previousNode =
                new NodeIdentity(
                        identity.runId(),
                        identity.path(),
                        identity.nodeId(),
                        identity.iteration(),
                        0);
        var forged =
                new AttemptIdentity(
                        previousNode,
                        future.attempt().number(),
                        future.attempt().id(),
                        future.attempt().ownerEpoch(),
                        future.attempt().createdRevision());
        assertEquals(
                CompletionRejection.WRONG_NODE_INSTANCE,
                state.complete(UUID.randomUUID(), forged, Values.of("bad", 1), Values.empty(), null)
                        .rejection()
                        .orElseThrow());
        assertTrue(success(state, future).terminal().isPresent());
    }

    @Test
    void checkpointIdentityCodecPreservesGenerationAndTheOldZeroGenerationShape() {
        var node = new NodeIdentity(UUID.randomUUID(), "/", "node", 0, 0);
        assertFalse(CheckpointValues.node(node).containsKey("generation"));
        assertEquals(node, CheckpointValues.node(CheckpointValues.node(node)));
        var next = new NodeIdentity(node.runId(), node.path(), node.nodeId(), node.iteration(), 3);
        assertEquals(next, CheckpointValues.node(CheckpointValues.node(next)));
        var snapshot = new NodeSnapshot(next, NodeState.PENDING, 0, Optional.empty());
        assertEquals(
                snapshot, CheckpointValues.snapshot(node, CheckpointValues.snapshot(snapshot)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new NodeIdentity(node.runId(), "/", "node", 0, -1));
    }
}
