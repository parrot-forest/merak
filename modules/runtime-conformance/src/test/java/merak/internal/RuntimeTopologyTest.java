package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class RuntimeTopologyTest {
    private static final UUID RUN = UUID.randomUUID();

    private static ActorAgentGraph initial() {
        return ActorAgentGraph.builder()
                .node("source", List.of(), () -> context -> {})
                .node("future", List.of("source"), () -> context -> {})
                .node("sink", List.of("future"), () -> context -> {})
                .build();
    }

    private static Map<String, NodeSnapshot> states(ActorAgentGraph graph) {
        var result = new LinkedHashMap<String, NodeSnapshot>();
        for (var id : graph.nodes().keySet()) {
            var identity = new NodeIdentity(RUN, "/", id, 0, 0);
            var node = new NodeSnapshot(identity, NodeState.PENDING, 0, Optional.empty());
            if (id.equals("source")) {
                node = NodeLifecycle.ready(node);
                node =
                        NodeLifecycle.start(
                                node, new AttemptIdentity(identity, 1, UUID.randomUUID(), 0, 1));
            }
            result.put(id, node);
        }
        return result;
    }

    private static ActorAgentGraph.Node node(String name, List<String> dependencies) {
        return new ActorAgentGraph.Node(
                name,
                new LinkedHashSet<>(dependencies),
                List.of(() -> context -> {}),
                merak.graph.NodeBindings.none(),
                merak.graph.NodeExecutionPolicy.defaults(),
                merak.graph.NodeControls.defaults(),
                java.util.Map.of(),
                java.util.Map.of(),
                java.util.Optional.empty());
    }

    @Test
    void
            futureReplacementHasANewInstanceAndMonotonicDeclarationOrderWithoutChangingTheOldSnapshot() {
        var graph = initial();
        var topology = new RuntimeTopology(graph);
        var before = topology.nodes().get("future");
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                node("future", List.of("source")),
                                graph.nodes().get("sink")));
        var change = topology.prepare(candidate, 0, "source", states(graph), Set.of("future"));
        assertEquals(0, topology.revision());
        assertEquals(1, change.after().revision());
        assertSame(topology, change.before());
        assertSame(topology.nodes().get("source"), change.after().nodes().get("source"));
        assertSame(topology.nodes().get("sink"), change.after().nodes().get("sink"));
        assertNotEquals(before.instanceId(), change.after().nodes().get("future").instanceId());
        assertEquals(3, change.after().nodes().get("future").declarationIndex());
        assertEquals(
                List.of("source", "sink", "future"),
                change.after().graph().nodes().keySet().stream().toList());
        assertEquals(
                List.of("source", "future", "sink"), change.after().graph().topologicalOrder());
        assertEquals(Set.of("future"), change.changed());
        assertEquals(
                RuntimeTopology.Tombstone.of("future", before),
                change.after().tombstones().get(before.instanceId()));
        assertTrue(topology.tombstones().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> change.after().nodes().clear());
    }

    @Test
    void replacingARegionAndRebindingTheFutureSinkIsOneImmutableCandidate() {
        var graph = initial();
        var topology = new RuntimeTopology(graph);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                node("verify", List.of("source")),
                                node("compose", List.of("verify")),
                                node("sink", List.of("compose"))));
        var change = topology.prepare(candidate, 0, "source", states(graph), Set.of("sink"));
        assertEquals(Set.of("future"), change.removed());
        assertEquals(Set.of("verify", "compose"), change.added());
        assertFalse(change.after().nodes().containsKey("future"));
        assertEquals(Set.of("compose"), change.after().graph().nodes().get("sink").dependencies());
        assertEquals(Set.of("future"), topology.graph().nodes().get("sink").dependencies());
        assertEquals(2, change.after().tombstones().size());
        assertEquals(0, topology.revision());
    }

    @Test
    void startedQueuedWaitingRetryAndTerminalNodesCannotBeReplacedByPretendingTheyAreFutureNodes() {
        var graph = initial();
        var topology = new RuntimeTopology(graph);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                node("future", List.of("source")),
                                graph.nodes().get("sink")));
        for (var state :
                List.of(
                        NodeState.QUEUED,
                        NodeState.RUNNING,
                        NodeState.ASYNC_WAIT,
                        NodeState.CHILD_WAIT,
                        NodeState.WAITING_EVENT,
                        NodeState.RETRY_WAIT,
                        NodeState.SUCCEEDED,
                        NodeState.SKIPPED,
                        NodeState.FAILED,
                        NodeState.CANCELLED,
                        NodeState.TIMED_OUT)) {
            var snapshots = states(graph);
            var identity = snapshots.get("future").identity();
            var attempt = new AttemptIdentity(identity, 1, UUID.randomUUID(), 0, 1);
            snapshots.put(
                    "future",
                    new NodeSnapshot(
                            identity,
                            state,
                            1,
                            Optional.of(new AttemptSnapshot(attempt, AttemptState.RUNNING))));
            assertEquals(
                    GraphEvolutionException.Reason.TARGET_STARTED,
                    assertThrows(
                                    GraphEvolutionException.class,
                                    () ->
                                            topology.prepare(
                                                    candidate,
                                                    0,
                                                    "source",
                                                    snapshots,
                                                    Set.of("future")))
                            .reason());
        }
        assertEquals(0, topology.revision());
        assertTrue(topology.tombstones().isEmpty());
    }

    @Test
    void unrelatedRunningNodesKeepTheirGenerationWhenOnlyTheirFutureSuccessorChanges() {
        var graph = initial();
        var topology = new RuntimeTopology(graph);
        var snapshots = states(graph);
        var original = snapshots.get("future");
        snapshots.put(
                "future",
                NodeLifecycle.start(
                        NodeLifecycle.ready(original),
                        new AttemptIdentity(original.identity(), 1, UUID.randomUUID(), 0, 1)));
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                graph.nodes().get("future"),
                                node("sink", List.of("source", "future"))));
        var change = topology.prepare(candidate, 0, "source", snapshots, Set.of("sink"));
        assertSame(topology.nodes().get("future"), change.after().nodes().get("future"));
        assertEquals(Set.of("sink"), change.changed());
    }

    @Test
    void conflictsSourceChangesAndForeignScopeSnapshotsFailWithoutPartialState() {
        var graph = initial();
        var topology = new RuntimeTopology(graph);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("source"),
                                node("future", List.of("source")),
                                graph.nodes().get("sink")));
        assertEquals(
                GraphEvolutionException.Reason.REVISION_CONFLICT,
                assertThrows(
                                GraphEvolutionException.class,
                                () ->
                                        topology.prepare(
                                                candidate, 1, "source", states(graph), Set.of()))
                        .reason());
        assertThrows(
                GraphEvolutionException.class,
                () -> topology.prepare(candidate, 0, "source", states(graph), Set.of("source")));
        assertThrows(
                GraphEvolutionException.class,
                () -> topology.prepare(candidate, 0, "source", states(graph), Set.of("missing")));
        var snapshots = states(graph);
        snapshots.put(
                "future",
                new NodeSnapshot(
                        new NodeIdentity(UUID.randomUUID(), "/", "future", 0, 0),
                        NodeState.PENDING,
                        0,
                        Optional.empty()));
        assertThrows(
                GraphEvolutionException.class,
                () -> topology.prepare(candidate, 0, "source", snapshots, Set.of()));
        assertThrows(
                GraphEvolutionException.class,
                () -> topology.prepare(graph, 0, "source", states(graph), Set.of()));
        assertEquals(0, topology.revision());
        assertTrue(topology.tombstones().isEmpty());
    }

    @Test
    void immutableDefinitionChangesCannotIntroduceCyclesDuplicatesOrWeakenTheOriginalGraphLimits() {
        var graph = initial();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        graph.withNodes(
                                List.of(graph.nodes().get("source"), graph.nodes().get("source"))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        graph.withNodes(
                                List.of(
                                        node("source", List.of("sink")),
                                        graph.nodes().get("future"),
                                        graph.nodes().get("sink"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> graph.withNodes(List.of(graph.nodes().get("sink"))));
        var narrow =
                ActorAgentGraph.builder(new GraphLimits(1, 0, 1, 1, 16, 100_000))
                        .node("source", List.of(), () -> context -> {})
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        narrow.withNodes(
                                List.of(narrow.nodes().get("source"), node("extra", List.of()))));
    }

    @Test
    void candidateComparisonNeverCallsHostFactoryEqualsHashCodeOrToString() {
        java.util.function.Supplier<Task> hostile =
                new java.util.function.Supplier<>() {
                    @Override
                    public Task get() {
                        throw new AssertionError("Factory invoked");
                    }

                    @Override
                    public boolean equals(Object other) {
                        throw new AssertionError("Host equals invoked");
                    }

                    @Override
                    public int hashCode() {
                        throw new AssertionError("Host hash invoked");
                    }

                    @Override
                    public String toString() {
                        throw new AssertionError("Host renderer invoked");
                    }
                };
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), () -> context -> {})
                        .node("future", List.of("source"), hostile)
                        .build();
        var candidate =
                graph.withNodes(
                        List.of(graph.nodes().get("source"), node("future", List.of("source"))));
        var change =
                new RuntimeTopology(graph)
                        .prepare(candidate, 0, "source", states(graph), Set.of("future"));
        assertEquals(Set.of("future"), change.changed());
    }
}
