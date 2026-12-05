package merak.internal;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class CoordinatorScopeTest {
    @Test
    void childScopesShareProtocolButKeepNodeNamesAndTerminalStateSeparate() {
        var graph =
                ActorAgentGraph.builder().node("same", List.of(), () -> context -> fail()).build();
        var root = new ExecutionCoordinator(graph);
        var first = root.takeReady(1).get(0).attempt();
        root.started(first);
        root.waiting(first, NodeState.CHILD_WAIT);
        var child = root.childScope(graph, Values.of("n", 1), "/child/", 3);
        var second = child.takeReady(1).get(0).attempt();
        child.started(second);
        assertEquals(first.node().runId(), second.node().runId());
        assertEquals("/child/", second.node().path());
        assertEquals(3, second.node().iteration());
        assertEquals(
                CompletionRejection.WRONG_NODE_INSTANCE,
                root.complete(UUID.randomUUID(), second, Values.empty(), Values.empty(), null)
                        .rejection()
                        .orElseThrow());
        long revision = root.identitySnapshot().revision();
        assertEquals(
                MerakJobResult.Status.SUCCEEDED,
                child.complete(
                                UUID.randomUUID(),
                                second,
                                Values.empty(),
                                Values.of("child", 1),
                                null)
                        .terminal()
                        .orElseThrow()
                        .status());
        assertTrue(root.identitySnapshot().revision() > revision);
        assertEquals(1, root.identitySnapshot().acceptedCompletions());
        assertEquals(NodeState.CHILD_WAIT, root.nodeSnapshot("same").state());
        assertEquals(2, root.index().snapshots().size());
        root.complete(UUID.randomUUID(), first, Values.empty(), Values.of("parent", 1), null);
        assertEquals(2, root.identitySnapshot().acceptedCompletions());
        assertTrue(
                root.index().snapshots().values().stream()
                        .allMatch(node -> node.state() == NodeState.SUCCEEDED));
    }
}
