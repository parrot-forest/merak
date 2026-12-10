package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

class TopologyMessageIdentityTest {
    private static Supplier<Task> factory() {
        return () -> {
            throw new AssertionError("Coordinator must not invoke factories");
        };
    }

    private record Fixture(
            ExecutionCoordinator state,
            ExecutionCoordinator.Activation other,
            ExecutionCoordinator.Activation current) {}

    private static ExecutionCoordinator.Activation start(ExecutionCoordinator state, String id) {
        var activation = state.takeReady(2, 1).get(0);
        assertEquals(id, activation.node().id());
        assertTrue(state.started(activation.attempt()));
        return activation;
    }

    private static Fixture fixture() {
        var graph =
                ActorAgentGraph.builder()
                        .node("one", List.of(), factory())
                        .node("two", List.of("one"), factory())
                        .node("three", List.of("two"), factory())
                        .node("four", List.of("three"), factory())
                        .node("future", List.of("four"), factory())
                        .node("other", List.of(), factory())
                        .build();
        var state = new ExecutionCoordinator(graph);
        var first = start(state, "one");
        var other = start(state, "other");
        var snapshots = new ArrayList<ScopeTopologySnapshot>();
        snapshots.add(state.index().topologySnapshot());
        for (int revision = 0; revision < 4; revision++) {
            var source =
                    revision == 0
                            ? first
                            : start(state, List.of("one", "two", "three", "four").get(revision));
            var nodes = new ArrayList<>(state.graph().nodes().values());
            nodes.removeIf(node -> node.id().equals("future"));
            if (revision != 1)
                nodes.add(
                        new ActorAgentGraph.Node(
                                "future",
                                Set.of("four"),
                                List.of(factory()),
                                merak.graph.NodeBindings.none(),
                                merak.graph.NodeExecutionPolicy.defaults(),
                                merak.graph.NodeControls.defaults(),
                                java.util.Map.of(),
                                java.util.Map.of(),
                                java.util.Optional.empty()));
            var candidate = state.graph().withNodes(nodes);
            var replaced = revision == 0 || revision == 3 ? Set.of("future") : Set.<String>of();
            var change = state.preparePatch(candidate, revision, source.attempt(), replaced);
            assertTrue(
                    state.completePatch(
                                    UUID.randomUUID(),
                                    source.attempt(),
                                    change,
                                    Values.empty(),
                                    Values.empty())
                            .accepted());
            var topology = state.index().topologySnapshot();
            snapshots.add(topology);
            assertEquals(revision + 1, topology.revision());
            assertEquals(
                    other.attempt(),
                    state.nodeSnapshot("other").latestAttempt().orElseThrow().identity());
            if (revision == 1) assertFalse(topology.active().containsKey("future"));
            else
                assertEquals(
                        revision == 0 ? 1 : revision == 2 ? 2 : 3,
                        topology.active().get("future").node().identity().generation());
        }
        assertEquals(0, snapshots.get(0).active().get("future").node().identity().generation());
        var finalTopology = snapshots.get(4);
        assertEquals(
                Set.of(0L, 1L, 2L),
                finalTopology.retired().values().stream()
                        .map(node -> node.node().identity().generation())
                        .collect(java.util.stream.Collectors.toSet()));
        assertEquals(8, finalTopology.active().get("future").declarationIndex());
        assertEquals(
                4,
                Stream.concat(
                                finalTopology.retired().values().stream(),
                                Stream.of(finalTopology.active().get("future")))
                        .map(ScopeTopologySnapshot.Instance::instanceId)
                        .distinct()
                        .count());
        return new Fixture(state, other, start(state, "future"));
    }

    static Stream<Arguments> cases() {
        return Stream.of(
                        "generation",
                        "run",
                        "scope",
                        "iteration",
                        "uuid",
                        "number",
                        "owner",
                        "created")
                .flatMap(
                        kind ->
                                Stream.of(
                                                "started",
                                                "async",
                                                "child",
                                                "event",
                                                "complete",
                                                "failure",
                                                "retry",
                                                "expire",
                                                "stop",
                                                "metadata",
                                                "release")
                                        .map(message -> Arguments.of(kind, message)));
    }

    private static AttemptIdentity forged(AttemptIdentity source, String kind) {
        var node = source.node();
        var identity =
                new NodeIdentity(
                        kind.equals("run") ? UUID.randomUUID() : node.runId(),
                        kind.equals("scope") ? "/foreign/" : node.path(),
                        node.nodeId(),
                        kind.equals("iteration") ? node.iteration() + 1 : node.iteration(),
                        kind.equals("generation") ? node.generation() - 1 : node.generation());
        return new AttemptIdentity(
                identity,
                kind.equals("number") ? source.number() + 1 : source.number(),
                kind.equals("uuid") ? UUID.randomUUID() : source.id(),
                kind.equals("owner") ? source.ownerEpoch() + 1 : source.ownerEpoch(),
                kind.equals("created") ? source.createdRevision() + 1 : source.createdRevision());
    }

    private static CompletionRejection reason(String kind) {
        return switch (kind) {
            case "run" -> CompletionRejection.WRONG_RUN;
            case "generation", "scope", "iteration" -> CompletionRejection.WRONG_NODE_INSTANCE;
            case "owner" -> CompletionRejection.WRONG_OWNER_EPOCH;
            default -> CompletionRejection.WRONG_ATTEMPT;
        };
    }

    @ParameterizedTest
    @MethodSource("cases")
    void oldOrForgedMessagesCannotMutateTheRecreatedGenerationOrBlockAnUnrelatedOldRevision(
            String kind, String message) {
        var fixture = fixture();
        var state = fixture.state();
        var bad = forged(fixture.current().attempt(), kind);
        var before = state.index().scopeSnapshots();
        var identity = state.identitySnapshot();
        switch (message) {
            case "started" -> assertFalse(state.started(bad));
            case "async" -> assertFalse(state.waiting(bad, NodeState.ASYNC_WAIT));
            case "child" -> assertFalse(state.waiting(bad, NodeState.CHILD_WAIT));
            case "event" -> assertFalse(state.waiting(bad, NodeState.WAITING_EVENT));
            case "complete" ->
                    assertEquals(
                            reason(kind),
                            state.complete(
                                            UUID.randomUUID(),
                                            bad,
                                            Values.of("bad", 99),
                                            Values.of("answer", 99),
                                            null)
                                    .rejection()
                                    .orElseThrow());
            case "failure" ->
                    assertEquals(
                            reason(kind),
                            state.complete(
                                            UUID.randomUUID(),
                                            bad,
                                            Values.empty(),
                                            Values.empty(),
                                            new IllegalStateException())
                                    .rejection()
                                    .orElseThrow());
            case "retry" ->
                    assertEquals(
                            reason(kind),
                            state.retry(UUID.randomUUID(), bad).rejection().orElseThrow());
            case "expire" ->
                    assertTrue(
                            state.retryExpired(bad, new java.util.concurrent.TimeoutException())
                                    .isEmpty());
            case "stop" -> assertTrue(state.stopped(bad).isEmpty());
            case "metadata" ->
                    assertFalse(
                            state.taskEvent(bad, new TaskEvent("host", "late", Values.empty())));
            case "release" -> assertFalse(state.releaseRetry(bad));
            default -> throw new AssertionError(message);
        }
        assertEquals(before, state.index().scopeSnapshots());
        assertEquals(4, state.topologyRevision());
        assertEquals(identity.revision(), state.identitySnapshot().revision());
        assertEquals(
                identity.acceptedCompletions(), state.identitySnapshot().acceptedCompletions());
        assertTrue(state.takeReady(2).isEmpty());
        assertTrue(
                state.complete(
                                UUID.randomUUID(),
                                fixture.other().attempt(),
                                Values.empty(),
                                Values.of("other", 7),
                                null)
                        .accepted());
        var result =
                state.complete(
                                UUID.randomUUID(),
                                fixture.current().attempt(),
                                Values.of("answer", 42),
                                Values.of("answer", 42),
                                null)
                        .terminal()
                        .orElseThrow();
        assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
        assertEquals(42, result.result().require("answer", Integer.class));
        assertFalse(result.result().get("bad").isPresent());
    }
}
