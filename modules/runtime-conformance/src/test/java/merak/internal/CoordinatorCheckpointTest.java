package merak.internal;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class CoordinatorCheckpointTest {
    private final AtomicInteger factories = new AtomicInteger();

    private TaskBinding binding(int configuration) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                new TaskReference("noop", "1"),
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        values -> {
                            factories.incrementAndGet();
                            throw new AssertionError("Checkpoint must not construct tasks");
                        })
                .bind(new TaskReference("noop", "1"), Values.of("configuration", configuration));
    }

    private ActorAgentGraph diamond() {
        var task = binding(1);
        return ActorAgentGraph.builder()
                .node("root", List.of(), task)
                .node("right", List.of("root"), task)
                .node("left", List.of("root"), task)
                .node("join", List.of("left", "right"), task)
                .build();
    }

    private static ExecutionCoordinator state(ActorAgentGraph graph) {
        return new ExecutionCoordinator(
                UUID.randomUUID(),
                graph,
                new AtomicReference<>(),
                new NodeSnapshotIndex(),
                Values.empty(),
                1);
    }

    private static ExecutionCoordinator restore(
            ExecutionCoordinator source, ActorAgentGraph graph, long epoch) {
        return restore(source.checkpoint(), source.identitySnapshot().runId(), graph, epoch);
    }

    private static ExecutionCoordinator restore(
            Values checkpoint, UUID id, ActorAgentGraph graph, long epoch) {
        return ExecutionCoordinator.restore(
                id, graph, new AtomicReference<>(), new NodeSnapshotIndex(), checkpoint, epoch);
    }

    private static ExecutionCoordinator.Transition complete(
            ExecutionCoordinator state, String node, Values output, Values result) {
        return state.complete(
                UUID.randomUUID(), state.attempt(node).orElseThrow(), output, result, null);
    }

    private static Values defaultValue(Object value) {
        var map = new merak.core.base.ValueMap();
        map.setObject(value);
        return Values.from(map);
    }

    @AfterEach
    void noHostFactoryWasExecuted() {
        assertEquals(0, factories.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 6})
    void onlyTheCompleteCurrentCoordinatorFormatCanBeRestored(int version) {
        var graph = diamond();
        var coordinator = state(graph);
        Values current = coordinator.checkpoint();
        assertEquals(5, current.require("formatVersion", Integer.class));
        assertTrue(
                current.asMap()
                        .keySet()
                        .containsAll(
                                Set.of(
                                        "topology",
                                        "branchSelections",
                                        "held",
                                        "claimedHolds",
                                        "stopping")));
        var changed = new LinkedHashMap<>(current.asMap());
        changed.put("formatVersion", version);
        assertEquals(
                InvalidCheckpointException.Reason.DATA,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        restore(
                                                Values.copyOf(changed),
                                                coordinator.identitySnapshot().runId(),
                                                graph,
                                                2))
                        .reason());
    }

    @ParameterizedTest
    @ValueSource(strings = {"topology", "branchSelections", "held", "claimedHolds", "stopping"})
    void requiredCurrentFieldsCannotBeReconstructedFromMissingData(String field) {
        var graph = diamond();
        var coordinator = state(graph);
        var incomplete = new LinkedHashMap<>(coordinator.checkpoint().asMap());
        incomplete.remove(field);
        assertEquals(
                InvalidCheckpointException.Reason.DATA,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        restore(
                                                Values.copyOf(incomplete),
                                                coordinator.identitySnapshot().runId(),
                                                graph,
                                                2))
                        .reason());
    }

    @Test
    void realJdbcCheckpointPreservesCompletedValuesActiveAttemptsReadyOrderAndOwnerFencing() {
        var graph = diamond();
        var source = state(graph);
        source.takeReady(2);
        complete(source, "root", Values.of("root", 1L), defaultValue(42));
        source.takeReady(2);
        complete(source, "left", Values.of("left", 3), Values.of("shared", 3));
        var originalAttempt = source.attempt("right").orElseThrow();
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        Values checkpoint = source.checkpoint();
        var reference = PublishedGraph.prepare("diamond", "1", "handlers.1", graph).reference();
        var record =
                new StoredRun(
                        source.identitySnapshot().runId(),
                        0,
                        1,
                        reference,
                        new TaskReference("coordinator", "1"),
                        Instant.now(),
                        Optional.empty(),
                        RunState.RUNNING,
                        false,
                        checkpoint);
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            assertTrue(store.create(record));
            var claimed = store.claim(record.runId(), 0, 1).orElseThrow();
            var recovered =
                    restore(claimed.checkpoint(), record.runId(), graph, claimed.ownerEpoch());
            assertEquals(2, recovered.identitySnapshot().acceptedCompletions());
            assertTrue(recovered.takeReady(10).isEmpty());
            assertEquals(NodeState.SUCCEEDED, recovered.nodeSnapshot("left").state());
            assertEquals(1, recovered.nodeSnapshot("right").attemptsStarted());
            var owned = recovered.attempt("right").orElseThrow();
            assertEquals(originalAttempt.id(), owned.id());
            assertEquals(2, owned.ownerEpoch());
            assertEquals(
                    CompletionRejection.WRONG_OWNER_EPOCH,
                    recovered
                            .complete(
                                    UUID.randomUUID(),
                                    originalAttempt,
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .rejection()
                            .orElseThrow());
            complete(recovered, "right", Values.of("right", 2), Values.of("shared", 2));
            var join = recovered.takeReady(2).get(0);
            assertEquals(List.of("left", "right"), List.copyOf(join.inputs().keySet()));
            assertEquals(3, join.inherited().require("shared", Integer.class));
            assertEquals(42, join.inherited().defaultValue());
            assertEquals(
                    1L,
                    recovered
                            .nodeSnapshot("left")
                            .latestAttempt()
                            .orElseThrow()
                            .identity()
                            .ownerEpoch());
            var terminal =
                    complete(recovered, "join", Values.empty(), Values.of("answer", 42))
                            .terminal()
                            .orElseThrow();
            assertEquals(MerakJobResult.Status.SUCCEEDED, terminal.status());
            assertEquals(4, recovered.identitySnapshot().acceptedCompletions());
            assertEquals(
                    List.of("root", "right", "left", "join"),
                    List.copyOf(terminal.outputs().keySet()));
            assertEquals(42, terminal.result().defaultValue());
            assertEquals(checkpoint, source.checkpoint());
            assertEquals(1, source.attempt("right").orElseThrow().ownerEpoch());
        }
    }

    @Test
    void anySuccessWinnerAndFrozenInputSnapshotSurviveACompletionThatArrivesLater() {
        var task = binding(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("slow", List.of(), task)
                        .node("fast", List.of(), task)
                        .controlledNode(
                                "join",
                                List.of("slow", "fast"),
                                new NodeControls(Map.of(), JoinPolicy.ANY_SUCCESS, Set.of()),
                                task)
                        .build();
        var source = state(graph);
        source.takeReady(3);
        complete(source, "fast", Values.of("fast", 1), Values.of("winner", "fast"));
        complete(source, "slow", Values.of("slow", 9), Values.of("winner", "slow"));
        var recovered = restore(source, graph, 2);
        var join = recovered.takeReady(1).get(0);
        assertEquals(Optional.of("fast"), join.joinWinner());
        assertEquals(Set.of("fast"), join.inputs().keySet());
        assertEquals(NodeState.PENDING, join.inputOutcomes().get("slow").state());
        assertEquals("fast", join.inherited().require("winner", String.class));
        assertEquals(2, recovered.identitySnapshot().acceptedCompletions());
        assertTrue(
                complete(recovered, "join", Values.empty(), Values.empty()).terminal().isPresent());
    }

    @Test
    void skippedBranchesDoNotBecomeReadyOrConsumeAnAttemptAfterRestore() {
        var task = binding(1);
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "route",
                                List.of(),
                                NodeControls.branch(Map.of("left", "left", "right", "right")),
                                task)
                        .node("left", List.of("route"), task)
                        .node("right", List.of("route"), task)
                        .controlledNode(
                                "join",
                                List.of("left", "right"),
                                new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of()),
                                task)
                        .build();
        var source = state(graph);
        source.takeReady(1);
        source.complete(
                UUID.randomUUID(),
                source.attempt("route").orElseThrow(),
                Values.empty(),
                Values.empty(),
                null,
                Optional.of(Set.of("left")));
        var recovered = restore(source, graph, 2);
        assertEquals(NodeState.SKIPPED, recovered.nodeSnapshot("right").state());
        assertEquals(0, recovered.nodeSnapshot("right").attemptsStarted());
        assertEquals(
                List.of("left"),
                recovered.takeReady(2).stream().map(item -> item.node().id()).toList());
        complete(recovered, "left", Values.of("answer", 42), Values.empty());
        var join = recovered.takeReady(1).get(0);
        assertEquals(NodeState.SKIPPED, join.inputOutcomes().get("right").state());
        assertEquals(Set.of("left"), join.inputs().keySet());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retryWaitAndAlreadyReleasedRetryKeepTheirCountAndUseNewOwner(boolean released) {
        var graph = ActorAgentGraph.builder().node("node", List.of(), binding(1)).build();
        var source = state(graph);
        var original = source.takeReady(1).get(0).attempt();
        source.retry(UUID.randomUUID(), original, AttemptState.TIMED_OUT);
        if (released) assertTrue(source.releaseRetry(original));
        var recovered = restore(source, graph, 2);
        var failed = recovered.attempt("node").orElseThrow();
        assertEquals(original.id(), failed.id());
        assertEquals(2, failed.ownerEpoch());
        assertFalse(recovered.releaseRetry(original));
        if (!released) assertTrue(recovered.releaseRetry(failed));
        var next = recovered.takeReady(1).get(0).attempt();
        assertEquals(2, next.number());
        assertEquals(2, next.ownerEpoch());
        assertNotEquals(original.id(), next.id());
        assertTrue(next.createdRevision() > original.createdRevision());
        assertTrue(
                complete(recovered, "node", Values.empty(), Values.empty()).terminal().isPresent());
        assertEquals(2, recovered.identitySnapshot().acceptedCompletions());
    }

    @ParameterizedTest
    @ValueSource(strings = {"QUEUED", "RUNNING", "ASYNC_WAIT", "CHILD_WAIT", "WAITING_EVENT"})
    void activeAttemptsAreOwnedButNeverAutomaticallyRerunByHydration(String phase) {
        var graph = ActorAgentGraph.builder().node("node", List.of(), binding(1)).build();
        var source = state(graph);
        var original = source.takeReady(1).get(0).attempt();
        var next = NodeState.valueOf(phase);
        if (next != NodeState.QUEUED) {
            source.started(original);
            if (next != NodeState.RUNNING) source.waiting(original, next);
        }
        var recovered = restore(source, graph, 2);
        assertEquals(next, recovered.nodeSnapshot("node").state());
        assertTrue(recovered.takeReady(20).isEmpty());
        assertEquals(
                next == NodeState.QUEUED || next == NodeState.RUNNING ? 1 : 0,
                recovered.workingCount());
        assertEquals(
                next == NodeState.CHILD_WAIT || next == NodeState.WAITING_EVENT,
                recovered.eventBlocked());
        assertEquals(2, recovered.attempt("node").orElseThrow().ownerEpoch());
    }

    @Test
    void childScopesRestoreIntoTheOriginalSharedProtocolAndIndexWithoutArtificialInitialEvents() {
        var task = binding(1);
        var parentGraph = ActorAgentGraph.builder().node("parent", List.of(), task).build();
        var childGraph =
                ActorAgentGraph.builder()
                        .node("first", List.of(), task)
                        .node("second", List.of(), task)
                        .build();
        var parent = state(parentGraph);
        var staged = parent.takeReady(1).get(0).attempt();
        parent.started(staged);
        parent.waiting(staged, NodeState.CHILD_WAIT);
        var child =
                parent.childScope(
                        childGraph, Values.of("carry", 7), "/loop.parent.token/iteration.3/", 3);
        child.takeReady(2);
        complete(child, "first", Values.of("first", 1), Values.of("n", 1));
        var parentData = parent.checkpoint();
        var childData = child.checkpoint();
        var recovered = restore(parentData, parent.identitySnapshot().runId(), parentGraph, 2);
        var restoredChild = recovered.restoreChildScope(childGraph, childData);
        assertEquals(3, restoredChild.nodeSnapshot("second").identity().iteration());
        assertEquals(NodeState.SUCCEEDED, restoredChild.nodeSnapshot("first").state());
        assertEquals(2, restoredChild.attempt("second").orElseThrow().ownerEpoch());
        assertEquals(3, recovered.index().snapshots().size());
        assertTrue(
                complete(restoredChild, "second", Values.empty(), Values.of("n", 2))
                        .terminal()
                        .isPresent());
        assertEquals(2, recovered.identitySnapshot().acceptedCompletions());
        assertTrue(
                complete(recovered, "parent", Values.empty(), Values.of("answer", 42))
                        .terminal()
                        .isPresent());
        assertEquals(3, restoredChild.identitySnapshot().acceptedCompletions());
        assertThrows(
                InvalidCheckpointException.class,
                () -> recovered.restoreChildScope(childGraph, childData));
    }

    @Test
    void graphConfigurationAndNonVersionedFactoriesCannotBeSilentlyRebound() {
        var graph = ActorAgentGraph.builder().node("node", List.of(), binding(1)).build();
        var source = state(graph);
        var changed = ActorAgentGraph.builder().node("node", List.of(), binding(2)).build();
        assertEquals(
                InvalidCheckpointException.Reason.GRAPH,
                assertThrows(InvalidCheckpointException.class, () -> restore(source, changed, 2))
                        .reason());
        var opaque =
                new ExecutionCoordinator(
                        ActorAgentGraph.builder()
                                .node(
                                        "node",
                                        List.of(),
                                        () -> {
                                            factories.incrementAndGet();
                                            throw new AssertionError();
                                        })
                                .build());
        assertEquals(
                InvalidCheckpointException.Reason.GRAPH,
                assertThrows(InvalidCheckpointException.class, opaque::checkpoint).reason());
    }

    @Test
    void finishedScopeStaysFinishedAndNeverReleasesCompletedWorkAgain() {
        var graph = ActorAgentGraph.builder().node("node", List.of(), binding(1)).build();
        var source = state(graph);
        source.takeReady(1);
        complete(source, "node", Values.of("answer", 42), Values.empty());
        var recovered = restore(source, graph, 2);
        assertTrue(recovered.isFinished());
        assertTrue(recovered.takeReady(100).isEmpty());
        assertEquals(1, recovered.attempt("node").orElseThrow().ownerEpoch());
        assertEquals(1, recovered.identitySnapshot().acceptedCompletions());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "version",
                "unknown",
                "identity",
                "hash",
                "path",
                "iteration",
                "epoch",
                "accepted",
                "counter_type",
                "ready_duplicate",
                "ready_missing",
                "node_missing",
                "node_state",
                "edge_source",
                "outcome",
                "winner",
                "hidden_object"
            })
    void malformedOrInconsistentDataFailsBeforePublishingNodesOrInvokingFactories(String mutation) {
        var graph = diamond();
        var source = state(graph);
        var checkpoint = source.checkpoint();
        var nodes =
                new LinkedHashMap<>(
                        CheckpointValues.object(CheckpointValues.get(checkpoint, "nodes")).asMap());
        Values invalid =
                switch (mutation) {
                    case "version" -> with(checkpoint, "formatVersion", 99);
                    case "unknown" -> with(checkpoint, "unknown", true);
                    case "identity" -> with(checkpoint, "runId", UUID.randomUUID().toString());
                    case "hash" -> with(checkpoint, "definitionHash", "f".repeat(64));
                    case "path" -> with(checkpoint, "path", "private_credential");
                    case "iteration" -> with(checkpoint, "iteration", -1);
                    case "epoch" -> withNested(checkpoint, "protocol", "ownerEpoch", 2);
                    case "accepted" -> withNested(checkpoint, "protocol", "accepted", 9);
                    case "counter_type" -> withNested(checkpoint, "protocol", "revision", 1.0D);
                    case "ready_duplicate" -> with(checkpoint, "ready", List.of("root", "root"));
                    case "ready_missing" -> with(checkpoint, "ready", List.of());
                    case "node_missing" -> {
                        nodes.remove("root");
                        yield with(checkpoint, "nodes", nodes);
                    }
                    case "node_state" -> {
                        nodes.put(
                                "root",
                                Map.of("state", "SUCCEEDED", "attempts", 0, "latest", List.of()));
                        yield with(checkpoint, "nodes", nodes);
                    }
                    case "edge_source" ->
                            withNested(
                                    checkpoint,
                                    "edges",
                                    "join",
                                    Map.of("private_credential", "SUCCEEDED"));
                    case "outcome" ->
                            with(
                                    checkpoint,
                                    "outcomes",
                                    Map.of(
                                            "root",
                                            CheckpointValues.outcome(
                                                    InputOutcome.state(NodeState.FAILED))));
                    case "winner" -> with(checkpoint, "winners", Map.of("join", "left"));
                    case "hidden_object" ->
                            with(
                                    checkpoint,
                                    "private_credential",
                                    new Object() {
                                        @Override
                                        public String toString() {
                                            throw new AssertionError(
                                                    "Cannot serialize arbitrary object");
                                        }
                                    });
                    default -> throw new AssertionError(mutation);
                };
        var index = new NodeSnapshotIndex();
        var identities =
                new AtomicReference<>(RunIdentitySnapshot.empty(source.identitySnapshot().runId()));
        var before = identities.get();
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                ExecutionCoordinator.restore(
                                        source.identitySnapshot().runId(),
                                        graph,
                                        identities,
                                        index,
                                        invalid,
                                        2));
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("private_credential"));
        assertTrue(index.snapshots().isEmpty());
        assertSame(before, identities.get());
    }

    @Test
    void repeatedCheckpointRestoresMatchUninterruptedExecutionAcrossRandomDagCompletionOrders() {
        for (int seed = 0; seed < 15; seed++) {
            var task = binding(1);
            var random = new Random(seed);
            var builder = ActorAgentGraph.builder();
            for (int i = 0; i < 30; i++) {
                var dependencies = new ArrayList<String>();
                for (int j = 0; j < i; j++) if (random.nextInt(8) == 0) dependencies.add("n" + j);
                builder.node("n" + i, dependencies, task);
            }
            var graph = builder.build();
            var baseline = state(graph);
            var candidate = state(graph);
            var active = new ArrayList<String>();
            long epoch = 1;
            ExecutionCoordinator.Terminal expected = null, actual = null;
            while (!baseline.isFinished()) {
                var original = baseline.takeReady(4);
                var restored = candidate.takeReady(4);
                assertEquals(
                        original.stream().map(value -> value.node().id()).toList(),
                        restored.stream().map(value -> value.node().id()).toList());
                for (int i = 0; i < original.size(); i++) {
                    assertEquals(original.get(i).inputs(), restored.get(i).inputs());
                    assertEquals(original.get(i).inherited(), restored.get(i).inherited());
                    assertEquals(original.get(i).inputOutcomes(), restored.get(i).inputOutcomes());
                    active.add(original.get(i).node().id());
                }
                String id = active.remove(random.nextInt(active.size()));
                var result = Values.of("shared", Integer.parseInt(id.substring(1)));
                var output = Values.of("output", id);
                expected = complete(baseline, id, output, result).terminal().orElse(null);
                actual = complete(candidate, id, output, result).terminal().orElse(null);
                if (!candidate.isFinished() && random.nextBoolean())
                    candidate = restore(candidate, graph, ++epoch);
            }
            assertNotNull(expected);
            assertNotNull(actual);
            assertEquals(expected.outputs(), actual.outputs());
            assertEquals(expected.result(), actual.result());
            assertEquals(30, candidate.identitySnapshot().acceptedCompletions());
        }
    }

    private static Values with(Values source, String key, Object value) {
        var data = new LinkedHashMap<>(source.asMap());
        data.put(key, value);
        return Values.copyOf(data);
    }

    private static Values withNested(Values source, String container, String key, Object value) {
        var data =
                with(CheckpointValues.object(CheckpointValues.get(source, container)), key, value);
        return with(source, container, data.asMap());
    }
}
