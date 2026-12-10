package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

class EvolvedCoordinatorCheckpointTest {
    private final AtomicInteger factories = new AtomicInteger();

    private TaskBinding task(int value) {
        var ref = new TaskReference("unit", "1");
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                ref,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            factories.incrementAndGet();
                            throw new AssertionError("Checkpoint must not invoke factories");
                        })
                .bind(ref, Values.of("value", value));
    }

    private ExecutionCoordinator coordinator(ActorAgentGraph graph) {
        return new ExecutionCoordinator(
                UUID.randomUUID(),
                graph,
                new AtomicReference<>(),
                new NodeSnapshotIndex(),
                Values.empty(),
                1);
    }

    private static Values json(Values values) throws Exception {
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        return CheckpointValues.object(
                mapper.readValue(mapper.writeValueAsBytes(values.asMap()), Map.class));
    }

    private static ExecutionCoordinator restore(ExecutionCoordinator original) throws Exception {
        return ExecutionCoordinator.restore(
                original.identitySnapshot().runId(),
                original.graph(),
                new AtomicReference<>(),
                new NodeSnapshotIndex(),
                json(original.checkpoint()),
                2);
    }

    private static void apply(
            ExecutionCoordinator coordinator,
            ActorAgentGraph candidate,
            String source,
            Set<String> replacements) {
        var attempt = coordinator.takeReady(1).get(0).attempt();
        assertEquals(source, attempt.node().nodeId());
        coordinator.started(attempt);
        var change =
                coordinator.preparePatch(
                        candidate, coordinator.topologyRevision(), attempt, replacements);
        assertTrue(
                coordinator
                        .completePatch(
                                UUID.randomUUID(),
                                attempt,
                                change,
                                Values.empty(),
                                Values.of(source, 1))
                        .accepted());
    }

    @AfterEach
    void noFactories() {
        assertEquals(0, factories.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hostPermittedLongIdentifiersSurviveAsActiveAndRetiredInstances(boolean retire)
            throws Exception {
        var unit = task(1);
        String longId = "n".repeat(300);
        var graph =
                ActorAgentGraph.builder(new GraphLimits(3, 2, 3, 1, 1024, 100_000))
                        .node("planner", List.of(), unit)
                        .node(longId, List.of("planner"), unit)
                        .node("tail", List.of("planner"), unit)
                        .build();
        var coordinator = coordinator(graph);
        if (retire)
            apply(
                    coordinator,
                    graph.withNodes(
                            List.of(graph.nodes().get("planner"), graph.nodes().get("tail"))),
                    "planner",
                    Set.of());
        var image = json(coordinator.captureCheckpoint().get());
        var restored =
                ExecutionCoordinator.restore(
                        coordinator.identitySnapshot().runId(),
                        coordinator.graph(),
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        image,
                        2);
        assertEquals(
                coordinator.index().topologySnapshot().active(),
                restored.index().topologySnapshot().active());
        assertEquals(
                coordinator.index().topologySnapshot().retired(),
                restored.index().topologySnapshot().retired());
    }

    @Test
    void revisionZeroScopesKeepTheirInitialInstanceIdsAcrossAllCheckpoints() throws Exception {
        var unit = task(1);
        var root = ActorAgentGraph.builder().node("parent", List.of(), unit).build();
        var coordinator = coordinator(root);
        var parent = coordinator.takeReady(1).get(0).attempt();
        coordinator.started(parent);
        coordinator.waiting(parent, NodeState.CHILD_WAIT);
        var generated =
                ActorAgentGraph.builder()
                        .node("fresh", List.of(), task(2))
                        .node("tail", List.of("fresh"), unit)
                        .build();
        var child =
                coordinator.childScope(
                        generated, Values.of("seed", 7), "/e." + parent.id() + "/", 0);
        var original = child.takeReady(1).get(0).attempt();
        var beforeRoot = coordinator.index().topologySnapshot();
        var beforeChild = child.index().topologySnapshot();
        var rootImage = json(coordinator.captureCheckpoint().get());
        var childImage = json(child.captureCheckpoint().get());
        assertEquals(5, rootImage.require("formatVersion", Integer.class));
        var recovered =
                ExecutionCoordinator.restore(
                        coordinator.identitySnapshot().runId(),
                        root,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        rootImage,
                        2);
        var restoredChild = recovered.restoreChildScope(generated, childImage);
        assertEquals(
                beforeRoot.active().get("parent").instanceId(),
                recovered.index().topologySnapshot().active().get("parent").instanceId());
        assertEquals(
                beforeChild.active().get("fresh").instanceId(),
                restoredChild.index().topologySnapshot().active().get("fresh").instanceId());
        assertEquals(
                beforeChild.active().get("tail"),
                restoredChild.index().topologySnapshot().active().get("tail"));
        assertEquals(original.id(), restoredChild.attempt("fresh").orElseThrow().id());
        assertEquals(2, restoredChild.attempt("fresh").orElseThrow().ownerEpoch());
        assertTrue(restoredChild.takeReady(10).isEmpty());
        assertEquals(5, recovered.checkpoint().require("formatVersion", Integer.class));
        assertEquals(5, restoredChild.checkpoint().require("formatVersion", Integer.class));
        var rootAgain = recovered.checkpoint();
        var childAgain = restoredChild.checkpoint();
        var nextRoot =
                ExecutionCoordinator.restore(
                        coordinator.identitySnapshot().runId(),
                        root,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        rootAgain,
                        3);
        var nextChild = nextRoot.restoreChildScope(generated, childAgain);
        assertEquals(
                restoredChild.index().topologySnapshot().active().get("fresh").instanceId(),
                nextChild.index().topologySnapshot().active().get("fresh").instanceId());
        nextChild.complete(
                UUID.randomUUID(),
                nextChild.attempt("fresh").orElseThrow(),
                Values.empty(),
                Values.empty(),
                null);
        assertEquals("tail", nextChild.takeReady(1).get(0).node().id());
    }

    private static Values with(Values original, String key, Object value) {
        var data = new LinkedHashMap<>(original.asMap());
        data.put(key, value);
        return Values.copyOf(data);
    }

    private static Values nested(Values original, String field, String key, Object value) {
        return with(
                original,
                field,
                with(CheckpointValues.object(CheckpointValues.get(original, field)), key, value)
                        .asMap());
    }

    private ExecutionCoordinator replaced() {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), unit)
                        .node("later", List.of("planner"), unit)
                        .node("future", List.of("later"), unit)
                        .build();
        var coordinator = coordinator(graph);
        var replacement =
                new ActorAgentGraph.Node(
                        "future",
                        new LinkedHashSet<>(List.of("later")),
                        List.of(task(2)),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        apply(
                coordinator,
                graph.withNodes(
                        List.of(
                                graph.nodes().get("planner"),
                                graph.nodes().get("later"),
                                replacement)),
                "planner",
                Set.of("future"));
        return coordinator;
    }

    @Test
    void deletionOnlyPatchMustPreserveRevisionInstancesAndRetiredHistoryAfterJsonRecovery()
            throws Exception {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), unit)
                        .node("removed", List.of("planner"), unit)
                        .node("tail", List.of("planner"), unit)
                        .build();
        var coordinator = coordinator(graph);
        var candidate =
                graph.withNodes(List.of(graph.nodes().get("planner"), graph.nodes().get("tail")));
        apply(coordinator, candidate, "planner", Set.of());
        var expected = coordinator.index().topologySnapshot();
        var recovered = restore(coordinator);
        var actual = recovered.index().topologySnapshot();
        assertEquals(
                1,
                actual.revision(),
                "A restored topology cannot silently return to revision zero");
        assertEquals(expected.active(), actual.active());
        assertEquals(expected.retired(), actual.retired());
        assertEquals(
                List.of("tail"),
                recovered.takeReady(1).stream().map(next -> next.node().id()).toList());
    }

    @Test
    void threeReplacementGenerationsKeepTheirIdentityAndDeclarationOrderAcrossJsonRecovery()
            throws Exception {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("p1", List.of(), unit)
                        .node("p2", List.of("p1"), unit)
                        .node("p3", List.of("p2"), unit)
                        .node("future", List.of("p3"), unit)
                        .build();
        var coordinator = coordinator(graph);
        for (int i = 1; i <= 3; i++) {
            var replacement =
                    new ActorAgentGraph.Node(
                            "future",
                            new LinkedHashSet<>(List.of("p3")),
                            List.of(task(i + 1)),
                            merak.graph.NodeBindings.none(),
                            merak.graph.NodeExecutionPolicy.defaults(),
                            merak.graph.NodeControls.defaults(),
                            java.util.Map.of(),
                            java.util.Map.of(),
                            java.util.Optional.empty());
            var nodes = new ArrayList<>(coordinator.graph().nodes().values());
            nodes.removeIf(node -> node.id().equals("future"));
            nodes.add(replacement);
            apply(coordinator, coordinator.graph().withNodes(nodes), "p" + i, Set.of("future"));
        }
        var expected = coordinator.index().topologySnapshot();
        var recovered = restore(coordinator);
        var actual = recovered.index().topologySnapshot();
        assertEquals(3, actual.revision());
        assertEquals(expected.active(), actual.active());
        assertEquals(expected.retired(), actual.retired());
        var next = recovered.takeReady(1).get(0);
        assertEquals(3, next.attempt().node().generation());
        assertEquals(2, next.attempt().ownerEpoch());
        var terminal =
                recovered
                        .complete(
                                UUID.randomUUID(),
                                next.attempt(),
                                Values.empty(),
                                Values.of("answer", 42),
                                null)
                        .terminal()
                        .orElseThrow();
        assertEquals(List.of("p1", "p2", "p3", "future"), List.copyOf(terminal.outputs().keySet()));
        assertEquals(42, terminal.result().require("answer", Integer.class));
    }

    @Test
    void delayedEncodingUsesTheCapturedDefinitionAndDoesNotObserveASubsequentPatch()
            throws Exception {
        var coordinator = replaced();
        var originalGraph = coordinator.graph();
        var image = coordinator.checkpoint();
        var captured = coordinator.captureCheckpoint();
        var candidate =
                originalGraph.withNodes(
                        List.of(
                                originalGraph.nodes().get("planner"),
                                originalGraph.nodes().get("later")));
        apply(coordinator, candidate, "later", Set.of());
        assertEquals(2, coordinator.topologyRevision());
        assertEquals(image, captured.get());
        var restored =
                ExecutionCoordinator.restore(
                        coordinator.identitySnapshot().runId(),
                        originalGraph,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        json(captured.get()),
                        2);
        assertEquals(1, restored.topologyRevision());
        assertTrue(restored.graph().nodes().containsKey("future"));
        assertEquals(1, restored.index().topologySnapshot().retired().size());
    }

    @Test
    void jdbcRoundTripKeepsOriginalPlanAndOldInstanceMessagesCannotCompleteTheNewGeneration()
            throws Exception {
        var unit = task(1);
        var initial =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), unit)
                        .node("later", List.of("planner"), unit)
                        .node("future", List.of("later"), unit)
                        .build();
        var coordinator = coordinator(initial);
        var replacement =
                new ActorAgentGraph.Node(
                        "future",
                        new LinkedHashSet<>(List.of("later")),
                        List.of(task(2)),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        apply(
                coordinator,
                initial.withNodes(
                        List.of(
                                initial.nodes().get("planner"),
                                initial.nodes().get("later"),
                                replacement)),
                "planner",
                Set.of("future"));
        var recorded = coordinator.index().topologySnapshot();
        var graph = coordinator.graph();
        var id = coordinator.identitySnapshot().runId();
        var data = new org.h2.jdbcx.JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new merak.store.JdbcRunStore(data)) {
            store.initialize();
            var reference =
                    PublishedGraph.prepare("effective", "1", "handlers.1", graph).reference();
            var run =
                    new merak.store.StoredRun(
                            id,
                            0,
                            1,
                            reference,
                            new TaskReference("coordinator", "2"),
                            java.time.Instant.now(),
                            Optional.empty(),
                            RunState.RUNNING,
                            true,
                            coordinator.checkpoint());
            assertTrue(store.create(run));
            var claimed = store.claim(id, 0, 1).orElseThrow();
            var index = new NodeSnapshotIndex();
            var recovered =
                    ExecutionCoordinator.restore(
                            id,
                            initial,
                            graph,
                            new AtomicReference<>(),
                            index,
                            claimed.checkpoint(),
                            claimed.ownerEpoch());
            assertSame(initial.plan(), recovered.index().plan().orElseThrow());
            assertSame(graph.plan(), index.topologySnapshot().plan());
            assertEquals(recorded.active(), index.topologySnapshot().active());
            var later = recovered.takeReady(1).get(0);
            recovered.complete(
                    UUID.randomUUID(), later.attempt(), Values.empty(), Values.empty(), null);
            var future = recovered.takeReady(1).get(0).attempt();
            var old =
                    new AttemptIdentity(
                            new NodeIdentity(id, "/", "future", 0, 0),
                            1,
                            UUID.randomUUID(),
                            2,
                            future.createdRevision());
            assertEquals(
                    CompletionRejection.WRONG_NODE_INSTANCE,
                    recovered
                            .complete(UUID.randomUUID(), old, Values.empty(), Values.empty(), null)
                            .rejection()
                            .orElseThrow());
            assertEquals(NodeState.QUEUED, recovered.nodeSnapshot("future").state());
            assertEquals(
                    MerakJobResult.Status.SUCCEEDED,
                    recovered
                            .complete(
                                    UUID.randomUUID(),
                                    future,
                                    Values.empty(),
                                    Values.of("answer", 42),
                                    null)
                            .terminal()
                            .orElseThrow()
                            .status());
        }
    }

    @Test
    void restoringThenDeletingAndReintroducingAnIdKeepsTheCompleteGenerationChain()
            throws Exception {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("p1", List.of(), unit)
                        .node("p2", List.of("p1"), unit)
                        .node("p3", List.of("p2"), unit)
                        .node("p4", List.of("p3"), unit)
                        .node("future", List.of("p4"), unit)
                        .build();
        var coordinator = coordinator(graph);
        var changed =
                new ActorAgentGraph.Node(
                        "future",
                        new LinkedHashSet<>(List.of("p4")),
                        List.of(task(2)),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        apply(
                coordinator,
                graph.withNodes(
                        List.of(
                                graph.nodes().get("p1"),
                                graph.nodes().get("p2"),
                                graph.nodes().get("p3"),
                                graph.nodes().get("p4"),
                                changed)),
                "p1",
                Set.of("future"));
        coordinator = restore(coordinator);
        var nodes = new ArrayList<>(coordinator.graph().nodes().values());
        nodes.removeIf(node -> node.id().equals("future"));
        apply(coordinator, coordinator.graph().withNodes(nodes), "p2", Set.of());
        var before = coordinator.index().topologySnapshot();
        var recovered =
                ExecutionCoordinator.restore(
                        coordinator.identitySnapshot().runId(),
                        coordinator.graph(),
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        json(coordinator.checkpoint()),
                        3);
        nodes.add(
                new ActorAgentGraph.Node(
                        "future",
                        new LinkedHashSet<>(List.of("p4")),
                        List.of(task(3)),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty()));
        apply(recovered, recovered.graph().withNodes(nodes), "p3", Set.of());
        var after = recovered.index().topologySnapshot();
        assertEquals(3, after.revision());
        assertEquals(2, after.active().get("future").node().identity().generation());
        assertEquals(6, after.active().get("future").declarationIndex());
        assertEquals(before.retired(), after.retired());
        var again =
                ExecutionCoordinator.restore(
                        recovered.identitySnapshot().runId(),
                        recovered.graph(),
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        json(recovered.checkpoint()),
                        4);
        assertEquals(after.active(), again.index().topologySnapshot().active());
        assertEquals(after.retired(), again.index().topologySnapshot().retired());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aPatchAfterRecoveryMustNotTurnAnUnselectedHistoricalBranchIntoASuccessInput(
            boolean evolved) throws Exception {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode(
                                "route",
                                List.of(),
                                NodeControls.branch(Map.of("chosen", "future")),
                                unit)
                        .node("p1", List.of(), unit)
                        .node("p2", List.of("p1"), unit)
                        .node("future", List.of("route", "p2"), unit)
                        .build();
        var coordinator = coordinator(graph);
        var roots = coordinator.takeReady(2);
        var route = roots.get(0).attempt();
        var p1 = roots.get(1).attempt();
        assertEquals("route", route.node().nodeId());
        coordinator.started(route);
        coordinator.started(p1);
        coordinator.complete(
                UUID.randomUUID(),
                route,
                Values.of("private", 7),
                Values.empty(),
                null,
                Optional.of(Set.of()));
        assertEquals(NodeState.PENDING, coordinator.nodeSnapshot("future").state());
        if (evolved) {
            var first = new ArrayList<>(graph.nodes().values());
            first.add(
                    new ActorAgentGraph.Node(
                            "tail",
                            new LinkedHashSet<>(List.of("p2")),
                            List.of(unit),
                            merak.graph.NodeBindings.none(),
                            merak.graph.NodeExecutionPolicy.defaults(),
                            merak.graph.NodeControls.defaults(),
                            java.util.Map.of(),
                            java.util.Map.of(),
                            java.util.Optional.empty()));
            coordinator.completePatch(
                    UUID.randomUUID(),
                    p1,
                    coordinator.preparePatch(graph.withNodes(first), 0, p1, Set.of()),
                    Values.empty(),
                    Values.empty());
        } else {
            coordinator.complete(UUID.randomUUID(), p1, Values.empty(), Values.empty(), null);
            assertEquals(5, coordinator.checkpoint().require("formatVersion", Integer.class));
            assertTrue(coordinator.checkpoint().asMap().containsKey("branchSelections"));
        }
        var recovered = restore(coordinator);
        var second = new ArrayList<>(recovered.graph().nodes().values());
        second.removeIf(node -> node.id().equals("future"));
        second.add(
                new ActorAgentGraph.Node(
                        "future",
                        new LinkedHashSet<>(List.of("route", "p2")),
                        List.of(task(2)),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty()));
        if (!evolved)
            second.add(
                    new ActorAgentGraph.Node(
                            "tail",
                            new LinkedHashSet<>(List.of("p2")),
                            List.of(unit),
                            merak.graph.NodeBindings.none(),
                            merak.graph.NodeExecutionPolicy.defaults(),
                            merak.graph.NodeControls.defaults(),
                            java.util.Map.of(),
                            java.util.Map.of(),
                            java.util.Optional.empty()));
        apply(recovered, recovered.graph().withNodes(second), "p2", Set.of("future"));
        assertEquals(
                NodeState.SKIPPED,
                recovered.nodeSnapshot("future").state(),
                "Recovering and recomputing an edge must retain the committed branch decision");
        assertEquals(
                List.of("tail"),
                recovered.takeReady(5).stream().map(node -> node.node().id()).toList());
    }

    @ParameterizedTest
    @ValueSource(strings = {"QUEUED", "RUNNING", "ASYNC_WAIT", "CHILD_WAIT", "WAITING_EVENT"})
    void activeReplacedGenerationIsReownedWithoutChangingItsInstanceOrReleasingAnyWork(String state)
            throws Exception {
        var coordinator = replaced();
        var later = coordinator.takeReady(1).get(0).attempt();
        coordinator.complete(UUID.randomUUID(), later, Values.empty(), Values.empty(), null);
        var attempt = coordinator.takeReady(1).get(0).attempt();
        var phase = NodeState.valueOf(state);
        if (phase != NodeState.QUEUED) {
            coordinator.started(attempt);
            if (phase != NodeState.RUNNING) coordinator.waiting(attempt, phase);
        }
        var before = coordinator.index().topologySnapshot();
        var recovered = restore(coordinator);
        var after = recovered.index().topologySnapshot();
        assertEquals(
                before.active().get("future").instanceId(),
                after.active().get("future").instanceId());
        assertEquals(before.retired(), after.retired());
        var owned = recovered.attempt("future").orElseThrow();
        assertEquals(attempt.id(), owned.id());
        assertEquals(2, owned.ownerEpoch());
        assertEquals(1, owned.node().generation());
        assertEquals(phase, recovered.nodeSnapshot("future").state());
        assertTrue(recovered.takeReady(10).isEmpty());
        assertEquals(
                CompletionRejection.WRONG_OWNER_EPOCH,
                recovered
                        .complete(UUID.randomUUID(), attempt, Values.empty(), Values.empty(), null)
                        .rejection()
                        .orElseThrow());
        assertTrue(
                recovered
                        .complete(UUID.randomUUID(), owned, Values.empty(), Values.empty(), null)
                        .terminal()
                        .isPresent());
    }

    @Test
    void
            revokedQueuedInstanceKeepsItsCancelledAttemptInRetiredHistoryWithoutChangingTheNewGeneration()
                    throws Exception {
        var unit = task(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("planner", List.of(), unit)
                        .node("queued", List.of(), unit)
                        .build();
        var coordinator = coordinator(graph);
        var active = coordinator.takeReady(2);
        var planner = active.get(0).attempt();
        var old = active.get(1).attempt();
        coordinator.started(planner);
        var candidate =
                graph.withNodes(
                        List.of(
                                graph.nodes().get("planner"),
                                new ActorAgentGraph.Node(
                                        "queued",
                                        new LinkedHashSet<>(List.of("planner")),
                                        List.of(task(2)),
                                        merak.graph.NodeBindings.none(),
                                        merak.graph.NodeExecutionPolicy.defaults(),
                                        merak.graph.NodeControls.defaults(),
                                        java.util.Map.of(),
                                        java.util.Map.of(),
                                        java.util.Optional.empty())));
        var change =
                coordinator.preparePatch(candidate, 0, planner, Set.of("queued"), Set.of("queued"));
        coordinator.completePatch(
                UUID.randomUUID(), planner, change, Values.empty(), Values.empty());
        var before = coordinator.index().topologySnapshot();
        var retired = before.retired().values().iterator().next().node();
        assertEquals(NodeState.CANCELLED, retired.state());
        assertEquals(old, retired.latestAttempt().orElseThrow().identity());
        var recovered = restore(coordinator);
        assertEquals(before.retired(), recovered.index().topologySnapshot().retired());
        var next = recovered.takeReady(1).get(0).attempt();
        assertEquals(1, next.node().generation());
        assertEquals(2, next.ownerEpoch());
        assertTrue(
                recovered
                        .complete(UUID.randomUUID(), old, Values.empty(), Values.empty(), null)
                        .rejection()
                        .isPresent());
        assertTrue(
                recovered
                        .complete(
                                UUID.randomUUID(),
                                next,
                                Values.empty(),
                                Values.of("answer", 42),
                                null)
                        .terminal()
                        .isPresent());
    }

    @ParameterizedTest
    @ValueSource(strings = {"foreign", "not_branch", "unknown_port", "duplicates", "not_array"})
    void invalidBranchDecisionsAreRejectedBeforePublishingAnyNodes(String corruption) {
        var coordinator = replaced();
        var checkpoint = coordinator.checkpoint();
        Object selected =
                switch (corruption) {
                    case "foreign" -> Map.of("missing", List.of());
                    case "not_branch" -> Map.of("planner", List.of());
                    case "unknown_port" -> Map.of("planner", List.of("private"));
                    case "duplicates" -> Map.of("planner", List.of("x", "x"));
                    case "not_array" -> Map.of("planner", "x");
                    default -> throw new AssertionError(corruption);
                };
        var index = new NodeSnapshotIndex();
        var identities =
                new AtomicReference<>(
                        RunIdentitySnapshot.empty(coordinator.identitySnapshot().runId()));
        var before = identities.get();
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        ExecutionCoordinator.restore(
                                coordinator.identitySnapshot().runId(),
                                coordinator.graph(),
                                identities,
                                index,
                                with(checkpoint, "branchSelections", selected),
                                2));
        assertTrue(index.snapshots().isEmpty());
        assertSame(before, identities.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format",
                "downgrade",
                "missing_topology",
                "topology_unknown",
                "topology_version",
                "revision_zero",
                "revision_ahead",
                "next_small",
                "next_large",
                "next_type",
                "active_missing",
                "active_duplicate",
                "active_unknown",
                "instance_duplicate",
                "declaration_duplicate",
                "declaration_negative",
                "declaration_order",
                "generation_negative",
                "generation_gap",
                "node_generation",
                "retired_missing",
                "retired_duplicate",
                "retired_uuid",
                "retired_foreign",
                "retired_path",
                "retired_generation",
                "retired_state",
                "retired_extra"
            })
    void corruptTopologyIsRejectedBeforeAnyNodeOrProtocolPublication(String mutation) {
        var coordinator = replaced();
        var checkpoint = coordinator.checkpoint();
        var topology = CheckpointValues.object(CheckpointValues.get(checkpoint, "topology"));
        var active = new ArrayList<Object>(CheckpointValues.list(topology, "active"));
        var retired = new ArrayList<Object>(CheckpointValues.list(topology, "retired"));
        var first = CheckpointValues.object(active.get(0));
        var last = CheckpointValues.object(active.get(active.size() - 1));
        var old = CheckpointValues.object(retired.get(0));
        Values invalid =
                switch (mutation) {
                    case "format" -> with(checkpoint, "formatVersion", 3);
                    case "downgrade" -> with(checkpoint, "formatVersion", 1);
                    case "missing_topology" -> {
                        var data = new LinkedHashMap<>(checkpoint.asMap());
                        data.remove("topology");
                        yield Values.copyOf(data);
                    }
                    case "topology_unknown" ->
                            with(checkpoint, "topology", with(topology, "unknown", true).asMap());
                    case "topology_version" -> nested(checkpoint, "topology", "formatVersion", 2);
                    case "revision_zero" -> nested(checkpoint, "topology", "revision", 0);
                    case "revision_ahead" ->
                            nested(checkpoint, "topology", "revision", Long.MAX_VALUE);
                    case "next_small" -> nested(checkpoint, "topology", "nextDeclarationIndex", 1);
                    case "next_large" ->
                            nested(checkpoint, "topology", "nextDeclarationIndex", Long.MAX_VALUE);
                    case "next_type" ->
                            nested(checkpoint, "topology", "nextDeclarationIndex", 4.0D);
                    case "active_missing" -> {
                        active.remove(0);
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "active_duplicate" -> {
                        active.add(first.asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "active_unknown" -> {
                        active.set(0, with(first, "nodeId", "unknown").asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "instance_duplicate" -> {
                        active.set(
                                active.size() - 1,
                                with(last, "instanceId", first.require("instanceId", String.class))
                                        .asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "declaration_duplicate" -> {
                        active.set(active.size() - 1, with(last, "declarationIndex", 0).asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "declaration_negative" -> {
                        active.set(0, with(first, "declarationIndex", -1).asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "declaration_order" -> {
                        Collections.reverse(active);
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "generation_negative" -> {
                        active.set(0, with(first, "generation", -1).asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "generation_gap" -> {
                        active.set(active.size() - 1, with(last, "generation", 0).asMap());
                        yield nested(checkpoint, "topology", "active", active);
                    }
                    case "node_generation" ->
                            nested(
                                    checkpoint,
                                    "nodes",
                                    "future",
                                    Map.of(
                                            "state",
                                            "PENDING",
                                            "attempts",
                                            0,
                                            "latest",
                                            List.of(),
                                            "generation",
                                            0));
                    case "retired_missing" -> nested(checkpoint, "topology", "retired", List.of());
                    case "retired_duplicate" -> {
                        retired.add(old.asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_uuid" -> {
                        retired.set(
                                0,
                                with(old, "instanceId", first.require("instanceId", String.class))
                                        .asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_foreign" -> {
                        retired.set(
                                0,
                                nested(old, "identity", "runId", UUID.randomUUID().toString())
                                        .asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_path" -> {
                        retired.set(0, nested(old, "identity", "path", "/foreign/").asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_generation" -> {
                        retired.set(0, nested(old, "snapshot", "generation", 1).asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_state" -> {
                        retired.set(0, nested(old, "snapshot", "state", "SUCCEEDED").asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    case "retired_extra" -> {
                        retired.set(0, with(old, "unknown", true).asMap());
                        yield nested(checkpoint, "topology", "retired", retired);
                    }
                    default -> throw new AssertionError(mutation);
                };
        var id = coordinator.identitySnapshot().runId();
        var index = new NodeSnapshotIndex();
        var protocol = new AtomicReference<>(RunIdentitySnapshot.empty(id));
        var before = protocol.get();
        var failure =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                ExecutionCoordinator.restore(
                                        id, coordinator.graph(), protocol, index, invalid, 2));
        assertTrue(index.snapshots().isEmpty());
        assertTrue(index.topologySnapshots().isEmpty());
        assertSame(before, protocol.get());
        assertNull(failure.getCause());
    }
}
