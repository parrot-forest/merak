package merak.internal;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.metrics.Metrics;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class CommittedEvolutionViewTest {
    @Test
    void aCapturedFrameCannotReadLaterOperationUpdatesOrBudgetChangesBeforeItsOwnConfirmation()
            throws Exception {
        var id = UUID.randomUUID();
        var metrics = Metrics.create();
        var hub = new EventHub(1, 2, 32, "confirmed-evolution", metrics);
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = global.run(id)) {
            var publication = new EventJournal(id, hub, 32);
            var candidate = new EventJournal(id, hub, 32, Optional.empty(), publication, 32);
            var identities = new AtomicReference<>(RunIdentitySnapshot.empty(id));
            var nodes = new NodeSnapshotIndex(candidate, identities, 32);
            var graph =
                    ActorAgentGraph.builder()
                            .node("planner", List.of(), () -> context -> {})
                            .build();
            var coordinator =
                    new ExecutionCoordinator(id, graph, identities, nodes, Values.empty(), 1);
            var submission =
                    new ExecutionProtocol.Submit(
                            id,
                            MerakJob.of("frame", graph),
                            System.nanoTime(),
                            identities,
                            new AtomicReference<>(RunSnapshot.accepted(id)),
                            nodes,
                            resources,
                            null,
                            null,
                            merak.runtime.ExecutionDescriptor.selected(
                                    merak.runtime.BackendId.AKKA,
                                    "platform",
                                    merak.MerakConfigurator.defaultConf().executionProfileCatalog(),
                                    merak.runtime.ExecutionDescriptor.SelectionReason
                                            .ENGINE_DEFAULT));
            var view = new CommittedRunView(id, publication);
            var query = new GraphEvolutionQuery(GraphEvolutionCursor.beginning(id), 1, 10000);
            var source =
                    new AttemptIdentity(
                            new NodeIdentity(id, "/", "planner", 0, 0), 1, UUID.randomUUID(), 1, 1);
            var document =
                    GraphDocument.of(
                            Values.copyOf(
                                    Map.of(
                                            "schemaVersion",
                                            1,
                                            "nodes",
                                            List.of(
                                                    Map.of(
                                                            "id",
                                                            "new",
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type",
                                                                            "unit",
                                                                            "version",
                                                                            "1",
                                                                            "config",
                                                                            Map.of(
                                                                                    "secret",
                                                                                    "private-config-marker"))))))));
            var request = GraphEvolutionRequest.subgraph("change", document, Values.empty());
            var entry = new EvolutionOperations().reserve("/", request, "a".repeat(64), 2);
            var limits = GraphEvolutionLimits.defaults();
            resources.admitNodes(1);
            resources.admitAttempt();
            var budget = resources.evolutionBudget();
            budget.propose(limits, request.documentBytes());
            resources.publishEvolutionUsage();
            publish(nodes, coordinator, source, entry, GraphEvolutionSnapshot.Phase.PROPOSED);
            var proposed = CommittedRunView.capture(submission);
            var firstEvents = nodes.stagedEvents();
            publish(nodes, coordinator, source, entry, GraphEvolutionSnapshot.Phase.VALIDATED);
            entry.accept();
            budget.apply(
                    budget.candidate(
                            limits,
                            new GraphStructureCost(1, 0, 1),
                            GraphEvolutionMode.EXECUTE_SUBGRAPH,
                            0,
                            0));
            resources.publishEvolutionUsage();
            publish(nodes, coordinator, source, entry, GraphEvolutionSnapshot.Phase.APPLIED);
            var applied = CommittedRunView.capture(submission);
            assertTrue(view.get().graphEvolutions(query).operations().isEmpty());
            assertTrue(view.get().topologies().isEmpty());
            assertTrue(view.get().evolutionUsage().isEmpty());
            assertEquals(
                    0,
                    metrics.graphEvolutionSnapshot()
                            .phases()
                            .get(GraphEvolutionMode.EXECUTE_SUBGRAPH)
                            .get(GraphEvolutionSnapshot.Phase.APPLIED));
            view.publish(proposed, firstEvents);
            nodes.confirmEvents(firstEvents.get(firstEvents.size() - 1).sequence());
            var firstPage = view.get().graphEvolutions(query);
            assertEquals(
                    GraphEvolutionSnapshot.Phase.PROPOSED, firstPage.operations().get(0).phase());
            assertEquals(0, view.get().evolutionUsage().orElseThrow().appliedOperations());
            assertEquals(
                    NodeState.READY,
                    view.get().topologies().get("/").active().get("planner").node().state());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            proposed.graphEvolutions(
                                    new GraphEvolutionQuery(
                                            new GraphEvolutionCursor(id, 3), 1, 10000)));
            int exact = ExpansionValues.bytes(firstPage.toValues().asMap(), 10000);
            assertEquals(
                    firstPage,
                    proposed.graphEvolutions(new GraphEvolutionQuery(query.cursor(), 1, exact)));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            proposed.graphEvolutions(
                                    new GraphEvolutionQuery(query.cursor(), 1, exact - 1)));
            view.publish(applied, nodes.stagedEvents());
            assertEquals(
                    GraphEvolutionSnapshot.Phase.APPLIED,
                    view.get().graphEvolutions(query).operations().get(0).phase());
            assertEquals(1, view.get().evolutionUsage().orElseThrow().appliedOperations());
            assertEquals(firstPage, proposed.graphEvolutions(query));
            assertFalse(firstPage.toValues().asMap().toString().contains("private-"));
            for (var phase :
                    List.of(
                            GraphEvolutionSnapshot.Phase.PROPOSED,
                            GraphEvolutionSnapshot.Phase.VALIDATED,
                            GraphEvolutionSnapshot.Phase.APPLIED))
                assertEquals(
                        1,
                        metrics.graphEvolutionSnapshot()
                                .phases()
                                .get(GraphEvolutionMode.EXECUTE_SUBGRAPH)
                                .get(phase));
            var beforeRestore = metrics.graphEvolutionSnapshot();
            new EventJournal(id, hub, 32).restore(publication.checkpoint());
            assertEquals(beforeRestore, metrics.graphEvolutionSnapshot());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            proposed.graphEvolutions(
                                    new GraphEvolutionQuery(
                                            GraphEvolutionCursor.beginning(UUID.randomUUID()),
                                            1,
                                            10000)));
            assertThrows(UnsupportedOperationException.class, () -> applied.topologies().clear());
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    private static void publish(
            NodeSnapshotIndex nodes,
            ExecutionCoordinator coordinator,
            AttemptIdentity source,
            EvolutionOperations.Entry operation,
            GraphEvolutionSnapshot.Phase phase) {
        var row =
                nodes.publishEvolution(
                                source,
                                operation,
                                phase,
                                operation.accepted(),
                                0,
                                Optional.empty(),
                                false)
                        .orElseThrow();
        coordinator.frameworkEvent(
                source, new TaskEvent("merak.graph", "EVOLUTION", row.eventMetadata()));
    }
}
