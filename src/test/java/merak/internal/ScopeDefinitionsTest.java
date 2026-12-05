package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class ScopeDefinitionsTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private record Fixture(
            ActorAgentGraph initial,
            ExecutionCoordinator coordinator,
            EvolutionOperations operations,
            Values frame) {}

    private static Values with(Values data, String key, Object value) {
        var result = new LinkedHashMap<>(data.asMap());
        result.put(key, value);
        return Values.copyOf(result);
    }

    private static Fixture fixture() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> {
                                    throw new AssertionError(
                                            "Definition recovery cannot create tasks");
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var builder = ActorAgentGraph.builder();
        for (int i = 1; i <= 4; i++)
            builder.evolvingNode(
                    "p" + i,
                    i == 1 ? List.of() : List.of("p" + (i - 1)),
                    policy,
                    tasks.bind(UNIT, Values.empty()));
        builder.node("future", List.of("p4"), tasks.bind(UNIT, Values.of("value", 0)))
                .node("tail", List.of("p4"), tasks.bind(UNIT, Values.empty()));
        var initial = PublishedGraph.prepare("ordered", "1", "handlers.1", builder.build()).graph();
        var id = UUID.randomUUID();
        var coordinator =
                new ExecutionCoordinator(
                        id,
                        initial,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        Values.empty(),
                        1);
        coordinator
                .index()
                .recordScopeOrigin(
                        new ScopeHistoryCheckpoint.Origin(
                                "/",
                                0,
                                ScopeHistoryCheckpoint.Kind.ROOT,
                                Optional.empty(),
                                "",
                                -1,
                                0,
                                0,
                                Integer.MAX_VALUE,
                                "handlers.1",
                                Optional.empty()));
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                List.of("p4"),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                "unit",
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("value", 1)))));
        var patches =
                List.of(
                        GraphPatch.builder().replaceNode(node).build(),
                        GraphPatch.builder().removeNode("future").build(),
                        GraphPatch.builder().addNode(node).build(),
                        GraphPatch.builder()
                                .updateBindings("future", Values.of("outputMapping", Map.of()))
                                .build());
        var operations = new EvolutionOperations();
        for (int i = 0; i < patches.size(); i++) {
            var activation = coordinator.takeReady(1).get(0);
            assertEquals("p" + (i + 1), activation.node().id());
            coordinator.started(activation.attempt());
            var request = GraphEvolutionRequest.patch("patch." + i, i, patches.get(i));
            var compiled = policy.compilePatch(request.patch(), coordinator.graph(), true);
            var change =
                    coordinator.preparePatch(
                            compiled.graph(), i, activation.attempt(), compiled.replacedNodes());
            long instances =
                    change.changed().stream().filter(change.after().nodes()::containsKey).count();
            var entry = operations.reserve(activation.attempt(), request, policy.contractHash(), 8);
            operations.admit(
                    entry,
                    operations.prepareAdmission(
                            entry, "/", i, i + 1, compiled.manifest(), compiled.cost(), instances));
            var receipt =
                    new GraphEvolutionResult(
                            request.operationId(),
                            request.mode(),
                            request.contentHash(),
                            Values.empty(),
                            Values.of("topologyRevision", (long) i + 1));
            assertTrue(
                    coordinator
                            .completePatch(
                                    UUID.randomUUID(),
                                    activation.attempt(),
                                    change,
                                    receipt.toValues(),
                                    Values.empty())
                            .accepted());
            entry.finish(receipt, null);
        }
        var frame =
                Values.copyOf(
                        Map.of(
                                "scopeHistory",
                                ScopeHistoryCheckpoint.capture(id, coordinator.index())
                                        .get()
                                        .asMap(),
                                "operations",
                                operations.checkpoint().asMap()));
        return new Fixture(
                initial,
                coordinator,
                operations,
                EvolutionOperationsCheckpointTest.stored(id, frame));
    }

    @Test
    void
            orderedRebuildMatchesRealCoordinatorAcrossReplacementDeletionRecreationAndBindingChanges() {
        var fixture = fixture();
        var id = fixture.coordinator().identitySnapshot().runId();
        var archive =
                ScopeHistoryCheckpoint.decode(
                        id,
                        2,
                        1,
                        fixture.coordinator().identitySnapshot().revision(),
                        64,
                        64,
                        CheckpointValues.object(
                                CheckpointValues.get(fixture.frame(), "scopeHistory")));
        var operations =
                EvolutionOperations.restore(
                        id,
                        2,
                        CheckpointValues.object(
                                CheckpointValues.get(fixture.frame(), "operations")),
                        8);
        var definitions = ScopeDefinitions.restore(fixture.initial(), archive, operations);
        assertEquals(fixture.initial().plan(), definitions.initial().get("/").plan());
        assertEquals(fixture.coordinator().graph().plan(), definitions.current().get("/").plan());
        assertEquals(
                List.copyOf(fixture.coordinator().graph().nodes().keySet()),
                List.copyOf(definitions.current().get("/").nodes().keySet()));
        assertEquals(4, archive.scopes().get("/").topology().revision());
        assertEquals(3, archive.scopes().get("/").topology().active().get("future").generation());
        assertEquals(9, archive.instanceNodes());
        assertEquals(4, archive.attempts());
        assertEquals(
                List.of(1L, 0L, 1L, 1L),
                operations.admitted().stream()
                        .map(entry -> entry.admission().orElseThrow().instanceNodes())
                        .toList());
        var history =
                IndexCheckpoint.decode(
                        id,
                        1,
                        fixture.coordinator().identitySnapshot().revision(),
                        2,
                        IndexCheckpoint.capture(fixture.coordinator().index()),
                        64,
                        64,
                        archive.retiredNodes());
        OwnerCheckpoint.validateResources(
                archive,
                definitions,
                history,
                Values.copyOf(Map.of("nodes", 9, "attemptRecords", 4, "loops", List.of())));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        OwnerCheckpoint.validateResources(
                                archive,
                                definitions,
                                history,
                                Values.copyOf(
                                        Map.of(
                                                "nodes",
                                                8,
                                                "attemptRecords",
                                                4,
                                                "loops",
                                                List.of()))));
    }

    @Test
    void syntacticallyValidPhysicalCostChangeIsRejectedByExactDefinitionReplay() {
        var fixture = fixture();
        var id = fixture.coordinator().identitySnapshot().runId();
        var data = fixture.operations().checkpoint();
        var rows = new ArrayList<Object>(CheckpointValues.list(data, "operations"));
        var row = CheckpointValues.object(rows.get(1));
        var admission = CheckpointValues.object(CheckpointValues.list(row, "admission").get(0));
        assertEquals(0, CheckpointValues.number(admission, "instanceNodes"));
        rows.set(
                1,
                with(row, "admission", List.of(with(admission, "instanceNodes", 1).asMap()))
                        .asMap());
        var archive =
                ScopeHistoryCheckpoint.decode(
                        id,
                        2,
                        1,
                        fixture.coordinator().identitySnapshot().revision(),
                        64,
                        64,
                        CheckpointValues.object(
                                CheckpointValues.get(fixture.frame(), "scopeHistory")));
        var operations = EvolutionOperations.restore(id, 2, with(data, "operations", rows), 8);
        assertEquals(
                InvalidCheckpointException.Reason.STATE,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        ScopeDefinitions.restore(
                                                fixture.initial(), archive, operations))
                        .reason());
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        ScopeDefinitions.restore(
                                fixture.initial(), archive, new EvolutionOperations()));
    }
}
