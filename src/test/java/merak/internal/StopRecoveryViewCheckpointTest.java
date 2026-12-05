package merak.internal;

import merak.*;
import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class StopRecoveryViewCheckpointTest {
    private static final MerakConfigurator CONFIG = MerakConfigurator.builder().build();

    private static Values with(Values data, String key, Object value) {
        var map = new LinkedHashMap<>(data.asMap());
        map.put(key, value);
        return Values.copyOf(map);
    }

    private static TaskCheckpointView view() {
        var id = UUID.randomUUID();
        var node = new NodeIdentity(id, "/", "sdk", 0);
        var attempt = new AttemptIdentity(node, 1, UUID.randomUUID(), 1, 1);
        var values = new merak.core.base.ValueMap(2);
        values.setObject(7L);
        values.setObject("integer", 3);
        var parameters = Values.from(values);
        return new TaskCheckpointView(
                id,
                1,
                true,
                parameters,
                Map.of(
                        "intent",
                        new TaskStateSnapshot(1, Values.of("attempt", attempt.id().toString()))),
                Map.of(
                        "sdk",
                        new NodeSnapshot(
                                node,
                                NodeState.ASYNC_WAIT,
                                1,
                                Optional.of(
                                        new AttemptSnapshot(attempt, AttemptState.ASYNC_WAIT)))),
                Map.of("/", parameters));
    }

    private static ScopeHistoryCheckpoint.Image history(TaskCheckpointView view) {
        var origin =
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
                        Optional.empty());
        var topology = new TopologyCheckpoint.Image(0, view.nodes().size(), Map.of(), Map.of());
        return new ScopeHistoryCheckpoint.Image(
                view.runId(),
                Map.of(
                        "/",
                        new ScopeHistoryCheckpoint.Scope(
                                origin, "a".repeat(64), "a".repeat(64), topology, view.nodes())));
    }

    @Test
    void fullViewRoundTripPreservesDefaultSlotsNumericTypesNodesAndScopes() {
        var original = view();
        var restored =
                StopRecoveryViewCheckpoint.decode(
                        StopRecoveryViewCheckpoint.capture(original), CONFIG);
        assertEquals(original, restored);
        assertInstanceOf(Long.class, restored.parameters().defaultValue());
        assertInstanceOf(Integer.class, restored.parameters().get("integer").orElseThrow());
    }

    @Test
    void scopeParentMetadataRoundTripsAsVersionTwoWithoutChangingLegacyViews() throws Exception {
        var original = view();
        var source = original.nodes().get("sdk").latestAttempt().orElseThrow().identity();
        String path = "/expand.c2Rr." + source.id() + "/item.0/";
        var parents = new LinkedHashMap<String, TaskScopeParent>();
        parents.put(path, new TaskScopeParent(source, "children"));
        var expanded =
                new TaskCheckpointView(
                        original.runId(),
                        original.ownerEpoch(),
                        true,
                        original.parameters(),
                        original.taskStates(),
                        original.nodes(),
                        original.scopeParameters(),
                        parents);
        parents.clear();
        assertEquals(1, expanded.scopeParents().size());
        assertThrows(UnsupportedOperationException.class, () -> expanded.scopeParents().clear());
        var saved = StopRecoveryViewCheckpoint.capture(expanded);
        assertEquals(2, CheckpointValues.number(saved, "formatVersion"));
        var data = new org.h2.jdbcx.JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        TaskCheckpointView restored;
        try (var store = new merak.store.JdbcRunStore(data)) {
            store.initialize();
            var run =
                    new merak.store.StoredRun(
                            original.runId(),
                            0,
                            1,
                            new merak.graph.GraphReference(
                                    "view", "1", 1, "a".repeat(64), "handlers.1"),
                            new merak.graph.TaskReference("view", "1"),
                            java.time.Instant.now(),
                            Optional.empty(),
                            RunState.RUNNING,
                            true,
                            saved);
            assertTrue(store.create(run));
            restored =
                    StopRecoveryViewCheckpoint.decode(
                            store.load(run.runId()).orElseThrow().checkpoint(), CONFIG);
        }
        assertEquals(expanded, restored);
        assertEquals(
                1,
                CheckpointValues.number(
                        StopRecoveryViewCheckpoint.capture(original), "formatVersion"));
        assertTrue(original.scopeParents().isEmpty());
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryViewCheckpoint.decode(with(saved, "formatVersion", 1), CONFIG));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.decode(
                                with(saved, "scopeParents", Map.of()), CONFIG));
        var tooMany =
                new LinkedHashMap<>(
                        CheckpointValues.object(CheckpointValues.get(saved, "scopeParents"))
                                .asMap());
        tooMany.put(path + "another/", tooMany.values().iterator().next());
        assertEquals(
                InvalidCheckpointException.Reason.LIMIT,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        StopRecoveryViewCheckpoint.decode(
                                                with(saved, "scopeParents", tooMany),
                                                MerakConfigurator.builder()
                                                        .maxNodesPerRun(1)
                                                        .build()))
                        .reason());
    }

    @Test
    void scopeParentMetadataMustMatchTheOriginalArchivedSourceAndDefinition() {
        var original = view();
        var source = original.nodes().get("sdk").latestAttempt().orElseThrow().identity();
        String path = "/expand.c2Rr." + source.id() + "/item.0/";
        var prior = history(original);
        var scopes = new LinkedHashMap<>(prior.scopes());
        var origin =
                new ScopeHistoryCheckpoint.Origin(
                        path,
                        0,
                        ScopeHistoryCheckpoint.Kind.FAN_OUT,
                        Optional.of(source),
                        "children",
                        0,
                        0,
                        1,
                        8,
                        "handlers.1",
                        Optional.empty());
        scopes.put(
                path,
                new ScopeHistoryCheckpoint.Scope(
                        origin,
                        "a".repeat(64),
                        "a".repeat(64),
                        new TopologyCheckpoint.Image(0, 0, Map.of(), Map.of()),
                        Map.of()));
        var archive = new ScopeHistoryCheckpoint.Image(original.runId(), scopes);
        var valid =
                new TaskCheckpointView(
                        original.runId(),
                        1,
                        true,
                        original.parameters(),
                        original.taskStates(),
                        original.nodes(),
                        original.scopeParameters(),
                        Map.of(path, new TaskScopeParent(source, "children")));
        assertDoesNotThrow(
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                valid,
                                source,
                                original.runId(),
                                original.parameters(),
                                original.taskStates(),
                                archive,
                                1,
                                10));
        for (var parent :
                List.of(
                        new TaskScopeParent(source, "other"),
                        new TaskScopeParent(
                                new AttemptIdentity(source.node(), 1, UUID.randomUUID(), 1, 1),
                                "children"))) {
            var changed =
                    new TaskCheckpointView(
                            original.runId(),
                            1,
                            true,
                            original.parameters(),
                            original.taskStates(),
                            original.nodes(),
                            original.scopeParameters(),
                            Map.of(path, parent));
            assertEquals(
                    InvalidCheckpointException.Reason.IDENTITY,
                    assertThrows(
                                    InvalidCheckpointException.class,
                                    () ->
                                            StopRecoveryViewCheckpoint.validate(
                                                    changed,
                                                    source,
                                                    original.runId(),
                                                    original.parameters(),
                                                    original.taskStates(),
                                                    archive,
                                                    1,
                                                    10))
                            .reason());
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskCheckpointView(
                                original.runId(),
                                1,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                original.nodes(),
                                original.scopeParameters(),
                                Map.of("/", new TaskScopeParent(source, "children"))));
        var future = new AttemptIdentity(source.node(), 1, UUID.randomUUID(), 2, 1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskCheckpointView(
                                original.runId(),
                                1,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                original.nodes(),
                                original.scopeParameters(),
                                Map.of(path, new TaskScopeParent(future, "children"))));
    }

    @Test
    void newerTaskStateCannotMutateTheFrozenOriginalViewAndRollbackIsRejected() {
        var original = view();
        var source = original.nodes().get("sdk").latestAttempt().orElseThrow().identity();
        var saved = StopRecoveryViewCheckpoint.capture(original);
        var restored = StopRecoveryViewCheckpoint.decode(saved, CONFIG);
        var scopes = history(original);
        var newer =
                Map.of("intent", new TaskStateSnapshot(2, Values.of("attempt", "another.owner")));
        assertDoesNotThrow(
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                restored,
                                source,
                                original.runId(),
                                original.parameters(),
                                newer,
                                scopes,
                                2,
                                10));
        assertEquals(original.taskStates(), restored.taskStates());
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                restored,
                                source,
                                original.runId(),
                                original.parameters(),
                                Map.of(),
                                scopes,
                                2,
                                10));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                restored,
                                source,
                                original.runId(),
                                original.parameters(),
                                Map.of(
                                        "intent",
                                        new TaskStateSnapshot(
                                                1, Values.of("attempt", "changed.same.revision"))),
                                scopes,
                                2,
                                10));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                restored,
                                source,
                                UUID.randomUUID(),
                                original.parameters(),
                                newer,
                                scopes,
                                2,
                                10));
    }

    @Test
    void missingOrMismatchedRootScopeUnknownNodeAndFutureEpochAreRejected() {
        var original = view();
        var source = original.nodes().get("sdk").latestAttempt().orElseThrow().identity();
        var scopes = history(original);
        var invalid =
                List.of(
                        new TaskCheckpointView(
                                original.runId(),
                                1,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                original.nodes(),
                                Map.of()),
                        new TaskCheckpointView(
                                original.runId(),
                                1,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                original.nodes(),
                                Map.of("/", Values.empty())),
                        new TaskCheckpointView(
                                original.runId(),
                                3,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                original.nodes(),
                                original.scopeParameters()));
        for (var bad : invalid)
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            StopRecoveryViewCheckpoint.validate(
                                    bad,
                                    source,
                                    original.runId(),
                                    original.parameters(),
                                    original.taskStates(),
                                    scopes,
                                    2,
                                    10));
        var noNodes =
                history(
                        new TaskCheckpointView(
                                original.runId(),
                                1,
                                true,
                                original.parameters(),
                                original.taskStates(),
                                Map.of(),
                                original.scopeParameters()));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.validate(
                                original,
                                source,
                                original.runId(),
                                original.parameters(),
                                original.taskStates(),
                                noNodes,
                                2,
                                10));
    }

    @Test
    void unknownVersionFieldsDuplicateNodeKeysAndInvalidTaskStateAreRejected() {
        var saved = StopRecoveryViewCheckpoint.capture(view());
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryViewCheckpoint.decode(with(saved, "formatVersion", 2), CONFIG));
        assertThrows(
                InvalidCheckpointException.class,
                () -> StopRecoveryViewCheckpoint.decode(with(saved, "unknown", true), CONFIG));
        var rows = CheckpointValues.list(saved, "nodes");
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.decode(
                                with(saved, "nodes", List.of(rows.get(0), rows.get(0))), CONFIG));
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        StopRecoveryViewCheckpoint.decode(
                                with(
                                        saved,
                                        "taskStates",
                                        Map.of(
                                                "intent",
                                                Map.of(
                                                        "revision",
                                                        0,
                                                        "data",
                                                        Map.of("invalid", true)))),
                                CONFIG));
    }

    @Test
    void viewCannotBypassTheOriginalNodeAndTaskStateLimits() {
        var saved = StopRecoveryViewCheckpoint.capture(view());
        var row = CheckpointValues.list(saved, "nodes").get(0);
        var config = MerakConfigurator.builder().maxNodesPerRun(1).eventHistoryCapacity(1).build();
        assertEquals(
                InvalidCheckpointException.Reason.LIMIT,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        StopRecoveryViewCheckpoint.decode(
                                                with(saved, "nodes", List.of(row, row)), config))
                        .reason());
        assertEquals(
                InvalidCheckpointException.Reason.LIMIT,
                assertThrows(
                                InvalidCheckpointException.class,
                                () ->
                                        StopRecoveryViewCheckpoint.decode(
                                                with(
                                                        saved,
                                                        "taskStates",
                                                        Map.of(
                                                                "a",
                                                                Map.of(
                                                                        "revision",
                                                                        1,
                                                                        "data",
                                                                        Map.of()),
                                                                "b",
                                                                Map.of(
                                                                        "revision",
                                                                        1,
                                                                        "data",
                                                                        Map.of()))),
                                                config))
                        .reason());
    }
}
