package merak.internal;

import merak.MerakConfigurator;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class ScopeResourceCheckpointTest {
    private record Fixture(
            ScopeHistoryCheckpoint.Image archive,
            ScopeDefinitions.Image definitions,
            IndexCheckpoint.Image history,
            Values resources) {
        void validate(Values data) {
            OwnerCheckpoint.validateResources(archive, definitions, history, data);
        }
    }

    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static Values with(Values data, String key, Object value) {
        var copy = new LinkedHashMap<>(data.asMap());
        copy.put(key, value);
        return Values.copyOf(copy);
    }

    private static ActorAgentGraph body(TaskRegistry tasks) {
        return ActorAgentGraph.builder()
                .node("one", List.of(), tasks.bind(UNIT, Values.empty()))
                .node("two", List.of("one"), tasks.bind(UNIT, Values.empty()))
                .build();
    }

    private static void rootOrigin(ExecutionCoordinator coordinator) {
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
    }

    private static void control(
            ExecutionCoordinator coordinator,
            AttemptIdentity parent,
            ScopeHistoryCheckpoint.Kind kind,
            String name) {
        var plan = coordinator.graph().plan().nodes().get(parent.node().nodeId());
        String hash =
                kind == ScopeHistoryCheckpoint.Kind.LOOP
                        ? plan.loops().get(name).templateHash()
                        : plan.fanOuts().get(name).templateHash();
        coordinator
                .index()
                .recordControlOrigin(
                        new ScopeHistoryCheckpoint.ControlOrigin(
                                kind, parent, name, 0, 0, Integer.MAX_VALUE, hash));
    }

    private static ExecutionCoordinator child(
            ExecutionCoordinator parent,
            ActorAgentGraph graph,
            AttemptIdentity source,
            ScopeHistoryCheckpoint.Kind kind,
            String name,
            String path,
            long ordinal,
            long iteration) {
        var child = parent.childScope(graph, Values.empty(), path, iteration);
        child.index()
                .recordScopeOrigin(
                        new ScopeHistoryCheckpoint.Origin(
                                path,
                                iteration,
                                kind,
                                Optional.of(source),
                                name,
                                ordinal,
                                0,
                                1,
                                kind == ScopeHistoryCheckpoint.Kind.LOOP
                                        ? LoopLimits.defaults().maxDepth()
                                        : FanOutLimits.defaults().maxDepth(),
                                "handlers.1",
                                Optional.empty()));
        return child;
    }

    private static Fixture fixture(boolean loop, int materialized) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError(
                                            "Recovery validation must not create tasks");
                                });
        var body = body(tasks);
        var builder = ActorAgentGraph.builder();
        var loopDefinition = new LoopDefinition("rounds", body, LoopLimits.defaults());
        var fanDefinition =
                new FanOutDefinition(
                        "items",
                        body,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        if (loop)
            builder.loopNode("source", List.of(), loopDefinition, tasks.bind(UNIT, Values.empty()));
        else
            builder.fanOutNode(
                    "source", List.of(), fanDefinition, tasks.bind(UNIT, Values.empty()));
        var graph = PublishedGraph.prepare("resource", "1", "handlers.1", builder.build()).graph();
        var id = UUID.randomUUID();
        var coordinator =
                new ExecutionCoordinator(
                        id,
                        graph,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        Values.empty(),
                        1);
        rootOrigin(coordinator);
        try (var budget = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = budget.run(id)) {
            resources.admitNodes(1);
            for (int i = 0; i < (loop ? 2 : 1); i++) {
                var attempt = coordinator.takeReady(1).get(0).attempt();
                resources.admitAttempt();
                coordinator.started(attempt);
                coordinator.waiting(attempt, NodeState.CHILD_WAIT);
                if (loop) {
                    var state =
                            LoopState.prepare(
                                    attempt,
                                    0,
                                    loopDefinition,
                                    new LoopRequest(
                                            "rounds", Values.empty(), java.util.Optional.empty()),
                                    resources);
                    control(coordinator, attempt, ScopeHistoryCheckpoint.Kind.LOOP, "rounds");
                    if (i < materialized) {
                        var current = state.child();
                        var scope =
                                child(
                                        coordinator,
                                        body,
                                        attempt,
                                        ScopeHistoryCheckpoint.Kind.LOOP,
                                        "rounds",
                                        current.path(),
                                        -1,
                                        current.iteration());
                        if (i == 0)
                            scope.terminate(
                                    MerakJobResult.Status.CANCELLED,
                                    new java.util.concurrent.CancellationException());
                    }
                    if (i == 0) {
                        state.fail(new IllegalStateException());
                        coordinator.index().publishLoop(state.snapshot());
                        coordinator.retry(UUID.randomUUID(), attempt);
                        assertTrue(coordinator.releaseRetry(attempt));
                    } else coordinator.index().publishLoop(state.snapshot());
                } else {
                    var items =
                            java.util.stream.IntStream.range(0, 3)
                                    .mapToObj(n -> new FanOutItem("item." + n, Values.empty()))
                                    .toList();
                    var state =
                            FanOutState.prepare(
                                    attempt,
                                    0,
                                    fanDefinition,
                                    new FanOutRequest("items", items),
                                    resources);
                    control(coordinator, attempt, ScopeHistoryCheckpoint.Kind.FAN_OUT, "items");
                    var children = state.takeReady(3);
                    for (int n = 0; n < materialized; n++) {
                        var current = children.get(n);
                        child(
                                coordinator,
                                body,
                                attempt,
                                ScopeHistoryCheckpoint.Kind.FAN_OUT,
                                "items",
                                current.path(),
                                current.ordinal(),
                                0);
                    }
                    coordinator.index().publishFanOut(state.publicSnapshot());
                }
            }
            var frame =
                    EvolutionOperationsCheckpointTest.stored(
                            id,
                            Values.copyOf(
                                    Map.of(
                                            "scopeHistory",
                                            ScopeHistoryCheckpoint.capture(id, coordinator.index())
                                                    .get()
                                                    .asMap(),
                                            "history",
                                            IndexCheckpoint.capture(coordinator.index()).asMap(),
                                            "resources",
                                            resources.checkpoint().asMap())));
            var archive =
                    ScopeHistoryCheckpoint.decode(
                            id,
                            2,
                            1,
                            coordinator.identitySnapshot().revision(),
                            64,
                            64,
                            CheckpointValues.object(CheckpointValues.get(frame, "scopeHistory")));
            var definitions = ScopeDefinitions.restore(graph, archive, new EvolutionOperations());
            var history =
                    IndexCheckpoint.decode(
                            id,
                            1,
                            coordinator.identitySnapshot().revision(),
                            2,
                            CheckpointValues.object(CheckpointValues.get(frame, "history")),
                            64,
                            64,
                            archive.retiredNodes());
            ScopeHistoryCheckpoint.validateHistory(archive, history, 2);
            return new Fixture(
                    archive,
                    definitions,
                    history,
                    CheckpointValues.object(CheckpointValues.get(frame, "resources")));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void loopRetriesCountSharedCumulativeAdmissionOnceRegardlessOfMaterialization(
            int materialized) {
        var fixture = fixture(true, materialized);
        fixture.validate(fixture.resources());
        assertEquals(5, CheckpointValues.number(fixture.resources(), "nodes"));
        assertEquals(2, fixture.archive().attempts());
        assertEquals(
                List.of(2L, 4L),
                fixture.history().loops().stream().map(LoopSnapshot::admittedNodes).toList());
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "nodes", 4)));
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "nodes", 6)));
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "attemptRecords", 1)));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 3})
    void fanOutReservationsIncludeUnmaterializedChildrenWithoutDoubleCountingExistingScopes(
            int materialized) {
        var fixture = fixture(false, materialized);
        fixture.validate(fixture.resources());
        assertEquals(7, CheckpointValues.number(fixture.resources(), "nodes"));
        assertEquals(1 + materialized * 2, fixture.archive().instanceNodes());
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "nodes", 6)));
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "nodes", 8)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"missing", "duplicate", "iterations", "nodes", "generation", "definition"})
    void cumulativeLoopLedgerMustMatchActualControlHistory(String corruption) {
        var fixture = fixture(true, 2);
        var rows = new ArrayList<Object>(CheckpointValues.list(fixture.resources(), "loops"));
        var row = CheckpointValues.object(rows.get(0));
        switch (corruption) {
            case "missing" -> rows.clear();
            case "duplicate" -> rows.add(row.asMap());
            case "iterations" -> rows.set(0, with(row, "iterations", 3).asMap());
            case "nodes" -> rows.set(0, with(row, "nodes", 6).asMap());
            case "generation" ->
                    rows.set(
                            0,
                            with(
                                            row,
                                            "node",
                                            with(
                                                            CheckpointValues.object(
                                                                    CheckpointValues.get(
                                                                            row, "node")),
                                                            "generation",
                                                            1)
                                                    .asMap())
                                    .asMap());
            case "definition" -> rows.set(0, with(row, "definition", "absent").asMap());
            default -> throw new AssertionError(corruption);
        }
        assertThrows(
                InvalidCheckpointException.class,
                () -> fixture.validate(with(fixture.resources(), "loops", rows)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retiredControlParentUsesItsOriginalTemplateAndRetainsAttemptsAndUnmaterializedReservations(
            boolean loop) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError(
                                            "History preflight cannot execute a factory");
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var body = body(tasks);
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(UNIT, Values.empty()));
        var rounds = new LoopDefinition("rounds", body, LoopLimits.defaults());
        var items =
                new FanOutDefinition(
                        "items",
                        body,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.COLLECT_ALL,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        if (loop) builder.loopNode("source", List.of(), rounds, tasks.bind(UNIT, Values.empty()));
        else builder.fanOutNode("source", List.of(), items, tasks.bind(UNIT, Values.empty()));
        var graph = PublishedGraph.prepare("retired", "1", "handlers.1", builder.build()).graph();
        var id = UUID.randomUUID();
        var coordinator =
                new ExecutionCoordinator(
                        id,
                        graph,
                        new AtomicReference<>(),
                        new NodeSnapshotIndex(),
                        Values.empty(),
                        1);
        rootOrigin(coordinator);
        try (var global = new RuntimeResourceBudget(MerakConfigurator.defaultConf());
                var resources = global.run(id)) {
            resources.admitNodes(2);
            var ready = coordinator.takeReady(2);
            var planner = ready.get(0).attempt();
            var source = ready.get(1).attempt();
            for (var activation : ready) {
                resources.admitAttempt();
                coordinator.started(activation.attempt());
            }
            coordinator.waiting(source, NodeState.CHILD_WAIT);
            if (loop) {
                var state =
                        LoopState.prepare(
                                source,
                                0,
                                rounds,
                                new LoopRequest(
                                        "rounds", Values.empty(), java.util.Optional.empty()),
                                resources);
                state.cancel();
                control(coordinator, source, ScopeHistoryCheckpoint.Kind.LOOP, "rounds");
                coordinator.index().publishLoop(state.snapshot());
            } else {
                var state =
                        FanOutState.prepare(
                                source,
                                0,
                                items,
                                new FanOutRequest(
                                        "items", List.of(new FanOutItem("one", Values.empty()))),
                                resources);
                state.cancel();
                control(coordinator, source, ScopeHistoryCheckpoint.Kind.FAN_OUT, "items");
                coordinator.index().publishFanOut(state.publicSnapshot());
            }
            var prepared =
                    new PreparedEvolution(
                            UUID.randomUUID(),
                            planner,
                            0,
                            java.time.Instant.now().plusSeconds(30),
                            Map.of(
                                    "source",
                                    coordinator.index().topologySnapshot().active().get("source")),
                            Optional.empty(),
                            PreparedEvolution.StopPhase.STOPPING,
                            Map.of("source", source));
            coordinator.hold(prepared);
            coordinator.confirmStopping(prepared.leaseId());
            var replacement =
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    "source",
                                    "dependsOn",
                                    List.of("planner"),
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    UNIT.type(),
                                                    "version",
                                                    UNIT.version()))));
            var request =
                    GraphEvolutionRequest.patch(
                            "replace", 0, GraphPatch.builder().replaceNode(replacement).build());
            var compiled = policy.compilePatch(request.patch(), graph, true);
            var change =
                    coordinator.preparePatch(
                            compiled.graph(),
                            0,
                            planner,
                            compiled.replacedNodes(),
                            Set.of(),
                            Map.of("source", source));
            var operations = new EvolutionOperations();
            var operation = operations.reserve(planner, request, policy.contractHash(), 4);
            operations.admit(
                    operation,
                    operations.prepareAdmission(
                            operation, "/", 0, 1, compiled.manifest(), compiled.cost(), 1));
            resources.admitExpansionNodes(1);
            var receipt =
                    new GraphEvolutionResult(
                            request.operationId(),
                            request.mode(),
                            request.contentHash(),
                            Values.empty(),
                            Values.of("topologyRevision", 1L),
                            merak.api.GraphEvolutionResult.Status.COMPLETED,
                            java.util.Optional.empty());
            assertTrue(
                    coordinator
                            .completePatch(
                                    UUID.randomUUID(),
                                    planner,
                                    change,
                                    receipt.toValues(),
                                    Values.empty())
                            .accepted());
            operation.finish(receipt, null);
            coordinator.releaseHold(prepared.leaseId());
            var frame =
                    EvolutionOperationsCheckpointTest.stored(
                            id,
                            Values.copyOf(
                                    Map.of(
                                            "scopeHistory",
                                            ScopeHistoryCheckpoint.capture(id, coordinator.index())
                                                    .get()
                                                    .asMap(),
                                            "operations",
                                            operations.checkpoint().asMap(),
                                            "history",
                                            IndexCheckpoint.capture(coordinator.index()).asMap(),
                                            "resources",
                                            resources.checkpoint().asMap())));
            var archive =
                    ScopeHistoryCheckpoint.decode(
                            id,
                            2,
                            1,
                            coordinator.identitySnapshot().revision(),
                            64,
                            64,
                            CheckpointValues.object(CheckpointValues.get(frame, "scopeHistory")));
            var restoredOperations =
                    EvolutionOperations.restore(
                            id,
                            2,
                            CheckpointValues.object(CheckpointValues.get(frame, "operations")),
                            4);
            var definitions = ScopeDefinitions.restore(graph, archive, restoredOperations);
            var history =
                    IndexCheckpoint.decode(
                            id,
                            1,
                            coordinator.identitySnapshot().revision(),
                            2,
                            CheckpointValues.object(CheckpointValues.get(frame, "history")),
                            64,
                            64,
                            archive.retiredNodes());
            ScopeHistoryCheckpoint.validateHistory(archive, history, 2);
            var resourceData = CheckpointValues.object(CheckpointValues.get(frame, "resources"));
            OwnerCheckpoint.validateResources(archive, definitions, history, resourceData);
            assertEquals(3, archive.instanceNodes());
            assertEquals(2, archive.attempts());
            assertEquals(5, CheckpointValues.number(resourceData, "nodes"));
            assertEquals(source.node(), archive.retiredNodes().keySet().iterator().next());
            assertTrue(definitions.current().get("/").nodes().get("source").fanOuts().isEmpty());
            assertTrue(definitions.current().get("/").nodes().get("source").loops().isEmpty());
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            OwnerCheckpoint.validateResources(
                                    archive,
                                    definitions,
                                    history,
                                    with(resourceData, "attemptRecords", 1)));
            assertThrows(
                    InvalidCheckpointException.class,
                    () ->
                            OwnerCheckpoint.validateResources(
                                    archive, definitions, history, with(resourceData, "nodes", 3)));
        }
    }
}
