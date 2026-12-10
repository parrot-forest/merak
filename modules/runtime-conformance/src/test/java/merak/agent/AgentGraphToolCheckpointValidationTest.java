package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class AgentGraphToolCheckpointValidationTest {
    private record Frame(TaskBinding validator, TaskCheckpointView view, AtomicInteger sdkCalls) {}

    private static final Map<GraphEvolutionMode, Frame> FRAMES =
            new EnumMap<>(GraphEvolutionMode.class);
    private static final TaskReference TOOL = new TaskReference("checkpoint.generated.tool", "1"),
            EXPOSED = new TaskReference("checkpoint.generated.exposed", "1");

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static void waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(handle.snapshot().orElseThrow().state().terminal());
                        Thread.sleep(1);
                    }
                });
    }

    private static GraphEvolutionRequest plan(GraphEvolutionMode mode) {
        var nodes = new ArrayList<Values>();
        for (int index = 0; index < 2; index++) {
            var node = new LinkedHashMap<String, Object>();
            node.put("id", "generated.tool." + index);
            node.put(
                    "tasks",
                    List.of(
                            Map.of(
                                    "type",
                                    EXPOSED.type(),
                                    "version",
                                    "1",
                                    "config",
                                    Map.of(
                                            "arguments",
                                            index == 0 ? Map.of("value", 0) : Map.of()))));
            if (index == 1)
                node.put(
                        "inputBindings",
                        Map.of(
                                "arguments",
                                Map.of(
                                        "from",
                                        "output",
                                        "node",
                                        "generated.tool.0",
                                        "key",
                                        "value")));
            else if (mode == GraphEvolutionMode.PATCH_SCOPE)
                node.put("dependsOn", List.of("execute"));
            nodes.add(Values.copyOf(node));
        }
        if (mode == GraphEvolutionMode.PATCH_SCOPE) {
            var patch = GraphPatch.builder();
            nodes.forEach(patch::addNode);
            return GraphEvolutionRequest.patch("generated", 0, patch.build());
        }
        return new GraphEvolutionRequest(
                "generated",
                mode,
                0,
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        nodes.stream().map(Values::asMap).toList()))),
                Values.empty(),
                null,
                null,
                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                null);
    }

    @BeforeAll
    static void actualPublicRecoveryFrames() throws Exception {
        for (var mode : GraphEvolutionMode.values()) {
            var calls = new AtomicInteger();
            var models = new AtomicInteger();
            var captured = new AtomicReference<TaskCheckpointView>();
            var descriptor =
                    new ToolDescriptor(
                            TOOL,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            Duration.ofSeconds(5),
                            "lookup",
                            2,
                            3,
                            Set.of(),
                            false,
                            merak.agent.CancellationCapability.REQUEST_ONLY);
            var tools =
                    new ToolRegistry()
                            .register(
                                    descriptor,
                                    (call, context) -> {
                                        calls.incrementAndGet();
                                        return CompletableFuture.completedStage(
                                                Values.of(
                                                        "value",
                                                        call.arguments()
                                                                        .require(
                                                                                "value",
                                                                                Integer.class)
                                                                + 1));
                                    });
            ReconcilingModelClient model =
                    new ReconcilingModelClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("checkpoint.generated.model.query", "1");
                        }

                        @Override
                        public CompletionStage<ModelResponse> complete(
                                ModelRequest request, AgentCallContext context) {
                            calls.incrementAndGet();
                            AgentAction action =
                                    models.incrementAndGet() == 1
                                            ? new AgentAction.EvolveGraph(plan(mode))
                                            : new AgentAction.AwaitEvent(
                                                    "continue", List.of(), Duration.ofSeconds(40));
                            return CompletableFuture.completedStage(
                                    new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                                ModelRequest request, AgentCallContext context) {
                            throw new AssertionError("Committed model response was queried");
                        }
                    };
            var policy =
                    GraphEvolutionPolicy.builder(new TaskRegistry(), "checkpoint.handlers")
                            .modes(Set.of(mode))
                            .build();
            var definition =
                    new AgentDefinition(
                                    new TaskReference("checkpoint.generated.model", "1"),
                                    model,
                                    Values.empty(),
                                    "Plan tools then wait",
                                    tools,
                                    Set.of(TOOL),
                                    Set.of(),
                                    ConfigurationSchema.anyObject(),
                                    AgentLimits.defaults(),
                                    merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                    java.util.Optional.empty())
                            .withGraphPolicy(AgentGraphPolicy.of(policy, Map.of(EXPOSED, TOOL)));
            var graph = AgentJobs.graph(definition);
            var initialize = graph.nodes().get("agent.loop");
            var original = (TaskBinding) initialize.pipeline().get(0);
            class CaptureFactory
                    implements CheckpointTaskFactory, ResumableTaskFactory, FinalizingTaskFactory {
                @Override
                public Task apply(Values configuration) {
                    return original.get();
                }

                @Override
                public void validateCheckpoint(Values configuration, TaskCheckpointView view) {
                    original.validateCheckpoint(view);
                    if (view.restoring()) captured.set(view);
                }

                @Override
                public Map<String, Values> finalizeCheckpoint(
                        Values configuration, TaskCheckpointView view, RunState state) {
                    return original.finalizeCheckpoint(view, state);
                }
            }
            var binding =
                    new TaskRegistry()
                            .registerVersion(original.descriptor(), new CaptureFactory())
                            .bind(original.descriptor().reference(), original.configuration());
            var replacement =
                    new ActorAgentGraph.Node(
                            initialize.id(),
                            initialize.dependencies(),
                            List.of(binding),
                            initialize.bindings(),
                            initialize.executionPolicy(),
                            initialize.controls(),
                            initialize.fanOuts(),
                            initialize.loops(),
                            initialize.evolutionPolicy());
            graph = graph.withNodes(List.of(replacement, graph.nodes().get("agent.result")));
            var graphs = new GraphRegistry();
            var published =
                    graphs.publish("checkpoint.generated", "1", "checkpoint.handlers", graph, null);
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
            var config =
                    merak.RuntimeTestConfiguration.builder()
                            .workerThreads(2)
                            .maxMaterializedNodes(3)
                            .build();
            try (var store = new JdbcRunStore(data)) {
                UUID id;
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle =
                            await(
                                    engine.submitDurable(
                                            AgentJobs.job(
                                                    "checkpoint.generated",
                                                    published,
                                                    AgentInput.goal("2"))));
                    id = handle.id();
                    waiting(handle);
                    assertEquals(4, calls.get());
                    await(engine.suspend(id));
                }
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    waiting(handle);
                    assertEquals(4, calls.get());
                    assertNotNull(captured.get());
                    FRAMES.put(mode, new Frame(original, captured.get(), calls));
                    assertTrue(handle.cancel());
                    assertEquals(
                            MerakJobResult.Status.CANCELLED, await(handle.completion()).status());
                }
            }
        }
    }

    private static Stream<Arguments> corruptions() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(
                                                "noParents",
                                                "missingParent",
                                                "wrongDefinition",
                                                "wrongParent",
                                                "wrongUuid",
                                                "wrongGeneration",
                                                "missingInvoke",
                                                "wrongIntent",
                                                "wrongTurn",
                                                "wrongParameters",
                                                "wrongOrdinal")
                                        .map(kind -> Arguments.of(mode, kind)));
    }

    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void actualArchivedGeneratedToolBatchesHaveExactParentsAndValidateWithoutAnySdkOrFactory(
            GraphEvolutionMode mode) {
        var frame = FRAMES.get(mode);
        int before = frame.sdkCalls().get();
        assertEquals(
                2,
                frame.view().scopeParents().values().stream()
                        .filter(parent -> parent.definition().startsWith("graph-tool."))
                        .count());
        frame.validator().validateCheckpoint(frame.view());
        assertEquals(before, frame.sdkCalls().get());
        assertThrows(
                UnsupportedOperationException.class, () -> frame.view().scopeParents().clear());
    }

    @ParameterizedTest
    @MethodSource("corruptions")
    void forgedBatchOriginsModelTurnsAndInvokeIdentitiesAreRejectedAsPureData(
            GraphEvolutionMode mode, String kind) {
        var frame = FRAMES.get(mode);
        var original = frame.view();
        var parents = new LinkedHashMap<>(original.scopeParents());
        var nodes = new LinkedHashMap<>(original.nodes());
        var parameters = new LinkedHashMap<>(original.scopeParameters());
        var states = new LinkedHashMap<>(original.taskStates());
        var entries =
                parents.entrySet().stream()
                        .filter(entry -> entry.getValue().definition().startsWith("graph-tool."))
                        .toList();
        var entry = entries.get(0);
        String path = entry.getKey();
        var parent = entry.getValue();
        String batch = AgentCallContext.operationKey(parent.attempt().node()),
                key = AgentSessionState.toolKey(batch, 0);
        switch (kind) {
            case "noParents" -> parents.clear();
            case "missingParent" -> parents.remove(path);
            case "wrongDefinition" ->
                    parents.put(
                            path,
                            new TaskScopeParent(parent.attempt(), "graph-tool." + "0".repeat(64)));
            case "wrongParent" -> parents.put(path, entries.get(1).getValue());
            case "wrongUuid" -> {
                var attempt = parent.attempt();
                parents.put(
                        path,
                        new TaskScopeParent(
                                new AttemptIdentity(
                                        attempt.node(),
                                        attempt.number(),
                                        UUID.randomUUID(),
                                        attempt.ownerEpoch(),
                                        attempt.createdRevision()),
                                parent.definition()));
            }
            case "wrongGeneration" -> {
                var attempt = parent.attempt();
                var node = attempt.node();
                parents.put(
                        path,
                        new TaskScopeParent(
                                new AttemptIdentity(
                                        new NodeIdentity(
                                                node.runId(),
                                                node.path(),
                                                node.nodeId(),
                                                node.iteration(),
                                                node.generation() + 1),
                                        attempt.number(),
                                        attempt.id(),
                                        attempt.ownerEpoch(),
                                        attempt.createdRevision()),
                                parent.definition()));
            }
            case "missingInvoke" -> nodes.remove(path + "tool.invoke");
            case "wrongIntent", "wrongTurn" -> {
                var saved = states.get(AgentSessionAccess.KEY);
                var data = new LinkedHashMap<>(saved.data().asMap());
                if (kind.equals("wrongIntent")) {
                    var intents =
                            new LinkedHashMap<>(AgentDocuments.object(data.get("intents")).asMap());
                    var previous =
                            new LinkedHashMap<>(AgentDocuments.object(intents.get(key)).asMap());
                    var node = nodes.get(path + "tool.authorize");
                    var attempt = node.latestAttempt().orElseThrow().identity();
                    previous.put("node", node.identity().nodeId());
                    previous.put("id", attempt.id().toString());
                    previous.put("revision", attempt.createdRevision());
                    intents.put(key, previous);
                    data.put("intents", intents);
                } else {
                    var turns =
                            new LinkedHashMap<>(
                                    AgentDocuments.object(data.get("batchTurns")).asMap());
                    String next =
                            nodes.values().stream()
                                    .filter(
                                            node ->
                                                    node.identity().nodeId().equals("model")
                                                            && node.identity().iteration() == 2)
                                    .map(node -> AgentCallContext.operationKey(node.identity()))
                                    .findFirst()
                                    .orElseThrow();
                    turns.put(batch, next);
                    data.put("batchTurns", turns);
                }
                states.put(
                        AgentSessionAccess.KEY,
                        new TaskStateSnapshot(saved.revision(), Values.copyOf(data)));
            }
            case "wrongParameters" ->
                    parameters.put(
                            path,
                            Values.copyOf(
                                    Map.of(
                                            "batch",
                                            batch,
                                            "action",
                                            AgentActionCodec.toValues(
                                                            new AgentAction.CallTools(
                                                                    List.of(
                                                                            new ToolCall(
                                                                                    "different",
                                                                                    TOOL,
                                                                                    Values.of(
                                                                                            "value",
                                                                                            0)))))
                                                    .asMap())));
            case "wrongOrdinal" -> {
                parents.remove(path);
                parents.put(path.substring(0, path.length() - "0/".length()) + "1/", parent);
            }
            default -> throw new AssertionError(kind);
        }
        var changed =
                new TaskCheckpointView(
                        original.runId(),
                        original.ownerEpoch(),
                        true,
                        original.parameters(),
                        states,
                        nodes,
                        parameters,
                        parents);
        int before = frame.sdkCalls().get();
        assertThrows(RuntimeException.class, () -> frame.validator().validateCheckpoint(changed));
        assertEquals(before, frame.sdkCalls().get());
    }
}
