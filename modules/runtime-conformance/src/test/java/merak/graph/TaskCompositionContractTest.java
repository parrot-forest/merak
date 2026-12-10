package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class TaskCompositionContractTest {
    private static final TaskReference PUBLIC = new TaskReference("public.tool", "1");
    private static final TaskReference PRIVATE = new TaskReference("private.invoke", "1");

    private static TaskDescriptor descriptor(
            TaskReference reference,
            TaskDescriptor.Effect effect,
            TaskDescriptor.Recovery recovery) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                effect,
                recovery,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static FanOutDefinition composition(TaskDescriptor descriptor, Values config) {
        var privateTasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored -> {
                                    throw new AssertionError(
                                            "Private factory called at compile time");
                                });
        var child =
                ActorAgentGraph.builder()
                        .node(
                                "invoke",
                                List.of(),
                                privateTasks.bind(descriptor.reference(), config))
                        .output(
                                "value",
                                ValueBinding.required(ValueReference.result("invoke", "value")))
                        .build();
        return expansion(child);
    }

    private static FanOutDefinition expansion(ActorAgentGraph graph) {
        return new FanOutDefinition(
                "private.body",
                graph,
                new FanOutLimits(1, 100, 8, 1, 4096, 4096),
                FanOutDefinition.FailurePolicy.FAIL_FAST,
                FanOutDefinition.ResultMode.SINGLE_CHILD);
    }

    private static TaskRegistry registry(FanOutDefinition composition) {
        return new TaskRegistry()
                .registerComposedVersion(
                        descriptor(
                                PUBLIC,
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        composition,
                        ignored -> {
                            throw new AssertionError("Public factory called at compile time");
                        });
    }

    private static GraphDocument document(String type) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "call",
                                                "tasks",
                                                List.of(Map.of("type", type, "version", "1")))))));
    }

    private static GraphEvolutionPolicy.Builder policy(TaskRegistry registry) {
        return GraphEvolutionPolicy.builder(registry, "host.1")
                .allowTask(PUBLIC)
                .effects(Set.of(TaskDescriptor.Effect.READ_ONLY))
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH));
    }

    @Test
    void compileInstallsFrozenPrivateGraphWithoutFactoriesOrGlobalPrivatePermission() {
        var privateBody =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.of("privateConfig", "DO_NOT_EXPORT"));
        var registry = registry(privateBody);
        var policy = policy(registry).build();
        var compiled =
                policy.compile(document(PUBLIC.type()), GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        assertSame(
                privateBody,
                compiled.graph().nodes().get("call").fanOuts().get(privateBody.name()));
        assertEquals(
                Set.of(PRIVATE, PUBLIC),
                new HashSet<>(
                        compiled.manifest().tasks().stream()
                                .map(GraphBindingManifest.TaskContract::reference)
                                .toList()));
        assertEquals(4, compiled.manifest().toValues().require("formatVersion", Integer.class));
        assertEquals(
                compiled.manifest(),
                GraphBindingManifest.fromValues(compiled.manifest().toValues()));
        var binding = registry.bind(PUBLIC, Values.empty());
        assertEquals(
                binding.compositionHash(),
                compiled.manifest().tasks().stream()
                        .filter(task -> task.reference().equals(PUBLIC))
                        .findFirst()
                        .orElseThrow()
                        .compositionHash());
        assertEquals(
                binding.compositionHash(),
                ((Map<?, ?>) policy.capabilities().require("tasks", List.class).get(0))
                        .get("compositionHash"));
        assertFalse(policy.capabilities().toString().contains(PRIVATE.type()));
        assertFalse(compiled.graph().plan().toJson().contains("DO_NOT_EXPORT"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy.compile(
                                document(PRIVATE.type()),
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                false));
    }

    @Test
    void templateConfigurationAndLimitsArePinnedIntoPolicyManifestAndGraphHashes() {
        var child =
                descriptor(
                        PRIVATE, TaskDescriptor.Effect.PURE, TaskDescriptor.Recovery.REPLAY_SAFE);
        var first = composition(child, Values.of("version", 1));
        var second = composition(child, Values.of("version", 2));
        var limits =
                new FanOutDefinition(
                        first.name(),
                        first.graph(),
                        new FanOutLimits(1, 101, 8, 1, 4096, 4096),
                        first.failurePolicy(),
                        first.resultMode());
        var policies =
                List.of(
                        policy(registry(first)).build(),
                        policy(registry(second)).build(),
                        policy(registry(limits)).build());
        assertEquals(
                3, policies.stream().map(GraphEvolutionPolicy::contractHash).distinct().count());
        var compiled =
                policies.stream()
                        .map(
                                policy ->
                                        policy.compile(
                                                document(PUBLIC.type()),
                                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                                false))
                        .toList();
        assertEquals(
                3,
                compiled.stream().map(item -> item.manifest().definitionHash()).distinct().count());
        assertEquals(
                3,
                compiled.stream()
                        .map(
                                item ->
                                        item.manifest().tasks().stream()
                                                .filter(task -> task.reference().equals(PUBLIC))
                                                .findFirst()
                                                .orElseThrow()
                                                .compositionHash())
                        .distinct()
                        .count());
    }

    @Test
    void privateGraphsStillConsumeDepthNodeAndEdgeLimits() {
        var registry =
                registry(
                        composition(
                                descriptor(
                                        PRIVATE,
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(registry)
                                .limits(
                                        GraphEvolutionLimits.defaults().toBuilder()
                                                .maxDepth(1)
                                                .build())
                                .build()
                                .compile(
                                        document(PUBLIC.type()),
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(registry)
                                .limits(
                                        GraphEvolutionLimits.defaults().toBuilder()
                                                .maxNodesPerProposal(1)
                                                .build())
                                .build()
                                .compile(
                                        document(PUBLIC.type()),
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        false));
        var privateTasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(
                                        PRIVATE,
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> context -> {});
        var graph =
                ActorAgentGraph.builder()
                        .node("a", List.of(), privateTasks.bind(PRIVATE, Values.empty()))
                        .node("b", List.of("a"), privateTasks.bind(PRIVATE, Values.empty()))
                        .output("value", ValueBinding.required(ValueReference.result("b", "value")))
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(registry(expansion(graph)))
                                .limits(
                                        GraphEvolutionLimits.defaults().toBuilder()
                                                .maxEdgesPerProposal(0)
                                                .build())
                                .build()
                                .compile(
                                        document(PUBLIC.type()),
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        false));
    }

    @Test
    void weakEffectsRecoveryAndCancellationCannotHideMorePrivilegedPrivateWork() {
        var write =
                composition(
                        descriptor(
                                PRIVATE, TaskDescriptor.Effect.WRITE, TaskDescriptor.Recovery.NONE),
                        Values.empty());
        assertThrows(IllegalArgumentException.class, () -> registry(write));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskRegistry()
                                .registerComposedVersion(
                                        TaskDescriptor.inMemory("unknown", "1"),
                                        write,
                                        ignored -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskRegistry()
                                .registerComposedVersion(
                                        descriptor(
                                                PUBLIC,
                                                TaskDescriptor.Effect.WRITE,
                                                TaskDescriptor.Recovery.IDEMPOTENT),
                                        write,
                                        ignored -> context -> {}));
        var stopping =
                new TaskDescriptor(
                        PUBLIC,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.NONE,
                        TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskRegistry()
                                .registerComposedVersion(
                                        stopping, write, ignored -> context -> {}));
        var unsafeRead =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.NONE),
                        Values.empty());
        assertThrows(IllegalArgumentException.class, () -> registry(unsafeRead));
    }

    @Test
    void durableCompileStillRequiresEveryPrivateTaskRecoveryContract() {
        var body =
                composition(
                        descriptor(
                                PRIVATE, TaskDescriptor.Effect.WRITE, TaskDescriptor.Recovery.NONE),
                        Values.empty());
        var registry =
                new TaskRegistry()
                        .registerComposedVersion(
                                descriptor(
                                        PUBLIC,
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.RECONCILE),
                                body,
                                ignored -> context -> {});
        var policy = policy(registry).effects(Set.of(TaskDescriptor.Effect.WRITE)).build();
        assertNotNull(
                policy.compile(
                        document(PUBLIC.type()), GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy.compile(
                                document(PUBLIC.type()),
                                GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                true));
    }

    @Test
    void privateCompositionCannotGrantEvolutionOrContainOpaqueFactories() {
        var opaque =
                ActorAgentGraph.builder()
                        .node("raw", List.of(), () -> context -> {})
                        .projectOutput()
                        .build();
        assertThrows(IllegalArgumentException.class, () -> registry(expansion(opaque)));
        var privateTasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(
                                        PRIVATE,
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> context -> {});
        var elevated =
                GraphEvolutionPolicy.builder(privateTasks, "elevated.1")
                        .allowTask(PRIVATE)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "nested",
                                List.of(),
                                elevated,
                                privateTasks.bind(PRIVATE, Values.empty()))
                        .projectOutput()
                        .build();
        assertThrows(IllegalArgumentException.class, () -> registry(expansion(graph)));
    }

    @Test
    void compositionMustBeLastAndItsDeclarationCannotBeSubstituted() {
        var body =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var binding = registry(body).bind(PUBLIC, Values.empty());
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().node("n", List.of(), binding, () -> context -> {}));
        var impostor =
                new FanOutDefinition(
                        body.name(),
                        body.graph(),
                        body.limits(),
                        body.failurePolicy(),
                        body.resultMode());
        assertThrows(
                IllegalArgumentException.class,
                () -> ActorAgentGraph.builder().fanOutNode("n", List.of(), impostor, binding));
        var graph = ActorAgentGraph.builder().node("n", List.of(), binding).build();
        assertSame(
                body,
                graph.withNodes(List.copyOf(graph.nodes().values()))
                        .nodes()
                        .get("n")
                        .fanOuts()
                        .get(body.name()));
        assertEquals(
                graph.plan().definitionHash("host.1"),
                graph.withNodes(List.copyOf(graph.nodes().values()))
                        .plan()
                        .definitionHash("host.1"));
    }

    @Test
    void registrySnapshotRetainsCompositionAndDoesNotAllowDuplicateOrLateReplacement() {
        var calls = new AtomicInteger();
        var body =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var descriptor =
                descriptor(PUBLIC, TaskDescriptor.Effect.PURE, TaskDescriptor.Recovery.REPLAY_SAFE);
        var registry =
                new TaskRegistry()
                        .registerComposedVersion(
                                descriptor,
                                body,
                                ignored -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                });
        var snapshot = registry.snapshot();
        assertSame(body, snapshot.bind(PUBLIC, Values.empty()).composition().orElseThrow());
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.registerComposedVersion(descriptor, body, ignored -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.registerVersion(descriptor, ignored -> context -> {}));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        snapshot.bind(PUBLIC, Values.empty())
                                .composition()
                                .orElseThrow()
                                .graph()
                                .nodes()
                                .clear());
        assertEquals(0, calls.get());
    }

    @Test
    void aPublishedGraphCannotReplaceARegisteredCompositionWithAnOrdinaryBinding() {
        var body =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var registry = registry(body);
        var ordinary =
                new TaskRegistry()
                        .registerVersion(registry.descriptors().get(0), ignored -> context -> {});
        var graph =
                ActorAgentGraph.builder()
                        .node("n", List.of(), ordinary.bind(PUBLIC, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var ref = graphs.publish("impostor", "1", "host.1", graph, null).reference();
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "graphRef",
                                        Map.of(
                                                "graphId",
                                                ref.graphId(),
                                                "graphVersion",
                                                ref.graphVersion(),
                                                "schemaVersion",
                                                ref.schemaVersion(),
                                                "definitionHash",
                                                ref.definitionHash(),
                                                "handlerVersion",
                                                ref.handlerVersion()))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(registry)
                                .graphs(graphs)
                                .allowGraph(ref)
                                .build()
                                .compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }

    @Test
    void singleChildModeRequiresAnExplicitBoundedSuccessfulExportContract() {
        var body =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FanOutDefinition(
                                "bad",
                                body.graph(),
                                FanOutLimits.defaults(),
                                body.failurePolicy(),
                                body.resultMode()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FanOutDefinition(
                                "bad",
                                body.graph(),
                                body.limits(),
                                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                                body.resultMode()));
        var noProjection =
                ActorAgentGraph.builder().node("n", List.of(), () -> context -> {}).build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FanOutDefinition(
                                "bad",
                                noProjection,
                                body.limits(),
                                body.failurePolicy(),
                                body.resultMode()));
        var aggregate =
                new FanOutDefinition(
                        body.name(),
                        body.graph(),
                        body.limits(),
                        body.failurePolicy(),
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        assertThrows(IllegalArgumentException.class, () -> registry(aggregate));
    }

    @Test
    void publicSiblingFanOutCannotBorrowPrivateCompositionAuthority() {
        var privateTasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(
                                        PRIVATE,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> context -> {});
        var privateGraph =
                ActorAgentGraph.builder()
                        .node("n", List.of(), privateTasks.bind(PRIVATE, Values.empty()))
                        .projectOutput()
                        .build();
        var body = expansion(privateGraph);
        var tasks = registry(body);
        var outer =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "call",
                                List.of(),
                                new FanOutDefinition(
                                        "public.sibling",
                                        privateGraph,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                tasks.bind(PUBLIC, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var ref = graphs.publish("sibling", "1", "host.1", outer, null).reference();
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "graphRef",
                                        Map.of(
                                                "graphId",
                                                ref.graphId(),
                                                "graphVersion",
                                                ref.graphVersion(),
                                                "schemaVersion",
                                                ref.schemaVersion(),
                                                "definitionHash",
                                                ref.definitionHash(),
                                                "handlerVersion",
                                                ref.handlerVersion()))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .graphs(graphs)
                                .allowGraph(ref)
                                .build()
                                .compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }

    @Test
    void privateContractConflictsAcrossCompositionsAreRejectedBeforeAnyFactory() {
        var first =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var second =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var other = new TaskReference("public.other", "1");
        var tasks =
                registry(first)
                        .registerComposedVersion(
                                descriptor(
                                        other,
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                second,
                                ignored -> {
                                    throw new AssertionError();
                                });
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
                                                        "a",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        PUBLIC.type(),
                                                                        "version",
                                                                        "1"))),
                                                Map.of(
                                                        "id",
                                                        "b",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        other.type(),
                                                                        "version",
                                                                        "1")))))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .allowTask(other)
                                .build()
                                .compile(document, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }

    @Test
    void aggregateDefaultStillHasTheOriginalPlanShapeWhileSingleChildHasANewFormat() {
        var body =
                composition(
                        descriptor(
                                PRIVATE,
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE),
                        Values.empty());
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor(
                                        PUBLIC,
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored -> context -> {});
        var binding = tasks.bind(PUBLIC, Values.empty());
        var old =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "n",
                                List.of(),
                                new FanOutDefinition(
                                        body.name(),
                                        body.graph(),
                                        body.limits(),
                                        body.failurePolicy(),
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                binding)
                        .build();
        var single = ActorAgentGraph.builder().fanOutNode("n", List.of(), body, binding).build();
        assertTrue(old.plan().toJson().contains("\"formatVersion\":17"));
        assertTrue(old.plan().toJson().contains("\"resultMode\":\"AGGREGATE\""));
        assertTrue(single.plan().toJson().contains("\"formatVersion\":17"));
        assertTrue(single.plan().toJson().contains("\"resultMode\":\"SINGLE_CHILD\""));
        assertNotEquals(
                old.plan().definitionHash("host.1"), single.plan().definitionHash("host.1"));
    }
}
