package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class GraphEvolutionPolicyTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");
    private static final TaskReference WRITE = new TaskReference("write", "1");

    private static TaskRegistry registry() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                UNIT,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            throw new AssertionError("Compilation created a task");
                        })
                .registerVersion(
                        new TaskDescriptor(
                                WRITE,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.NONE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            throw new AssertionError();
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
                                                "n",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                type,
                                                                "version",
                                                                "1",
                                                                "config",
                                                                Map.of(
                                                                        "private",
                                                                        "configuration"))))))));
    }

    private static GraphEvolutionPolicy.Builder policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "handlers.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH));
    }

    @Test
    void disabledByDefaultAndOnlyExactExplicitTaskCapabilitiesCompile() {
        var tasks = registry();
        var disabled = GraphEvolutionPolicy.builder(tasks, "handlers.1").build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        disabled.compile(
                                document("unit"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        var policy = policy(tasks).build();
        var compiled = policy.compile(document("unit"), GraphEvolutionMode.EXECUTE_SUBGRAPH, true);
        assertEquals(1, compiled.graph().nodes().size());
        assertEquals(UNIT, compiled.manifest().tasks().get(0).reference());
        assertEquals(compiled.document().contentHash(), compiled.manifest().documentHash());
        assertEquals(policy.contractHash(), compiled.manifest().policyHash());
        assertEquals(
                compiled.manifest(),
                GraphBindingManifest.fromValues(compiled.manifest().toValues()));
        assertThrows(
                UnsupportedOperationException.class, () -> compiled.manifest().tasks().clear());
        assertFalse(compiled.manifest().toString().contains("configuration="));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy.compile(
                                document("write"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        assertThrows(
                IllegalArgumentException.class,
                () -> policy.compile(document("unit"), GraphEvolutionMode.PATCH_SCOPE, false));
    }

    @Test
    void writeEffectRequiresExplicitPermissionAndDurabilityRequiresRecovery() {
        var selected = policy(registry()).allowTask(WRITE).build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        selected.compile(
                                document("write"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        var enabled =
                policy(registry())
                        .allowTask(WRITE)
                        .effects(Set.of(TaskDescriptor.Effect.WRITE))
                        .build();
        assertNotNull(
                enabled.compile(document("write"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        enabled.compile(
                                document("write"), GraphEvolutionMode.EXECUTE_SUBGRAPH, true));
        assertThrows(
                IllegalArgumentException.class,
                () -> policy(registry()).effects(Set.of(TaskDescriptor.Effect.UNKNOWN)));
    }

    @Test
    void frozenRegistryAndPolicyHashDoNotDriftWithLaterHostRegistrations() {
        var tasks = registry();
        var first = policy(tasks).build();
        var before = first.contractHash();
        tasks.registerVersion(
                new TaskDescriptor(
                        new TaskReference("later", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored -> context -> {});
        assertEquals(before, first.contractHash());
        assertEquals(before, policy(tasks).build().contractHash());
        assertNotEquals(
                before,
                policy(tasks)
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxValidationAttempts(129)
                                        .build())
                        .build()
                        .contractHash());
        assertNotEquals(
                before,
                GraphEvolutionPolicy.builder(tasks, "handlers.2")
                        .allowTask(UNIT)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build()
                        .contractHash());
        assertThrows(
                IllegalArgumentException.class,
                () -> policy(tasks).allowTask(new TaskReference("absent", "1")).build());
    }

    @Test
    void referencedNestedGraphsAreRecursivelyAuthorizedAndBoundToTheirExactPublishedIdentity() {
        var tasks = registry();
        var child =
                ActorAgentGraph.builder()
                        .node("inside", List.of(), tasks.bind(WRITE, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("child", "1", "handler.1", child, null);
        var ref = published.reference();
        var reference =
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
                        ref.handlerVersion());
        var root =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "parent",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type", "unit", "version",
                                                                        "1")),
                                                        "fanOuts",
                                                        Map.of(
                                                                "children",
                                                                Map.of("graphRef", reference)))))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .graphs(graphs)
                                .build()
                                .compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .graphs(graphs)
                                .allowGraph(ref)
                                .build()
                                .compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        var allowed =
                policy(tasks)
                        .graphs(graphs)
                        .allowGraph(ref)
                        .allowTask(WRITE)
                        .effects(Set.of(TaskDescriptor.Effect.PURE, TaskDescriptor.Effect.WRITE))
                        .build();
        assertEquals(
                List.of(ref),
                allowed.compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, false)
                        .manifest()
                        .graphs());
        assertThrows(
                IllegalArgumentException.class,
                () -> allowed.compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, true));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .graphs(graphs)
                                .allowGraph(ref)
                                .limits(
                                        GraphEvolutionLimits.defaults().toBuilder()
                                                .maxDepth(1)
                                                .build())
                                .build()
                                .compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(tasks)
                                .graphs(graphs)
                                .allowGraph(ref)
                                .limits(
                                        GraphEvolutionLimits.defaults().toBuilder()
                                                .maxNodesPerProposal(1)
                                                .build())
                                .build()
                                .compile(root, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }

    @Test
    void manifestRejectsUnknownFieldsVersionsAndDuplicateBindings() {
        var manifest =
                policy(registry())
                        .build()
                        .compile(document("unit"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false)
                        .manifest();
        var unknown = new LinkedHashMap<>(manifest.toValues().asMap());
        unknown.put("secret", "body");
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphBindingManifest.fromValues(Values.copyOf(unknown)));
        var duplicate = new LinkedHashMap<>(manifest.toValues().asMap());
        duplicate.put(
                "tasks",
                List.of(
                        manifest.toValues().require("tasks", List.class).get(0),
                        manifest.toValues().require("tasks", List.class).get(0)));
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphBindingManifest.fromValues(Values.copyOf(duplicate)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphBindingManifest(
                                "bad",
                                manifest.definitionHash(),
                                manifest.handlerVersion(),
                                manifest.policyHash(),
                                manifest.tasks(),
                                manifest.graphs()));
    }

    @Test
    void manifestAlwaysSavesAbsentStopAndCompositionCapabilitiesExplicitly() {
        var manifest =
                new GraphBindingManifest(
                        "a".repeat(64),
                        "b".repeat(64),
                        "handlers.1",
                        "c".repeat(64),
                        List.of(
                                new GraphBindingManifest.TaskContract(
                                        UNIT,
                                        "d".repeat(64),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE,
                                        "")),
                        List.of());
        var image = manifest.toValues();
        assertEquals(4, image.require("formatVersion", Integer.class));
        assertEquals(manifest, GraphBindingManifest.fromValues(image));
        var row =
                new LinkedHashMap<>(
                        (Map<String, Object>) image.require("tasks", List.class).get(0));
        assertEquals("NONE", row.get("stopContract"));
        assertEquals("", row.get("compositionHash"));
        for (String field : List.of("stopContract", "compositionHash")) {
            var missing = new LinkedHashMap<>(row);
            missing.remove(field);
            var changed = new LinkedHashMap<>(image.asMap());
            changed.put("tasks", List.of(missing));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> GraphBindingManifest.fromValues(Values.copyOf(changed)));
        }
        for (int version : List.of(1, 2, 3, 5)) {
            var previous = new LinkedHashMap<>(image.asMap());
            previous.put("formatVersion", version);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> GraphBindingManifest.fromValues(Values.copyOf(previous)));
        }
    }

    @Test
    void limitsCannotBypassTheUnderlyingDocumentOrSharedRuntimeBounds() {
        var limits = GraphEvolutionLimits.defaults();
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxDocumentBytes(1_048_577).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxTotalNodes(999).build());
        assertThrows(IllegalArgumentException.class, () -> limits.toBuilder().maxDepth(65).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxValidationAttempts(1).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        policy(registry())
                                .limits(limits.toBuilder().maxDocumentBytes(64).build())
                                .build()
                                .compile(
                                        document("unit"),
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        false));
    }

    @Test
    void allowedPublishedGraphCannotSmuggleAMorePrivilegedNestedEvolutionPolicy() {
        var tasks = registry();
        var privileged =
                policy(tasks)
                        .allowTask(WRITE)
                        .effects(Set.of(TaskDescriptor.Effect.PURE, TaskDescriptor.Effect.WRITE))
                        .allowNestedEvolution(true)
                        .build();
        var child =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "inner", List.of(), privileged, tasks.bind(UNIT, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var ref = graphs.publish("privileged", "1", "host.1", child, null).reference();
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
        var inherited =
                policy(tasks).graphs(graphs).allowGraph(ref).allowNestedEvolution(true).build();
        assertThrows(
                IllegalArgumentException.class,
                () -> inherited.compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }
}
