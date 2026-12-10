package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class WriteStopContractTest {
    private static final TaskReference WRITE = new TaskReference("write", "1");

    private static TaskRegistry registry(TaskDescriptor.StopContract stop) {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                WRITE,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.IDEMPOTENT,
                                stop),
                        ignored -> {
                            throw new AssertionError("Metadata must not create a task");
                        });
    }

    private static GraphEvolutionPolicy policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "host.1")
                .allowTask(WRITE)
                .effects(Set.of(TaskDescriptor.Effect.WRITE))
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                .build();
    }

    private static ActorAgentGraph graph(TaskRegistry tasks) {
        return ActorAgentGraph.builder()
                .node("n", List.of(), tasks.bind(WRITE, Values.empty()))
                .build();
    }

    private static GraphDocument document() {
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
                                                                "type", "write", "version",
                                                                "1")))))));
    }

    @Test
    void defaultContractUsesCurrentDefinitionFormatAndStableCapabilityHash() throws Exception {
        var tasks = registry(TaskDescriptor.StopContract.NONE);
        var plan = graph(tasks).plan();
        assertNotEquals(
                "6a13e7e4e13258cac7db4c7a9fecef72253a99d659b8401411f341f504f529dc",
                plan.definitionHash("host.1"));
        assertEquals(plan.definitionHash("host.1"), graph(tasks).plan().definitionHash("host.1"));
        assertEquals(
                "aa867f0cb2e891b99b3e076550aa6ea65ed9071673e48c24adb625e9a3495144",
                policy(tasks).contractHash());
        assertTrue(plan.toJson().contains("\"stopContract\":\"NONE\""));
        assertEquals(
                17,
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(plan.toJson())
                        .get("formatVersion")
                        .intValue());
        var manifest =
                policy(tasks)
                        .compile(document(), GraphEvolutionMode.EXECUTE_SUBGRAPH, true)
                        .manifest();
        assertEquals(4, manifest.toValues().require("formatVersion", Integer.class));
        assertEquals(manifest, GraphBindingManifest.fromValues(manifest.toValues()));
        assertEquals(
                TaskDescriptor.StopContract.NONE,
                new TaskDescriptor(
                                WRITE,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.NONE,
                                merak.graph.TaskDescriptor.StopContract.NONE)
                        .stopContract());
    }

    @Test
    void explicitContractIsBoundToEveryPublishedAndGeneratedIdentity() throws Exception {
        var tasks = registry(TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT);
        var plan = graph(tasks).plan();
        assertNotEquals(graph(registry(TaskDescriptor.StopContract.NONE)).plan(), plan);
        assertNotEquals(
                graph(registry(TaskDescriptor.StopContract.NONE)).plan().definitionHash("host.1"),
                plan.definitionHash("host.1"));
        assertNotEquals(
                policy(registry(TaskDescriptor.StopContract.NONE)).contractHash(),
                policy(tasks).contractHash());
        var json = new com.fasterxml.jackson.databind.ObjectMapper().readTree(plan.toJson());
        assertEquals(17, json.get("formatVersion").intValue());
        assertEquals(
                "CANCEL_ACK_NO_EFFECT",
                json.at("/nodes/0/taskBindings/0/stopContract").textValue());
        var manifest =
                policy(tasks)
                        .compile(document(), GraphEvolutionMode.EXECUTE_SUBGRAPH, true)
                        .manifest();
        assertEquals(
                TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT,
                manifest.tasks().get(0).stopContract());
        assertEquals(4, manifest.toValues().require("formatVersion", Integer.class));
        assertEquals(manifest, GraphBindingManifest.fromValues(manifest.toValues()));
        var downgraded = new LinkedHashMap<>(manifest.toValues().asMap());
        downgraded.put("formatVersion", 1);
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphBindingManifest.fromValues(Values.copyOf(downgraded)));
        var missing =
                new LinkedHashMap<>(
                        (Map<?, ?>) manifest.toValues().require("tasks", List.class).get(0));
        missing.remove("stopContract");
        var invalid = new LinkedHashMap<>(manifest.toValues().asMap());
        invalid.put("tasks", List.of(missing));
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphBindingManifest.fromValues(Values.copyOf(invalid)));
    }

    @Test
    void noEffectCancellationIsAnExplicitWriteContractAndCannotAuthorizeUnknownEffects() {
        for (var effect :
                List.of(
                        TaskDescriptor.Effect.UNKNOWN,
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Effect.READ_ONLY))
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new TaskDescriptor(
                                    WRITE,
                                    ConfigurationSchema.anyObject(),
                                    effect,
                                    TaskDescriptor.Recovery.NONE,
                                    TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT));
        assertThrows(
                NullPointerException.class,
                () ->
                        new TaskDescriptor(
                                WRITE,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.NONE,
                                null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphBindingManifest.TaskContract(
                                WRITE,
                                "a".repeat(64),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT,
                                ""));
    }
}
