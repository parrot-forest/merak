package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class GraphCapabilityDocumentTest {
    @Test
    void
            onlyExecutableCapabilitiesAndPublicContractsAreExportedWithoutFactoriesOrBoundConfiguration() {
        var one = new TaskReference("unit", "1");
        var two = new TaskReference("unit", "2");
        var write = new TaskReference("write", "1");
        var hidden = new TaskReference("hidden", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        two,
                                        ConfigurationSchema.of("true"),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError("Capability export invoked a factory");
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        one,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError("Capability export invoked a factory");
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        write,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError();
                                })
                        .registerVersion(
                                new TaskDescriptor(
                                        hidden,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError();
                                });
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "published",
                        "1",
                        "host.1",
                        ActorAgentGraph.builder()
                                .node(
                                        "n",
                                        List.of(),
                                        tasks.bind(
                                                one,
                                                Values.of(
                                                        "private", "hidden-binding-configuration")))
                                .build(),
                        null);
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(one)
                        .allowTask(two)
                        .allowTask(write)
                        .graphs(graphs)
                        .allowGraph(published.reference())
                        .modes(
                                Set.of(
                                        GraphEvolutionMode.REWRITE_SELF,
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var data = policy.capabilities();
        assertSame(data, policy.capabilities());
        assertEquals(policy.contractHash(), data.require("policyHash", String.class));
        assertEquals(
                List.of("EXECUTE_SUBGRAPH", "REWRITE_SELF"), data.require("modes", List.class));
        var rows = data.require("tasks", List.class);
        assertEquals(2, rows.size());
        assertEquals("1", ((Map<?, ?>) rows.get(0)).get("version"));
        assertEquals("2", ((Map<?, ?>) rows.get(1)).get("version"));
        assertEquals(
                Map.of("type", "object"), ((Map<?, ?>) rows.get(0)).get("configurationSchema"));
        assertEquals(Boolean.TRUE, ((Map<?, ?>) rows.get(1)).get("configurationSchema"));
        assertEquals(1, data.require("graphs", List.class).size());
        assertFalse(data.toString().contains("hidden-binding-configuration"));
        assertFalse(data.toString().contains("factory"));
        assertThrows(UnsupportedOperationException.class, () -> ((Map<?, ?>) rows.get(0)).clear());
        assertThrows(UnsupportedOperationException.class, rows::clear);
        tasks.registerVersion(
                new TaskDescriptor(
                        new TaskReference("later", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored -> context -> {});
        assertEquals(2, policy.capabilities().require("tasks", List.class).size());
        assertEquals(
                policy.limits().maxDocumentBytes(),
                ((Map<?, ?>) data.get("limits").orElseThrow()).get("maxDocumentBytes"));
    }

    @Test
    void explicitWriteStopContractsAreVisibleOnlyWhenThatWriteEffectIsEnabled() {
        var write = new TaskReference("write", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        write,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.IDEMPOTENT,
                                        TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT),
                                ignored -> {
                                    throw new AssertionError();
                                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(write)
                        .effects(Set.of(TaskDescriptor.Effect.WRITE))
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var data = policy.capabilities();
        assertEquals(true, data.get("allowStopping").orElseThrow());
        var task = (Map<?, ?>) data.require("tasks", List.class).get(0);
        assertEquals("WRITE", task.get("effect"));
        assertEquals("CANCEL_ACK_NO_EFFECT", task.get("stopContract"));
        assertTrue(
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(write)
                        .build()
                        .capabilities()
                        .require("tasks", List.class)
                        .isEmpty());
    }
}
