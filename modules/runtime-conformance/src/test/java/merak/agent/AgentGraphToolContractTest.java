package merak.agent;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class AgentGraphToolContractTest {
    private static final TaskReference TOOL = new TaskReference("host.tool", "1"),
            PUBLIC = new TaskReference("public.tool", "1");

    private static ToolDescriptor tool() {
        return new ToolDescriptor(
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
    }

    private static GraphEvolutionPolicy base() {
        return GraphEvolutionPolicy.builder(new TaskRegistry(), "host.1")
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                .build();
    }

    private static AgentDefinition definition(AgentGraphPolicy policy, AtomicInteger calls) {
        return new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            calls.incrementAndGet();
                            throw new AssertionError(
                                    "Graph construction must not invoke the model");
                        },
                        Values.empty(),
                        "private-system-marker",
                        new ToolRegistry()
                                .register(
                                        tool(),
                                        (call, context) -> {
                                            calls.incrementAndGet();
                                            throw new AssertionError(
                                                    "Graph construction must not invoke tools");
                                        }),
                        Set.of(TOOL),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty())
                .withGraphPolicy(policy);
    }

    @Test
    void adapterOnlyPolicyIsExplicitImmutableAndPreservedByAuthorizationCopies() {
        assertThrows(IllegalArgumentException.class, () -> AgentGraphPolicy.of(base()));
        var mapping = new LinkedHashMap<TaskReference, TaskReference>();
        mapping.put(PUBLIC, TOOL);
        var policy = AgentGraphPolicy.of(base(), mapping);
        mapping.clear();
        assertEquals(Map.of(PUBLIC, TOOL), policy.toolAdapters());
        assertThrows(UnsupportedOperationException.class, () -> policy.toolAdapters().clear());
        var authorized =
                policy.withAuthorization(
                        new AgentGraphAuthorizationPolicy(
                                new TaskReference("authorize", "1"),
                                Set.of(),
                                true,
                                request -> true));
        assertEquals(policy.toolAdapters(), authorized.toolAdapters());
        assertTrue(authorized.requiresApproval());
        assertEquals(1, authorized.capabilities().require("toolAdapters", List.class).size());
        assertThrows(IllegalArgumentException.class, () -> policy.withToolAdapters(Map.of()));
    }

    @Test
    void generatedHostGraphsAreDeterministicAndPinAdapterMappingWithoutCallingFactoriesOrSdk() {
        var calls = new AtomicInteger();
        var policy = AgentGraphPolicy.of(base(), Map.of(PUBLIC, TOOL));
        var graph = AgentJobs.graph(definition(policy, calls));
        var same = AgentJobs.graph(definition(policy, calls));
        assertEquals(graph.plan().definitionHash("host.1"), same.plan().definitionHash("host.1"));
        assertEquals(0, calls.get());
        assertFalse(graph.plan().toJson().contains("private-system-marker"));
        var other =
                AgentJobs.graph(
                        definition(
                                policy.withToolAdapters(
                                        Map.of(new TaskReference("public.other", "1"), TOOL)),
                                calls));
        assertNotEquals(
                graph.plan().definitionHash("host.1"), other.plan().definitionHash("host.1"));
        var twoAliases =
                AgentJobs.graph(
                        definition(
                                policy.withToolAdapters(
                                        Map.of(
                                                PUBLIC,
                                                TOOL,
                                                new TaskReference("public.other", "1"),
                                                TOOL)),
                                calls));
        assertNotEquals(
                graph.plan().definitionHash("host.1"), twoAliases.plan().definitionHash("host.1"));
        assertEquals(0, calls.get());
    }

    @Test
    void adaptersRequireAnAllowedExactToolAndCannotReplaceAnExistingHostTask() {
        var calls = new AtomicInteger();
        var absent = AgentGraphPolicy.of(base(), Map.of(PUBLIC, new TaskReference("absent", "1")));
        assertThrows(IllegalArgumentException.class, () -> definition(absent, calls));
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        PUBLIC,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    calls.incrementAndGet();
                                    throw new AssertionError();
                                });
        var base =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(PUBLIC)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var duplicate = definition(AgentGraphPolicy.of(base, Map.of(PUBLIC, TOOL)), calls);
        assertThrows(IllegalArgumentException.class, () -> AgentJobs.graph(duplicate));
        assertEquals(0, calls.get());
    }

    @Test
    void
            registryExtensionIsAFrozenCopyAndRetainsComposedBindingsWithoutChangingOriginalCapabilities() {
        var one = new TaskReference("one", "1");
        var two = new TaskReference("two", "1");
        var first =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        one,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> {});
        var second =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        two,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.WRITE,
                                        TaskDescriptor.Recovery.NONE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> {});
        var extended = first.withVersionsFrom(second);
        assertEquals(2, extended.descriptors().size());
        assertEquals(1, first.descriptors().size());
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        extended.registerVersion(
                                merak.graph.TaskDescriptor.inMemory("mutable", "1"),
                                ignored -> context -> {}));
        assertThrows(IllegalArgumentException.class, () -> first.withVersionsFrom(first));
        var original =
                GraphEvolutionPolicy.builder(first, "host.1")
                        .allowTask(one)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var expanded = original.withTaskCapabilities(second);
        assertEquals(original.limits(), expanded.limits());
        assertEquals(original.modes(), expanded.modes());
        assertEquals(1, original.capabilities().require("tasks", List.class).size());
        assertEquals(
                1,
                expanded.capabilities().require("tasks", List.class).size(),
                "Adding a capability must not broaden the original effect policy");
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "write",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        two.type(),
                                                                        "version",
                                                                        "1")))))));
        assertThrows(
                IllegalArgumentException.class,
                () -> expanded.compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false));
    }
}
