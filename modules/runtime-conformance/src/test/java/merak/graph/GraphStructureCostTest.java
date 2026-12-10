package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class GraphStructureCostTest {
    private static final TaskReference TASK = new TaskReference("task", "1");

    private static TaskRegistry registry() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                TASK,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            throw new AssertionError("Cost measurement invoked a factory");
                        });
    }

    private static Values node(String id) {
        return Values.copyOf(
                Map.of("id", id, "tasks", List.of(Map.of("type", TASK.type(), "version", "1"))));
    }

    @Test
    void repeatedSharedTemplatesCountAtEachDeclarationButDoNotMultiplyByPotentialChildren() {
        var registry = registry();
        var leaf =
                ActorAgentGraph.builder()
                        .node("a", List.of(), registry.bind(TASK, Values.empty()))
                        .node("b", List.of("a"), registry.bind(TASK, Values.empty()))
                        .build();
        var fan =
                new FanOutDefinition(
                        "fan",
                        leaf,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        var loop = new LoopDefinition("loop", leaf, LoopLimits.defaults());
        var root =
                ActorAgentGraph.builder()
                        .dynamicNode(
                                "root",
                                List.of(),
                                NodeBindings.none(),
                                NodeExecutionPolicy.defaults(),
                                NodeControls.defaults(),
                                Map.of(fan.name(), fan),
                                Map.of(loop.name(), loop),
                                registry.bind(TASK, Values.empty()))
                        .build();
        assertEquals(new GraphStructureCost(5, 2, 2), GraphStructureCost.measure(root));
        assertEquals(new GraphStructureCost(0, 0, 1), GraphStructureCost.measure(root, List.of()));
    }

    @Test
    void compiledDocumentsReturnTheSameRecursiveCostUsedForAdmissionValidation() {
        var tasks = registry();
        var leaf =
                ActorAgentGraph.builder()
                        .node("a", List.of(), tasks.bind(TASK, Values.empty()))
                        .node("b", List.of("a"), tasks.bind(TASK, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var ref = graphs.publish("leaf", "1", "host.1", leaf, null).reference();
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
        var row = new LinkedHashMap<>(node("root").asMap());
        row.put(
                "fanOuts",
                Map.of("a", Map.of("graphRef", reference), "b", Map.of("graphRef", reference)));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(TASK)
                        .graphs(graphs)
                        .allowGraph(ref)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var result =
                policy.compile(
                        GraphDocument.of(
                                Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(row)))),
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        true);
        assertEquals(new GraphStructureCost(5, 2, 2), result.cost());
        var compiledGraph = result.graph();
        assertEquals(
                result.cost(),
                new GraphEvolutionPolicy.Compiled(
                                result.document(),
                                compiledGraph,
                                result.manifest(),
                                merak.graph.GraphStructureCost.measure(compiledGraph))
                        .cost());
    }

    @Test
    void bindingOnlyPatchesChargeTheirRetainedPrivateDefinitionsAndRemovalDoesNotRefundPriorCost() {
        var tasks = registry();
        var leaf =
                ActorAgentGraph.builder()
                        .node("a", List.of(), tasks.bind(TASK, Values.empty()))
                        .node("b", List.of("a"), tasks.bind(TASK, Values.empty()))
                        .projectOutput()
                        .build();
        var body =
                new FanOutDefinition(
                        "private",
                        leaf,
                        new FanOutLimits(1, 2, 8, 1, 4096, 4096),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        var composed = new TaskReference("composed", "1");
        tasks.registerComposedVersion(
                new TaskDescriptor(
                        composed,
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                body,
                ignored -> {
                    throw new AssertionError();
                });
        var base =
                ActorAgentGraph.builder()
                        .node("controller", List.of(), tasks.bind(TASK, Values.empty()))
                        .node("future", List.of("controller"), tasks.bind(composed, Values.empty()))
                        .build();
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(TASK)
                        .allowTask(composed)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var adjusted =
                policy.compilePatch(
                        GraphPatch.builder()
                                .updateBindings("future", Values.of("outputMapping", Map.of()))
                                .build(),
                        base,
                        false);
        assertEquals(new GraphStructureCost(3, 2, 2), adjusted.cost());
        var removed =
                policy.compilePatch(GraphPatch.builder().removeNode("future").build(), base, false);
        assertEquals(new GraphStructureCost(1, 0, 1), removed.cost());
        var limit =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(TASK)
                        .allowTask(composed)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .limits(
                                GraphEvolutionLimits.defaults().toBuilder()
                                        .maxNodesPerProposal(2)
                                        .build())
                        .build();
        assertThrows(
                GraphEvolutionException.class,
                () ->
                        limit.compilePatch(
                                GraphPatch.builder()
                                        .updateBindings(
                                                "future", Values.of("outputMapping", Map.of()))
                                        .build(),
                                base,
                                false));
    }

    @Test
    void invalidCostsAreRejectedWithoutOverflowOrImplicitDepthDefaults() {
        assertThrows(IllegalArgumentException.class, () -> new GraphStructureCost(-1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new GraphStructureCost(0, -1, 1));
        assertThrows(IllegalArgumentException.class, () -> new GraphStructureCost(0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new GraphStructureCost(0, 0, 65));
        assertEquals(
                Long.MAX_VALUE, new GraphStructureCost(Long.MAX_VALUE, Long.MAX_VALUE, 64).nodes());
    }
}
