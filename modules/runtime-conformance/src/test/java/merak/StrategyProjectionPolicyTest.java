package merak;

import merak.api.*;
import merak.graph.*;
import merak.core.dag.*;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class StrategyProjectionPolicyTest {
    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "projection_begin";

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutput("n", 21);
        }
    }

    public static class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "projection_end";

        @Override
        public void execute(MerakTaskContext context) {
            context.setResult("answer", context.inputIsInteger(0, "n").get() * 2);
        }
    }

    private static TaskNode<?> node(boolean start) {
        var task = start ? new Begin() : new End();
        task.setJobName("projection").initBaseTask();
        var node = SerialPipelineTaskNode.create(start ? "begin" : "end");
        node.setTaskNode(List.of(task));
        if (start) node.setStart().getOutEdgeIndexes(new int[] {-1});
        else node.setEnd().setInEdgeIndexes(new int[] {0});
        return node;
    }

    private static ActorAgentGraph strategy(AtomicInteger factories) {
        var start = node(true);
        var end = node(false);
        var startDeclaration =
                new StrategyNodeDeclaration(
                        "nodes-1",
                        List.of(
                                new StrategyTaskDeclaration(
                                        Begin.class,
                                        TaskDescriptor.inMemory("begin", "1"),
                                        Values.empty())),
                        merak.graph.NodeControls.defaults());
        var endDeclaration =
                new StrategyNodeDeclaration(
                        "nodes-1",
                        List.of(
                                new StrategyTaskDeclaration(
                                        End.class,
                                        TaskDescriptor.inMemory("end", "1"),
                                        Values.empty())),
                        merak.graph.NodeControls.defaults());
        var dag =
                new Dag()
                        .addDeclaredTaskNode(
                                start,
                                startDeclaration,
                                declaration -> {
                                    factories.incrementAndGet();
                                    return node(true);
                                })
                        .addDeclaredTaskNode(
                                end,
                                endDeclaration,
                                declaration -> {
                                    factories.incrementAndGet();
                                    return node(false);
                                });
        return StrategyGraphs.compile("projection", dag);
    }

    @Test
    void
            compiledStrategyKeepsStartEndPoliciesAndAppliesExplicitGraphProjectionWithoutRebuildingFactories()
                    throws Exception {
        var factories = new AtomicInteger();
        var source = strategy(factories);
        var original = PublishedGraph.prepare("strategy", "1", "handlers", source);
        var projected =
                original.graph()
                        .withOutputMapping(
                                Map.of(
                                        "visible",
                                        ValueBinding.required(
                                                ValueReference.result("node.-1", "answer"))));
        assertEquals(0, factories.get());
        assertTrue(projected.graphReference().isEmpty());
        assertEquals(original.reference(), original.graph().graphReference().orElseThrow());
        assertTrue(projected.plan().sameStructure(source.plan()));
        assertFalse(source.projectsOutput());
        assertEquals(2, projected.plan().taskCount());
        assertNotEquals(
                original.reference().definitionHash(),
                PublishedGraph.prepare("strategy", "2", "handlers", projected)
                        .reference()
                        .definitionHash());
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.submit(MerakJob.of("projected_strategy", projected)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(Map.of("visible", 42), result.result().asMap());
            assertEquals(2, result.outputs().size());
            assertEquals(2, factories.get());
            var empty =
                    engine.submit(
                                    MerakJob.of(
                                            "empty_projection", source.withOutputMapping(Map.of())))
                            .await();
            assertTrue(empty.isSucceed());
            assertTrue(empty.result().asMap().isEmpty());
            assertEquals(2, empty.outputs().size());
            assertEquals(4, factories.get());
            var missing =
                    engine.submit(
                            MerakJob.of(
                                    "missing",
                                    source.withOutputMapping(
                                            Map.of(
                                                    "required",
                                                    ValueBinding.required(
                                                            ValueReference.result(
                                                                    "node.-1", "missing"))))));
            assertEquals(MerakJobResult.Status.FAILED, missing.await().status());
            assertTrue(
                    missing.nodeSnapshots().values().stream()
                            .allMatch(snapshot -> snapshot.state() == NodeState.SUCCEEDED));
            assertEquals(6, factories.get());
        }
    }

    @Test
    void projectionCopiesSchemaAndOriginalLimitsAndValidatesBeforeTaskFactories() throws Exception {
        var calls = new AtomicInteger();
        var limits = GraphLimits.defaults().toBuilder().maxBindings(1).build();
        var source =
                ActorAgentGraph.builder(limits)
                        .inputSchema(
                                ConfigurationSchema.of(
                                        "{\"type\":\"object\",\"required\":[\"input\"]}"))
                        .node(
                                "one",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> context.setResult("value", 42);
                                })
                        .build();
        var mapping = new LinkedHashMap<String, ValueBinding>();
        mapping.put("out", ValueBinding.required(ValueReference.result("one", "value")));
        var projected = source.withOutputMapping(mapping);
        mapping.clear();
        assertEquals(1, projected.outputMapping().size());
        assertEquals(source.inputSchema(), projected.inputSchema());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        source.withOutputMapping(
                                Map.of(
                                        "bad",
                                        ValueBinding.required(
                                                ValueReference.result("unknown", "value")))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        source.withOutputMapping(
                                Map.of(
                                        "first",
                                        ValueBinding.required(
                                                ValueReference.result("one", "value")),
                                        "second",
                                        ValueBinding.required(
                                                ValueReference.result("one", "value")))));
        assertThrows(NullPointerException.class, () -> source.withOutputMapping(null));
        assertEquals(0, calls.get());
        try (var engine = MerakEngine.createAndStart()) {
            assertTrue(engine.submit(MerakJob.of("missing_input", projected)).await().isFailed());
            assertEquals(0, calls.get());
            assertEquals(
                    42,
                    engine.submit(
                                    MerakJob.of("provided_input", projected)
                                            .withParameters(Values.of("input", 1)))
                            .await()
                            .result()
                            .get("out", Integer.class)
                            .get());
            assertEquals(1, calls.get());
        }
    }
}
