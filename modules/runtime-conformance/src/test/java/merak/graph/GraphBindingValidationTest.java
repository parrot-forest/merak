package merak.graph;

import merak.MerakEngine;
import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class GraphBindingValidationTest {
    private static final Supplier<Task> NEVER =
            () -> {
                throw new AssertionError("factory must not be inspected");
            };

    private static ValueBinding bind(ValueReference reference) {
        return ValueBinding.required(reference);
    }

    @Test
    void unknownSourcesInferredCyclesAndLocalInputReferencesFailDuringPureCompilation() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .boundNode(
                                        "a",
                                        List.of(),
                                        NodeBindings.builder()
                                                .input(
                                                        "x",
                                                        bind(ValueReference.output("missing", "x")))
                                                .build(),
                                        NEVER)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .boundNode(
                                        "a",
                                        List.of(),
                                        NodeBindings.builder()
                                                .input("x", bind(ValueReference.output("b", "x")))
                                                .build(),
                                        NEVER)
                                .boundNode(
                                        "b",
                                        List.of(),
                                        NodeBindings.builder()
                                                .output("x", bind(ValueReference.output("a", "x")))
                                                .build(),
                                        NEVER)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .boundNode(
                                        "a",
                                        List.of(),
                                        NodeBindings.builder()
                                                .input("x", bind(ValueReference.localOutput("x")))
                                                .build(),
                                        NEVER)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), NEVER)
                                .output("x", bind(ValueReference.localOutput("x")))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("a", List.of(), NEVER)
                                .output("x", bind(ValueReference.result("missing", "x")))
                                .build());
    }

    @Test
    void bindingBudgetsUseCompleteLimitsAndBuildersHaveExplicitDefaults() {
        var options =
                NodeBindings.builder()
                        .input("one", bind(ValueReference.parameter("one")))
                        .input("two", bind(ValueReference.parameter("two")))
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder(
                                        GraphLimits.defaults().toBuilder().maxBindings(1).build())
                                .boundNode("a", List.of(), options, NEVER)
                                .build());
        assertEquals(
                0,
                ActorAgentGraph.builder(GraphLimits.defaults().toBuilder().maxBindings(0).build())
                        .node("a", List.of(), NEVER)
                        .build()
                        .plan()
                        .edgeCount());
        assertEquals(100_000, new GraphLimits(1, 0, 1, 1, 256, 100_000).maxBindings());
        assertEquals(
                100_000,
                GraphLimits.builder()
                        .maxNodes(1)
                        .maxEdges(0)
                        .maxTasks(1)
                        .maxTasksPerNode(1)
                        .maxIdentifierLength(256)
                        .build()
                        .maxBindings());
        assertEquals(
                100_000,
                JsonGraphParser.Limits.builder()
                        .maxDocumentBytes(1000)
                        .maxNodes(1)
                        .maxEdges(0)
                        .maxTasks(1)
                        .maxTasksPerNode(1)
                        .maxDepth(20)
                        .maxStringLength(256)
                        .maxNumberLength(128)
                        .maxIdentifierLength(256)
                        .build()
                        .maxBindings());
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphLimits.defaults().toBuilder().maxBindings(-1).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> JsonGraphParser.Limits.defaults().toBuilder().maxBindings(-1).build());
        var parser =
                new JsonGraphParser(
                        new TaskRegistry()
                                .registerVersion(
                                        merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                        config -> context -> {}),
                        JsonGraphParser.Limits.defaults().toBuilder().maxBindings(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser.parse(
                                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"a\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}],\"inputBindings\":{\"x\":{\"from\":\"parameter\",\"key\":\"x\"}}}]}"));
    }

    @Test
    void bindingPlansAreReadOnlyAndKeepDeclarationOrderAsPartOfEquality() {
        var builder = NodeBindings.builder().input("one", bind(ValueReference.parameter("one")));
        var bindings = builder.build();
        builder.input("two", bind(ValueReference.parameter("two")));
        var first =
                ActorAgentGraph.builder()
                        .boundNode("a", List.of(), bindings, NEVER)
                        .output("one", bind(ValueReference.parameter("one")))
                        .output("two", bind(ValueReference.parameter("two")))
                        .build();
        var reversed =
                ActorAgentGraph.builder()
                        .boundNode("a", List.of(), bindings, NEVER)
                        .output("two", bind(ValueReference.parameter("two")))
                        .output("one", bind(ValueReference.parameter("one")))
                        .build();
        assertTrue(first.plan().sameStructure(reversed.plan()));
        assertNotEquals(first.plan(), reversed.plan());
        var same =
                ActorAgentGraph.builder()
                        .boundNode("a", List.of(), bindings, NEVER)
                        .output("one", bind(ValueReference.parameter("one")))
                        .output("two", bind(ValueReference.parameter("two")))
                        .build();
        assertEquals(first.plan(), same.plan());
        assertEquals(first.plan().hashCode(), same.plan().hashCode());
        assertEquals(1, bindings.inputs().size());
        assertThrows(UnsupportedOperationException.class, () -> bindings.inputs().clear());
        assertThrows(UnsupportedOperationException.class, () -> first.outputMapping().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> first.plan().nodes().get("a").bindings().inputs().clear());
    }

    @Test
    void invalidReferenceAndDuplicateTargetsAreRejectedWithoutCallingFactories() {
        assertThrows(NullPointerException.class, () -> new ValueReference(null, null, "key"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ValueReference(ValueReference.Source.PARAMETER, "node", "key"));
        assertThrows(IllegalArgumentException.class, () -> ValueReference.output(null, "key"));
        assertThrows(
                IllegalArgumentException.class, () -> ValueReference.parameter("x".repeat(65_537)));
        assertThrows(NullPointerException.class, () -> ValueBinding.required(null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        NodeBindings.builder()
                                .input(" ", bind(ValueReference.parameter("x")))
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        NodeBindings.builder()
                                .input("x", bind(ValueReference.parameter("x")))
                                .input("x", bind(ValueReference.parameter("x"))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        NodeBindings.builder()
                                .output("x", bind(ValueReference.localOutput("x")))
                                .output("x", bind(ValueReference.localOutput("x"))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .output("x", bind(ValueReference.parameter("x")))
                                .output("x", bind(ValueReference.parameter("x"))));
    }

    @Test
    void jsonSchemaVersionAndBindingErrorsHaveBoundedPreciseLocations() {
        var parser =
                new JsonGraphParser(
                        new TaskRegistry()
                                .registerVersion(
                                        merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                        config -> context -> {}));
        for (String version :
                List.of("null", "true", "1.0", "2", "\"1\"", "999999999999999999999999"))
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () ->
                                            parser.parse(
                                                    "{\"schemaVersion\":"
                                                            + version
                                                            + ",\"nodes\":[]}"))
                            .getMessage()
                            .startsWith("/schemaVersion:"));
        String prefix =
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"a\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}],\"inputBindings\":{\"x\":";
        for (String invalid :
                List.of(
                        "null",
                        "[]",
                        "{}",
                        "{\"from\":\"unknown\"}",
                        "{\"from\":\"output\"}",
                        "{\"from\":\"parameter\",\"node\":\"a\"}",
                        "{\"from\":\"parameter\",\"key\":2}",
                        "{\"from\":\"parameter\",\"required\":null}",
                        "{\"from\":\"parameter\",\"extra\":1}",
                        "{\"from\":\"localOutput\"}"))
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> parser.parse(prefix + invalid + "}}]}"))
                            .getMessage()
                            .startsWith("/nodes/0/inputBindings/x"),
                    invalid);
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parser.parse(
                                                prefix
                                                        + "{\"from\":\"output\",\"node\":\"missing\"}}}]}"))
                        .getMessage()
                        .startsWith("/nodes/0/inputBindings/x/node:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse("{\"nodes\":[],\"outputMapping\":{}}"))
                        .getMessage()
                        .startsWith("/schemaVersion:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parser.parse(
                                                "{\"schemaVersion\":1,\"inputSchema\":null,\"nodes\":[]}"))
                        .getMessage()
                        .startsWith("/inputSchema:"));
    }

    @Test
    void inputSchemaRejectsNonJsonValuesWithoutCallingPojoGettersOrTargetFactory()
            throws Exception {
        var getters = new AtomicInteger();
        var targetFactories = new AtomicInteger();
        Object object =
                new Object() {
                    public String getValue() {
                        getters.incrementAndGet();
                        throw new AssertionError("getter called");
                    }
                };
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "source",
                                List.of(),
                                () -> context -> context.setOutput("value", object))
                        .boundNode(
                                "target",
                                List.of(),
                                NodeBindings.builder()
                                        .input(
                                                "value",
                                                bind(ValueReference.output("source", "value")))
                                        .inputSchema(ConfigurationSchema.anyObject())
                                        .build(),
                                () -> {
                                    targetFactories.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.submit(MerakJob.of("opaque", graph)).await();
            assertTrue(result.isFailed());
            assertEquals(0, getters.get());
            assertEquals(0, targetFactories.get());
        }
    }

    @Test
    void strategyViewsShareTheSameBoundInputWithoutReplacingOriginalParameterOrInputViews()
            throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), () -> context -> context.setOutput("n", 21))
                        .boundNode(
                                "strategy",
                                List.of(),
                                NodeBindings.builder()
                                        .input("value", bind(ValueReference.output("source", "n")))
                                        .build(),
                                () ->
                                        new merak.api.MerakStrategyTask() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                return true;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {}

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                assertEquals(
                                                        21,
                                                        context.input("source")
                                                                .require("n", Integer.class));
                                                context.setResult(
                                                        "answer",
                                                        context.boundInputs()
                                                                        .require(
                                                                                "value",
                                                                                Integer.class)
                                                                * context.parameters()
                                                                        .require(
                                                                                "factor",
                                                                                Integer.class));
                                            }
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            assertEquals(
                    42,
                    engine.submit(
                                    MerakJob.of("strategy", graph)
                                            .withParameters(Values.of("factor", 2)))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
        }
    }
}
