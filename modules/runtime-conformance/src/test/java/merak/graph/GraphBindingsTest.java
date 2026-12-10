package merak.graph;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class GraphBindingsTest {
    private static ValueBinding required(ValueReference reference) {
        return ValueBinding.required(reference);
    }

    private static void released(MerakEngine engine) {
        assertEquals(0, engine.activeJobCount());
        assertEquals(0, engine.resourceStatistics().admittedNodes());
        assertEquals(0, engine.resourceStatistics().reservedNodeCells());
        assertEquals(0, engine.resourceStatistics().reservedRunCells());
    }

    @Test
    void codeAndJsonUseTheSameBindingsSchemasAndGraphProjection() throws Exception {
        String inputSchema =
                "{\"type\":\"object\",\"required\":[\"value\",\"factor\"],\"properties\":{\"value\":{\"type\":\"integer\"},\"factor\":{\"type\":\"integer\"}}}";
        String parameterSchema =
                "{\"type\":\"object\",\"required\":[\"factor\"],\"properties\":{\"factor\":{\"type\":\"integer\"}}}";
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("source", "1"),
                                config -> {
                                    calls.incrementAndGet();
                                    return context -> {
                                        context.setOutput("raw", 21);
                                        context.setOutputInteger(5);
                                        context.setResult("carry", 7);
                                        context.setResultInteger(9);
                                    };
                                })
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("multiply", "1"),
                                config -> {
                                    calls.incrementAndGet();
                                    return context -> {
                                        Values bound = context.boundInputs();
                                        assertEquals(
                                                5, bound.require("defaultOutput", Integer.class));
                                        assertEquals(
                                                9, bound.require("defaultResult", Integer.class));
                                        assertEquals(7, bound.require("carry", Integer.class));
                                        assertTrue(bound.get("absent").isEmpty());
                                        assertEquals(1, context.inputCount());
                                        assertEquals(
                                                21,
                                                context.input("source")
                                                        .require("raw", Integer.class));
                                        assertEquals(
                                                7,
                                                context.inheritedResult()
                                                        .require("carry", Integer.class));
                                        assertEquals(
                                                2,
                                                context.parameters()
                                                        .require("factor", Integer.class));
                                        assertThrows(
                                                UnsupportedOperationException.class,
                                                () -> bound.asMap().clear());
                                        assertThrows(
                                                IllegalStateException.class,
                                                () ->
                                                        context.initializeBoundInputs(
                                                                Values.empty()));
                                        context.setOutput(
                                                "private",
                                                bound.require("value", Integer.class)
                                                        * bound.require("factor", Integer.class));
                                        context.setResult("state", "VALUE_NOT_IN_PLAN");
                                    };
                                });
        var bindings =
                NodeBindings.builder()
                        .input("value", required(ValueReference.output("source", "raw")))
                        .input("factor", required(ValueReference.parameter("factor")))
                        .input("carry", required(ValueReference.result("source", "carry")))
                        .input("defaultOutput", required(ValueReference.output("source", null)))
                        .input("defaultResult", required(ValueReference.result("source", null)))
                        .input(
                                "absent",
                                ValueBinding.optional(ValueReference.output("source", "missing")))
                        .output("visible", required(ValueReference.localOutput("private")))
                        .output("seed", required(ValueReference.parameter("factor")))
                        .output("state", required(ValueReference.localResult("state")))
                        .output("raw", required(ValueReference.output("source", "raw")))
                        .inputSchema(ConfigurationSchema.of(inputSchema))
                        .outputSchema(ConfigurationSchema.of("{\"required\":[\"visible\"]}"))
                        .build();
        var code =
                ActorAgentGraph.builder()
                        .inputSchema(ConfigurationSchema.of(parameterSchema))
                        .node(
                                "source",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("source", "1"),
                                        Values.empty()))
                        .boundNode(
                                "multiply",
                                List.of(),
                                bindings,
                                registry.bind(
                                        new merak.graph.TaskReference("multiply", "1"),
                                        Values.empty()))
                        .output("answer", required(ValueReference.output("multiply", "visible")))
                        .output("state", required(ValueReference.result("multiply", "state")))
                        .output("carried", required(ValueReference.result("source", "carry")))
                        .output("factor", required(ValueReference.parameter("factor")))
                        .build();
        String json =
                """
                {"schemaVersion":1,"inputSchema":%s,"nodes":[
                  {"id":"source","tasks":[{"type":"source","version":"1"}]},
                  {"id":"multiply","inputBindings":{
                     "value":{"from":"output","node":"source","key":"raw"},"factor":{"from":"parameter","key":"factor"},
                     "carry":{"from":"result","node":"source","key":"carry"},"defaultOutput":{"from":"output","node":"source"},
                     "defaultResult":{"from":"result","node":"source","key":null},"absent":{"from":"output","node":"source","key":"missing","required":false}},
                   "outputMapping":{"visible":{"from":"localOutput","key":"private"},"seed":{"from":"parameter","key":"factor"},
                     "state":{"from":"localResult","key":"state"},"raw":{"from":"output","node":"source","key":"raw"}},
                   "inputSchema":%s,"outputSchema":{"required":["visible"]},"tasks":[{"type":"multiply","version":"1"}]}],
                 "outputMapping":{"answer":{"from":"output","node":"multiply","key":"visible"},
                    "state":{"from":"result","node":"multiply","key":"state"},"carried":{"from":"result","node":"source","key":"carry"},
                    "factor":{"from":"parameter","key":"factor"}}}
                """
                        .formatted(parameterSchema, inputSchema);
        var parsed = new JsonGraphParser(registry).parse(json);
        assertEquals(code.plan(), parsed.plan());
        assertEquals(code.plan().toJson(), parsed.plan().toJson());
        assertEquals(
                List.of("source"), new ArrayList<>(parsed.nodes().get("multiply").dependencies()));
        assertEquals(1, parsed.plan().edgeCount());
        assertEquals(1, parsed.schemaVersion());
        assertEquals(0, calls.get());
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(32)
                                .maxActiveJobs(4)
                                .build()
                                .toBuilder()
                                .maxMaterializedNodes(1)
                                .build())) {
            for (var graph : List.of(code, parsed)) {
                var handle =
                        engine.submit(
                                MerakJob.of("bindings", graph)
                                        .withParameters(Values.of("factor", 2)));
                var result = handle.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(
                        List.of("answer", "state", "carried", "factor"),
                        new ArrayList<>(result.result().asMap().keySet()));
                assertFalse(result.outputs().get("multiply").get("private").isPresent());
                assertEquals(21, result.outputs().get("multiply").require("raw", Integer.class));
                assertEquals("VALUE_NOT_IN_PLAN", result.result().get("state", String.class).get());
                assertFalse(handle.plan().orElseThrow().toJson().contains("VALUE_NOT_IN_PLAN"));
                released(engine);
            }
        }
        assertEquals(4, calls.get());
    }

    @Test
    void requiredParametersAndGraphInputSchemaFailBeforeAnyTaskFactory() throws Exception {
        var calls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .boundNode(
                                "root",
                                List.of(),
                                NodeBindings.builder()
                                        .input("value", required(ValueReference.parameter("value")))
                                        .build(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var missing = engine.submit(MerakJob.of("missing", graph));
            assertTrue(missing.await().isFailed());
            assertTrue(missing.plan().isEmpty());
            var schema =
                    ActorAgentGraph.builder()
                            .inputSchema(
                                    ConfigurationSchema.of(
                                            "{\"required\":[\"count\"],\"properties\":{\"count\":{\"type\":\"integer\"}}}"))
                            .node(
                                    "root",
                                    List.of(),
                                    () -> {
                                        calls.incrementAndGet();
                                        return context -> {};
                                    })
                            .build();
            var invalid =
                    engine.submit(
                            MerakJob.of("invalid", schema)
                                    .withParameters(Values.of("count", "wrong")));
            assertTrue(invalid.await().isFailed());
            assertTrue(invalid.plan().isEmpty());
            assertEquals(0, calls.get());
            released(engine);
            var optional =
                    ActorAgentGraph.builder()
                            .boundNode(
                                    "root",
                                    List.of(),
                                    NodeBindings.builder()
                                            .input(
                                                    "optional",
                                                    ValueBinding.optional(
                                                            ValueReference.parameter("missing")))
                                            .build(),
                                    () ->
                                            context ->
                                                    assertEquals(
                                                            Values.empty(), context.boundInputs()))
                            .build();
            assertTrue(engine.submit(MerakJob.of("optional", optional)).await().isSucceed());
        }
    }

    @Test
    void missingDynamicInputFailsBeforeTargetFactoryAndKeepsSuccessfulMappedContribution()
            throws Exception {
        var targetFactories = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), () -> context -> context.setResult("keep", 7))
                        .boundNode(
                                "target",
                                List.of(),
                                NodeBindings.builder()
                                        .input(
                                                "value",
                                                required(ValueReference.output("source", "absent")))
                                        .build(),
                                () -> {
                                    targetFactories.incrementAndGet();
                                    return context -> fail("target must not start");
                                })
                        .output("good", required(ValueReference.result("source", "keep")))
                        .output("missing", required(ValueReference.result("target", "never")))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("missing_input", graph));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(7, result.result().get("good", Integer.class).get());
            assertEquals(0, targetFactories.get());
            assertFalse(result.outputs().containsKey("target"));
            assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("target").state());
            released(engine);
        }
    }

    @Test
    void outputSchemaFailureDoesNotPublishLocalOutputOrResultAndRunsPostHookFirst()
            throws Exception {
        var post = new AtomicInteger();
        var task =
                new Task() {
                    public void execute(MerakTaskContext context) {
                        context.setOutput("value", "wrong");
                        context.setResult("mustNotLeak", 99);
                    }

                    public void postExecute(MerakTaskContext context) {
                        post.incrementAndGet();
                    }
                };
        var graph =
                ActorAgentGraph.builder()
                        .boundNode(
                                "bad",
                                List.of(),
                                NodeBindings.builder()
                                        .outputSchema(
                                                ConfigurationSchema.of(
                                                        "{\"properties\":{\"value\":{\"type\":\"integer\"}}}"))
                                        .build(),
                                () -> task)
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("schema_failure", graph)).await();
            assertTrue(result.isFailed());
            assertTrue(result.outputs().isEmpty());
            assertTrue(result.result().asMap().isEmpty());
            assertEquals(1, post.get());
            released(engine);
        }
    }

    @Test
    void bindingsSelectPerNodeResultsEvenWhenInheritedMergeHasConflictingKeys() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("left", List.of(), () -> context -> context.setResult("value", 1))
                        .node("right", List.of(), () -> context -> context.setResult("value", 2))
                        .boundNode(
                                "join",
                                List.of(),
                                NodeBindings.builder()
                                        .input(
                                                "left",
                                                required(ValueReference.result("left", "value")))
                                        .input(
                                                "right",
                                                required(ValueReference.result("right", "value")))
                                        .build(),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    2,
                                                    context.inheritedResult()
                                                            .require("value", Integer.class));
                                            context.setResult(
                                                    "answer",
                                                    context.boundInputs()
                                                                    .require("left", Integer.class)
                                                            + context.boundInputs()
                                                                    .require(
                                                                            "right",
                                                                            Integer.class));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    3,
                    engine.submit(MerakJob.of("join", graph))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
        }
    }

    @Test
    void graphOutputFailureKeepsNodeSuccessAndGraphMappingDoesNotOverwriteBusinessFailure()
            throws Exception {
        var missing =
                ActorAgentGraph.builder()
                        .node("ok", List.of(), () -> context -> context.setResult("value", 1))
                        .output("answer", required(ValueReference.output("ok", "missing")))
                        .output("partial", required(ValueReference.result("ok", "value")))
                        .build();
        var failure = new AssertionError("original failure");
        var failed =
                ActorAgentGraph.builder()
                        .node("good", List.of(), () -> context -> context.setResult("value", 7))
                        .node(
                                "bad",
                                List.of("good"),
                                () ->
                                        context -> {
                                            context.setResult("bad", 99);
                                            throw failure;
                                        })
                        .output("good", required(ValueReference.result("good", "value")))
                        .output("bad", required(ValueReference.result("bad", "bad")))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("missing_output", missing));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertEquals(1, result.result().get("partial", Integer.class).get());
            assertEquals(NodeState.SUCCEEDED, handle.nodeSnapshots().get("ok").state());
            assertEquals(RunState.FAILED, handle.snapshot().orElseThrow().state());
            var original = engine.submit(MerakJob.of("failed", failed)).await();
            assertSame(failure, original.cause());
            assertEquals(Values.of("good", 7), original.result());
            released(engine);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationAndDeadlineKeepOriginalTerminalAndOnlyMapSuccessfulNodes(boolean deadline)
            throws Exception {
        var entered = new CountDownLatch(1);
        var hold = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("good", List.of(), () -> context -> context.setResult("value", 7))
                        .node(
                                "waiting",
                                List.of("good"),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            hold.await();
                                            context.setResult("late", 99);
                                        })
                        .output("good", required(ValueReference.result("good", "value")))
                        .output("waiting", required(ValueReference.result("waiting", "late")))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("cancel", graph)
                                    .withTimeout(
                                            deadline
                                                    ? Duration.ofMillis(600)
                                                    : Duration.ofSeconds(5)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            if (!deadline) handle.cancel();
            var result = handle.await();
            assertEquals(
                    deadline ? MerakJobResult.Status.TIMED_OUT : MerakJobResult.Status.CANCELLED,
                    result.status());
            assertEquals(Values.of("good", 7), result.result());
            released(engine);
        } finally {
            hold.countDown();
        }
    }

    @Test
    void graphProjectionDoesNotSkipUnselectedIndependentComponents() throws Exception {
        var entered = new CountDownLatch(1);
        var hold = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node("chosen", List.of(), () -> context -> context.setResult("value", 42))
                        .node(
                                "other",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            hold.await();
                                            context.setResult("private", 99);
                                        })
                        .output("answer", required(ValueReference.result("chosen", "value")))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("components", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertFalse(handle.completion().toCompletableFuture().isDone());
            hold.countDown();
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(2, result.outputs().size());
            assertEquals(Values.of("answer", 42), result.result());
        } finally {
            hold.countDown();
        }
    }

    @Test
    void defaultSlotsCanBeSelectedAndExplicitEmptyProjectionDiffersFromPassthrough()
            throws Exception {
        var parameters = new merak.core.base.ValueMap();
        parameters.setObject(5);
        var graph =
                ActorAgentGraph.builder()
                        .boundNode(
                                "node",
                                List.of(),
                                NodeBindings.builder()
                                        .input("value", required(ValueReference.parameter(null)))
                                        .output("value", required(ValueReference.localOutput(null)))
                                        .output(
                                                "result",
                                                required(ValueReference.localResult(null)))
                                        .build(),
                                () ->
                                        context -> {
                                            assertEquals(
                                                    5,
                                                    context.boundInputs()
                                                            .require("value", Integer.class));
                                            context.setOutputInteger(7);
                                            context.setResultInteger(9);
                                        })
                        .output("value", required(ValueReference.output("node", "value")))
                        .output("result", required(ValueReference.result("node", null)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(
                                    MerakJob.of("defaults", graph)
                                            .withParameters(Values.from(parameters)))
                            .await();
            assertEquals(Values.copyOf(Map.of("value", 7, "result", 9)), result.result());
            assertNull(result.result().defaultValue());
            var empty =
                    ActorAgentGraph.builder()
                            .boundNode(
                                    "node",
                                    List.of(),
                                    NodeBindings.builder().projectOutput().build(),
                                    () ->
                                            context -> {
                                                context.setOutputInteger(7);
                                                context.setResultInteger(9);
                                            })
                            .build();
            var retained = engine.submit(MerakJob.of("empty_node_output", empty)).await();
            assertTrue(retained.outputs().get("node").asMap().isEmpty());
            assertNull(retained.outputs().get("node").defaultValue());
            assertEquals(9, retained.result().defaultValue());
            var emptyGraph =
                    ActorAgentGraph.builder()
                            .node("node", List.of(), () -> context -> context.setResultInteger(9))
                            .projectOutput()
                            .build();
            assertEquals(
                    Values.empty(),
                    engine.submit(MerakJob.of("empty_graph_result", emptyGraph)).await().result());
        }
    }
}
