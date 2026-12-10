package merak.graph;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Task;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

/** Reflection keeps the pre-implementation missing-capability evidence executable. */
class GraphDocumentContractTest {
    private static Class<?> documentType() throws Exception {
        return Class.forName("merak.graph.GraphDocument");
    }

    private static Object document(Values graph) throws Exception {
        return documentType().getMethod("of", Values.class).invoke(null, graph);
    }

    private static ActorAgentGraph compile(Object document, TaskRegistry registry)
            throws Exception {
        return (ActorAgentGraph)
                documentType().getMethod("compile", TaskRegistry.class).invoke(document, registry);
    }

    @Test
    void runtimeProducedDocumentCompilesAPreviouslyUndefinedTopologyAndRunsOnTheOriginalEngine()
            throws Exception {
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("constant", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    calls.incrementAndGet();
                                    return context ->
                                            context.setResult(
                                                    "answer",
                                                    config.require("value", Integer.class));
                                });
        try (var engine = MerakEngine.createAndStart()) {
            var produced =
                    engine.submit(
                                    MerakJob.of(
                                                    "plan",
                                                    ActorAgentGraph.builder()
                                                            .node(
                                                                    "planner",
                                                                    List.of(),
                                                                    () ->
                                                                            context -> {
                                                                                int n =
                                                                                        context.parameters()
                                                                                                .require(
                                                                                                        "count",
                                                                                                        Integer
                                                                                                                .class);
                                                                                context.setResult(
                                                                                        "document",
                                                                                        Values
                                                                                                .copyOf(
                                                                                                        Map
                                                                                                                .of(
                                                                                                                        "schemaVersion",
                                                                                                                        1,
                                                                                                                        "nodes",
                                                                                                                        java
                                                                                                                                .util
                                                                                                                                .stream
                                                                                                                                .IntStream
                                                                                                                                .range(
                                                                                                                                        0,
                                                                                                                                        n)
                                                                                                                                .mapToObj(
                                                                                                                                        i ->
                                                                                                                                                Map
                                                                                                                                                        .of(
                                                                                                                                                                "id",
                                                                                                                                                                "n"
                                                                                                                                                                        + i,
                                                                                                                                                                "tasks",
                                                                                                                                                                List
                                                                                                                                                                        .of(
                                                                                                                                                                                Map
                                                                                                                                                                                        .of(
                                                                                                                                                                                                "type",
                                                                                                                                                                                                "constant",
                                                                                                                                                                                                "version",
                                                                                                                                                                                                "1",
                                                                                                                                                                                                "config",
                                                                                                                                                                                                Map
                                                                                                                                                                                                        .of(
                                                                                                                                                                                                                "value",
                                                                                                                                                                                                                i)))))
                                                                                                                                .toList())));
                                                                            })
                                                            .build())
                                            .withParameters(Values.of("count", 3)))
                            .await();
            assertTrue(produced.isSucceed());
            var generated = document(produced.result().require("document", Values.class));
            var graph = compile(generated, registry);
            assertEquals(0, calls.get(), "Document compilation must not invoke business factories");
            assertEquals(List.of("n0", "n1", "n2"), graph.nodes().keySet().stream().toList());
            var executed = engine.submit(MerakJob.of("generated", graph)).await();
            assertTrue(executed.isSucceed());
            assertEquals(2, executed.result().get("answer", Integer.class).get());
            assertEquals(3, calls.get());
        }
    }

    @Test
    void executableDocumentRetainsConfigurationTypesAcrossItsValueEnvelope() throws Exception {
        var config =
                Map.<String, Object>of("smallLong", 2L, "smallInteger", 2, "negativeZero", -0.0d);
        var graph =
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "task",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "typed", "version", "1",
                                                                "config", config))))));
        var original = document(graph);
        var envelope = (Values) documentType().getMethod("toValues").invoke(original);
        var restored = documentType().getMethod("fromValues", Values.class).invoke(null, envelope);
        assertEquals(
                documentType().getMethod("contentHash").invoke(original),
                documentType().getMethod("contentHash").invoke(restored));
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("typed", "1"),
                                ignored -> (Task) context -> {});
        var binding =
                (TaskBinding) compile(restored, registry).nodes().get("task").pipeline().get(0);
        assertInstanceOf(Long.class, binding.configuration().get("smallLong").orElseThrow());
        assertInstanceOf(Integer.class, binding.configuration().get("smallInteger").orElseThrow());
        assertEquals(
                Double.doubleToRawLongBits(-0.0d),
                Double.doubleToRawLongBits(
                        binding.configuration().require("negativeZero", Double.class)));
    }

    @Test
    void documentAndOriginalJsonEntryShareTheSameTopologyAndBindingContracts() throws Exception {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("unit", "1"),
                                ignored -> (Task) context -> {});
        var graph =
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "unit",
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "unit", "version", "1",
                                                                "config", Map.of()))))));
        var parsed =
                new JsonGraphParser(registry)
                        .parse(
                                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"unit\",\"tasks\":[{\"type\":\"unit\",\"version\":\"1\",\"config\":{}}]}]}");
        assertEquals(parsed.plan(), compile(document(graph), registry).plan());
    }
}
