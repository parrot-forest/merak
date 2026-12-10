package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.MerakJob;
import merak.api.Task;
import merak.api.Values;
import merak.graph.JsonGraphParser;
import merak.graph.TaskRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class JsonGraphParserTest {
    @Test
    void graphDocumentsRequireOneExplicitSchemaBeforeTaskResolution() {
        var parser = new JsonGraphParser(new TaskRegistry());
        var graph = new java.util.LinkedHashMap<String, Object>();
        graph.put(
                "nodes",
                java.util.List.of(
                        java.util.Map.of(
                                "id",
                                "work",
                                "tasks",
                                java.util.List.of(java.util.Map.of("type", "not-registered")))));
        assertEquals(
                "/schemaVersion",
                assertThrows(
                                GraphDefinitionException.class,
                                () -> parser.parseDocument(Values.copyOf(graph)))
                        .pointer());
        for (Object version : java.util.List.of(0, 2, "1", 1.0)) {
            graph.put("schemaVersion", version);
            assertEquals(
                    "/schemaVersion",
                    assertThrows(
                                    GraphDefinitionException.class,
                                    () -> parser.parseDocument(Values.copyOf(graph)))
                            .pointer());
        }
        graph.put("schemaVersion", 1);
        assertNotEquals(
                "/schemaVersion",
                assertThrows(
                                GraphDefinitionException.class,
                                () -> parser.parseDocument(Values.copyOf(graph)))
                        .pointer());
    }

    private TaskRegistry registry() {
        return new TaskRegistry()
                .registerVersion(
                        merak.graph.TaskDescriptor.inMemory("constant", "1"),
                        config ->
                                context ->
                                        context.setOutput(
                                                "value", config.require("value", Integer.class)))
                .registerVersion(
                        merak.graph.TaskDescriptor.inMemory("sum", "1"),
                        config ->
                                context ->
                                        context.setResult(
                                                "sum",
                                                context.inputs().values().stream()
                                                        .mapToInt(
                                                                values ->
                                                                        values.require(
                                                                                "value",
                                                                                Integer.class))
                                                        .sum()));
    }

    @Test
    void executesConfiguredPipelineAndJoin() throws Exception {
        var graph =
                new JsonGraphParser(registry())
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[
                  {"id":"left","tasks":[{"type":"constant","version":"1","config":{"value":12}}]},
                  {"id":"right","dependsOn":[],"tasks":[{"type":"constant","version":"1","config":{"value":30}}]},
                  {"id":"join","dependsOn":["left","right"],"tasks":[{"type":"sum","version":"1"}]}
                ]}
                """);
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            var result = engine.submit(MerakJob.of("json", graph)).await();
            assertTrue(result.isSucceed());
            assertEquals(42, result.result().require("sum", Integer.class));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "{",
                "null",
                "[]",
                "{}",
                "{\"schemaVersion\":1,\"nodes\":null}",
                "{\"schemaVersion\":1,\"nodes\":{}}",
                "{\"schemaVersion\":1,\"nodes\":[]}",
                "{\"schemaVersion\":1,\"nodes\":[],\"extra\":1}",
                "{\"schemaVersion\":1,\"nodes\":[],\"nodes\":[]}",
                "{\"schemaVersion\":1,\"nodes\":[]} {}",
                "{\"schemaVersion\":1,\"nodes\":[null]}",
                "{\"schemaVersion\":1,\"nodes\":[{}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":7}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\" \"}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[null]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"unknown\"}]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"version\":\"1\",\"config\":[]}]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"version\":\"1\",\"config\":null}]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"version\":\"1\",\"extra\":1}]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"version\":\"1\"}],\"extra\":1}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"dependsOn\":7,\"tasks\":[{\"type\":\"sum\",\"version\":\"1\"}]}]}",
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"dependsOn\":[7],\"tasks\":[{\"type\":\"sum\",\"version\":\"1\"}]}]}"
            })
    void rejectsMalformedOrUnsupportedDocuments(String json) {
        assertThrows(
                IllegalArgumentException.class, () -> new JsonGraphParser(registry()).parse(json));
    }

    @Test
    void registryRejectsDuplicateUnknownAndNullFactories() {
        TaskRegistry registry = registry();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.registerVersion(
                                merak.graph.TaskDescriptor.inMemory("sum", "1"),
                                config -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.registerVersion(
                                merak.graph.TaskDescriptor.inMemory(" ", "1"),
                                config -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.registerVersion(
                                merak.graph.TaskDescriptor.inMemory(null, "1"),
                                config -> context -> {}));
        assertThrows(
                NullPointerException.class,
                () ->
                        registry.registerVersion(
                                merak.graph.TaskDescriptor.inMemory("new", "1"), null));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.bind(new merak.graph.TaskReference("absent", "1"), Values.empty()));
        assertThrows(
                NullPointerException.class,
                () -> registry.bind(new merak.graph.TaskReference("sum", "1"), null));
        assertThrows(NullPointerException.class, () -> new JsonGraphParser(null));
        assertThrows(NullPointerException.class, () -> new JsonGraphParser(registry).parse(null));
        registry.registerVersion(
                merak.graph.TaskDescriptor.inMemory("nullTask", "1"), config -> null);
        assertThrows(
                NullPointerException.class,
                () ->
                        registry.bind(
                                        new merak.graph.TaskReference("nullTask", "1"),
                                        Values.empty())
                                .get());
    }

    @Test
    void registriesAreIsolatedAndFactoriesAreNotInvokedUntilExecution() {
        AtomicInteger created = new AtomicInteger();
        TaskRegistry first =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("task", "1"),
                                config -> {
                                    created.incrementAndGet();
                                    return context -> {};
                                });
        Supplier<Task> resolved =
                first.bind(new merak.graph.TaskReference("task", "1"), Values.empty());
        assertEquals(0, created.get());
        assertNotSame(resolved.get(), null);
        assertEquals(1, created.get());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskRegistry()
                                .bind(new merak.graph.TaskReference("task", "1"), Values.empty()));
    }

    @Test
    void nestedJsonConfigurationIsImmutableAndNullValuesAreRejected() throws Exception {
        TaskRegistry registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("inspect", "1"),
                                config ->
                                        context -> {
                                            Map<?, ?> nested = config.require("nested", Map.class);
                                            java.util.List<?> list =
                                                    config.require("list", java.util.List.class);
                                            assertThrows(
                                                    UnsupportedOperationException.class,
                                                    nested::clear);
                                            assertThrows(
                                                    UnsupportedOperationException.class,
                                                    list::clear);
                                            assertEquals("text", nested.get("key"));
                                            context.setResult("checked", true);
                                        });
        var parser = new JsonGraphParser(registry);
        var graph =
                parser.parse(
                        """
                {"schemaVersion":1,"nodes":[{"id":"x","tasks":[{"type":"inspect","version":"1","config":{"nested":{"key":"text"},"list":[1,2]}}]}]}
                """);
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            assertTrue(
                    engine.submit(MerakJob.of("nested", graph))
                            .await()
                            .result()
                            .require("checked", Boolean.class));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser.parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"x","tasks":[{"type":"inspect","version":"1","config":{"x":null}}]}]}
                """));
    }
}
