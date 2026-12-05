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
    private TaskRegistry registry() {
        return new TaskRegistry()
                .register(
                        "constant",
                        config ->
                                context ->
                                        context.setOutput(
                                                "value", config.require("value", Integer.class)))
                .register(
                        "sum",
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
                {"nodes":[
                  {"id":"left","tasks":[{"type":"constant","config":{"value":12}}]},
                  {"id":"right","dependsOn":[],"tasks":[{"type":"constant","config":{"value":30}}]},
                  {"id":"join","dependsOn":["left","right"],"tasks":[{"type":"sum"}]}
                ]}
                """);
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            var result = engine.runJob(MerakJob.of("json", graph));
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
                "{\"nodes\":null}",
                "{\"nodes\":{}}",
                "{\"nodes\":[]}",
                "{\"nodes\":[],\"extra\":1}",
                "{\"nodes\":[],\"nodes\":[]}",
                "{\"nodes\":[]} {}",
                "{\"nodes\":[null]}",
                "{\"nodes\":[{}]}",
                "{\"nodes\":[{\"id\":7}]}",
                "{\"nodes\":[{\"id\":\" \"}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[null]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"unknown\"}]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"config\":[]}]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"config\":null}]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\",\"extra\":1}]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"sum\"}],\"extra\":1}]}",
                "{\"nodes\":[{\"id\":\"x\",\"dependsOn\":7,\"tasks\":[{\"type\":\"sum\"}]}]}",
                "{\"nodes\":[{\"id\":\"x\",\"dependsOn\":[7],\"tasks\":[{\"type\":\"sum\"}]}]}"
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
                () -> registry.register("sum", config -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.register(" ", config -> context -> {}));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.register(null, config -> context -> {}));
        assertThrows(NullPointerException.class, () -> registry.register("new", null));
        assertThrows(
                IllegalArgumentException.class, () -> registry.resolve("absent", Values.empty()));
        assertThrows(NullPointerException.class, () -> registry.resolve("sum", null));
        assertThrows(NullPointerException.class, () -> new JsonGraphParser(null));
        assertThrows(NullPointerException.class, () -> new JsonGraphParser(registry).parse(null));
        registry.register("nullTask", config -> null);
        assertThrows(
                NullPointerException.class,
                () -> registry.resolve("nullTask", Values.empty()).get());
    }

    @Test
    void registriesAreIsolatedAndFactoriesAreNotInvokedUntilExecution() {
        AtomicInteger created = new AtomicInteger();
        TaskRegistry first =
                new TaskRegistry()
                        .register(
                                "task",
                                config -> {
                                    created.incrementAndGet();
                                    return context -> {};
                                });
        Supplier<Task> resolved = first.resolve("task", Values.empty());
        assertEquals(0, created.get());
        assertNotSame(resolved.get(), null);
        assertEquals(1, created.get());
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskRegistry().resolve("task", Values.empty()));
    }

    @Test
    void nestedJsonConfigurationIsImmutableAndNullValuesAreRejected() throws Exception {
        TaskRegistry registry =
                new TaskRegistry()
                        .register(
                                "inspect",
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
                {"nodes":[{"id":"x","tasks":[{"type":"inspect","config":{"nested":{"key":"text"},"list":[1,2]}}]}]}
                """);
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            assertTrue(
                    engine.runJob(MerakJob.of("nested", graph))
                            .result()
                            .require("checked", Boolean.class));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser.parse(
                                """
                {"nodes":[{"id":"x","tasks":[{"type":"inspect","config":{"x":null}}]}]}
                """));
    }
}
