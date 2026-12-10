package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class JsonParserLimitsTest {
    private static final String ONE =
            "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}";

    private JsonGraphParser parser(JsonGraphParser.Limits limits) {
        return new JsonGraphParser(
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                config -> context -> {}),
                limits);
    }

    private String configured(String object) {
        return "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\",\"config\":"
                + object
                + "}]}]}";
    }

    @Test
    void nodeEdgeAndPipelineBudgetsCanBeCustomized() {
        var defaults = JsonGraphParser.Limits.defaults();
        assertEquals(
                1,
                parser(defaults.toBuilder().maxNodes(1).maxEdges(0).build())
                        .parse(ONE)
                        .nodes()
                        .size());
        String two =
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"a\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]},{\"id\":\"b\",\"dependsOn\":[\"a\"],\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}";
        assertThrows(
                IllegalArgumentException.class,
                () -> parser(defaults.toBuilder().maxNodes(1).build()).parse(two));
        var edges =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> parser(defaults.toBuilder().maxEdges(0).build()).parse(two));
        assertTrue(edges.getMessage().startsWith("/nodes/1/dependsOn"));
        String pipeline =
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"},{\"type\":\"noop\",\"version\":\"1\"}]}]}";
        assertThrows(
                IllegalArgumentException.class,
                () -> parser(defaults.toBuilder().maxTasksPerNode(1).build()).parse(pipeline));
        assertThrows(
                IllegalArgumentException.class,
                () -> parser(defaults.toBuilder().maxTasks(1).build()).parse(pipeline));
    }

    @Test
    void byteBudgetCountsUtf8AndTokenBudgetsAreEnforced() {
        var defaults = JsonGraphParser.Limits.defaults();
        String unicode = configured("{\"text\":\"" + "文".repeat(20) + "\"}");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser(defaults.toBuilder().maxDocumentBytes(unicode.length() + 1).build())
                                .parse(unicode));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser(defaults.toBuilder().maxStringLength(8).build())
                                .parse(configured("{\"text\":\"123456789\"}")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser(defaults.toBuilder().maxNumberLength(2).build())
                                .parse(configured("{\"n\":123}")));
        assertThrows(
                IllegalArgumentException.class,
                () -> parser(defaults.toBuilder().maxDepth(3).build()).parse(ONE));
        var id =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                parser(defaults.toBuilder().maxIdentifierLength(1).build())
                                        .parse(ONE.replace("\"x\"", "\"xx\"")));
        assertTrue(id.getMessage().startsWith("/nodes/0/id"));
    }

    @Test
    void integerWidthsFiniteDoublesAndNegativeZeroKeepTheirTypes() {
        var captured = new AtomicReference<Values>();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                config -> {
                                    captured.set(config);
                                    return context -> {};
                                });
        var graph =
                new JsonGraphParser(registry)
                        .parse(
                                configured(
                                        "{\"i\":1,\"l\":2147483648,\"big\":9223372036854775808,\"d\":1.25,\"negativeZero\":-0.0}"));
        assertNull(captured.get());
        graph.nodes().get("x").pipeline().get(0).get();
        var values = captured.get();
        assertEquals(1, values.require("i", Integer.class));
        assertEquals(2147483648L, values.require("l", Long.class));
        assertEquals(
                new java.math.BigInteger("9223372036854775808"),
                values.require("big", java.math.BigInteger.class));
        assertEquals(1.25, values.require("d", Double.class));
        assertEquals(
                Double.doubleToRawLongBits(-0.0),
                Double.doubleToRawLongBits(values.require("negativeZero", Double.class)));
    }

    @Test
    void jsonPointersEscapePropertiesAndFindMissingDependencies() {
        var parser = parser(JsonGraphParser.Limits.defaults());
        var escaped =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> parser.parse(configured("{\"a/b~c\":null}")));
        assertTrue(escaped.getMessage().startsWith("/nodes/0/tasks/0/config/a~1b~0c:"));
        var missing =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                parser.parse(
                                        ONE.replace(
                                                "\"tasks\"",
                                                "\"dependsOn\":[\"missing\"],\"tasks\"")));
        assertTrue(missing.getMessage().startsWith("/nodes/0/dependsOn/0:"));
        var unknown =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> parser.parse(ONE.replace("noop", "absent")));
        assertTrue(unknown.getMessage().startsWith("/nodes/0/tasks/0/type:"));
    }

    @Test
    void invalidLimitsCannotBeConstructed() {
        var limits = JsonGraphParser.Limits.defaults();
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxDocumentBytes(0).build());
        assertThrows(IllegalArgumentException.class, () -> limits.toBuilder().maxNodes(0).build());
        assertThrows(IllegalArgumentException.class, () -> limits.toBuilder().maxEdges(-1).build());
        assertThrows(IllegalArgumentException.class, () -> limits.toBuilder().maxTasks(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxTasksPerNode(0).build());
        assertThrows(IllegalArgumentException.class, () -> limits.toBuilder().maxDepth(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxStringLength(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxNumberLength(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> limits.toBuilder().maxIdentifierLength(0).build());
    }
}
