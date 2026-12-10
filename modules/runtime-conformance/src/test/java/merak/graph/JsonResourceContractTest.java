package merak.graph;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class JsonResourceContractTest {
    private final ObjectMapper json = new ObjectMapper();
    private final AtomicInteger factories = new AtomicInteger();

    private JsonGraphParser parser() {
        return new JsonGraphParser(
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                config -> {
                                    factories.incrementAndGet();
                                    return context -> {};
                                }));
    }

    private String document(Object config) throws Exception {
        return json.writeValueAsString(
                Map.of(
                        "nodes",
                        List.of(
                                Map.of(
                                        "id",
                                        "x",
                                        "tasks",
                                        List.of(
                                                Map.of(
                                                        "type", "noop", "version", "1", "config",
                                                        config))))));
    }

    @Test
    void oversizedUtf8DocumentIsRejectedWithoutCallingFactories() throws Exception {
        assertThrows(
                IllegalArgumentException.class,
                () -> parser().parse(document(Map.of("value", "x".repeat(1_048_577)))));
        assertEquals(0, factories.get());
    }

    @Test
    void deeplyNestedConfigurationIsRejectedBeforeRecursiveFreeze() throws Exception {
        Object value = "leaf";
        for (int depth = 0; depth < 128; depth++) value = Map.of("child", value);
        String document = document(Map.of("deep", value));
        assertThrows(IllegalArgumentException.class, () -> parser().parse(document));
        assertEquals(0, factories.get());
    }

    @Test
    void defaultNodeLimitIsEnforced() throws Exception {
        var root = json.createObjectNode();
        var nodes = root.putArray("nodes");
        for (int index = 0; index < 10_001; index++)
            nodes.addObject()
                    .put("id", "n" + index)
                    .putArray("tasks")
                    .addObject()
                    .put("type", "noop")
                    .put("version", "1");
        assertThrows(IllegalArgumentException.class, () -> parser().parse(root.toString()));
        assertEquals(0, factories.get());
    }

    @Test
    void defaultEdgeLimitIsEnforced() {
        var root = json.createObjectNode();
        var nodes = root.putArray("nodes");
        for (int index = 0; index < 451; index++) {
            var node = nodes.addObject().put("id", "n" + index);
            node.putArray("tasks").addObject().put("type", "noop").put("version", "1");
            var dependencies = node.putArray("dependsOn");
            for (int previous = 0; previous < index; previous++) dependencies.add("n" + previous);
        }
        assertTrue(root.toString().length() < 1_048_576);
        assertThrows(IllegalArgumentException.class, () -> parser().parse(root.toString()));
        assertEquals(0, factories.get());
    }

    @Test
    void floatingOverflowAndUnderflowAreNotSilentlyAccepted() {
        for (String number : List.of("1e10000", "1e-10000")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            parser().parse(
                                            "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\",\"config\":{\"number\":"
                                                    + number
                                                    + "}}]}]}"));
        }
    }

    @Test
    void configurationErrorsCarryJsonPointer() {
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                parser().parse(
                                                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\",\"config\":{\"value\":null}}]}]}"));
        assertTrue(failure.getMessage().contains("/nodes/0/tasks/0/config/value"));
    }

    @Test
    void syntaxErrorDoesNotEchoInputPayloadInCauseChain() {
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> parser().parse("{\"schemaVersion\":1,\"nodes\":DO_NOT_ECHO_THIS}"));
        var text = new java.io.StringWriter();
        failure.printStackTrace(new java.io.PrintWriter(text));
        assertFalse(text.toString().contains("DO_NOT_ECHO_THIS"));
    }

    @Test
    void defaultPipelineAndIdentifierLimitsAreEnforced() {
        var root = json.createObjectNode();
        var node = root.putArray("nodes").addObject().put("id", "x");
        var tasks = node.putArray("tasks");
        for (int index = 0; index < 129; index++)
            tasks.addObject().put("type", "noop").put("version", "1");
        assertThrows(IllegalArgumentException.class, () -> parser().parse(root.toString()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser().parse(
                                        "{\"schemaVersion\":1,\"nodes\":[{\"id\":\""
                                                + "x".repeat(257)
                                                + "\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}"));
    }

    @Test
    void defaultStringAndNumberTokenLimitsAreEnforced() throws Exception {
        assertThrows(
                IllegalArgumentException.class,
                () -> parser().parse(document(Map.of("text", "x".repeat(65_537)))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser().parse(
                                        "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\",\"config\":{\"n\":"
                                                + "1".repeat(129)
                                                + "}}]}]}"));
    }

    @Test
    void diagnosticPathsAreBoundedAndCyclesHaveAnObjectLocation() {
        var root = json.createObjectNode();
        var node = root.putArray("nodes").addObject().put("id", "x");
        var cursor =
                node.putArray("tasks")
                        .addObject()
                        .put("type", "noop")
                        .put("version", "1")
                        .putObject("config");
        for (int index = 0; index < 50; index++)
            cursor = cursor.putObject("long_property_" + index + "_".repeat(20));
        cursor.putNull("value");
        var bounded =
                assertThrows(IllegalArgumentException.class, () -> parser().parse(root.toString()));
        assertTrue(bounded.getMessage().length() < 600);
        var cycle =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                parser().parse(
                                                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"x\",\"dependsOn\":[\"x\"],\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}"));
        assertTrue(cycle.getMessage().startsWith("/nodes:"));
    }
}
