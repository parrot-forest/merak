package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class NodeControlsTest {
    private static TaskRegistry registry(AtomicInteger calls) {
        return new TaskRegistry()
                .registerVersion(
                        TaskDescriptor.inMemory("noop", "1"),
                        config -> {
                            calls.incrementAndGet();
                            return context -> {};
                        });
    }

    @Test
    void controlsAreCanonicalImmutableAndParticipateInThePublishedDefinitionHash() {
        var calls = new AtomicInteger();
        var registry = registry(calls);
        var task = registry.bind(new TaskReference("noop", "1"), Values.empty());
        var ports = new LinkedHashMap<String, String>();
        ports.put("yes", "left");
        ports.put("no", "right");
        var controls = NodeControls.branch(ports);
        ports.clear();
        assertEquals(Map.of("yes", "left", "no", "right"), controls.ports());
        assertThrows(UnsupportedOperationException.class, () -> controls.ports().clear());
        var graph =
                ActorAgentGraph.builder()
                        .controlledNode("root", List.of(), controls, task)
                        .node("left", List.of("root"), task)
                        .node("right", List.of("root"), task)
                        .controlledNode(
                                "join",
                                List.of("left", "right"),
                                NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                task)
                        .build();
        var json =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[
                {"id":"root","controls":{"ports":{"no":"right","yes":"left"}},"tasks":[{"type":"noop","version":"1"}]},
                {"id":"left","dependsOn":["root"],"tasks":[{"type":"noop","version":"1"}]},
                {"id":"right","dependsOn":["root"],"tasks":[{"type":"noop","version":"1"}]},
                {"id":"join","dependsOn":["left","right"],"controls":{"join":"ALL_TERMINAL"},"tasks":[{"type":"noop","version":"1"}]}]}
                """);
        assertEquals(graph.plan(), json.plan());
        assertEquals(
                graph.plan().definitionHash("handlers-1"),
                json.plan().definitionHash("handlers-1"));
        assertTrue(graph.plan().toJson().contains("\"formatVersion\":10"));
        assertEquals(0, calls.get());
        var changed =
                ActorAgentGraph.builder()
                        .controlledNode("root", List.of(), controls, task)
                        .node("left", List.of("root"), task)
                        .node("right", List.of("root"), task)
                        .controlledNode(
                                "join",
                                List.of("left", "right"),
                                NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                task)
                        .build();
        assertNotEquals(graph.plan(), changed.plan());
        assertNotEquals(
                graph.plan().definitionHash("handlers-1"),
                changed.plan().definitionHash("handlers-1"));
    }

    @Test
    void invalidPortsFailuresAndUnversionedControlsAreRejectedBeforeFactories() {
        var calls = new AtomicInteger();
        var parser = new JsonGraphParser(registry(calls));
        for (String controls :
                List.of(
                        "{\"join\":\"UNKNOWN\"}",
                        "{\"join\":1}",
                        "{\"script\":\"anything\"}",
                        "{\"ports\":[]}",
                        "{\"ports\":{\"x\":\"missing\"}}",
                        "{\"handledFailureInputs\":[\"missing\"]}",
                        "{\"handledFailureInputs\":[\"x\",\"x\"]}")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            parser.parse(
                                    "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"root\",\"controls\":"
                                            + controls
                                            + ",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}"));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        parser.parse(
                                "{\"nodes\":[{\"id\":\"root\",\"controls\":{},\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}]}]}"));
        assertThrows(
                IllegalArgumentException.class,
                () -> NodeControls.branch(Map.of("a", "target", "b", "target")));
        assertThrows(
                IllegalArgumentException.class,
                () -> NodeControls.branch(Map.of("with space", "target")));
        var task = registry(calls).bind(new TaskReference("noop", "1"), Values.empty());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .controlledNode(
                                        "root",
                                        List.of(),
                                        NodeControls.branch(Map.of("a", "a")),
                                        task)
                                .node("a", List.of("root"), task)
                                .node("b", List.of("root"), task)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> NodeControls.defaults().validateSelection(Set.of()));
        assertEquals(0, calls.get());
    }
}
