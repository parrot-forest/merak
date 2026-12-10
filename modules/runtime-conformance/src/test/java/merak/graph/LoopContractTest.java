package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class LoopContractTest {
    private static TaskDescriptor pure() {
        return new TaskDescriptor(
                new TaskReference("pure", "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    @Test
    void loopMetadataChangesParentHashAndRecursivePublishRetryContractsApplyToBody() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config -> {
                                    throw new AssertionError("Compilation invoked factory");
                                });
        var hashes = new HashSet<String>();
        for (int n : List.of(1, 2))
            for (int iterations : List.of(3, 4)) {
                var body =
                        ActorAgentGraph.builder()
                                .node(
                                        "step",
                                        List.of(),
                                        tasks.bind(pure().reference(), Values.of("n", n)))
                                .build();
                var graph =
                        ActorAgentGraph.builder()
                                .loopNode(
                                        "loop",
                                        List.of(),
                                        new LoopDefinition(
                                                "rounds",
                                                body,
                                                new LoopLimits(
                                                        iterations, 10, 2, 10000, 2, 10000, 10000)),
                                        tasks.bind(pure().reference(), Values.empty()))
                                .build();
                var metadata = graph.plan().nodes().get("loop").loops().get("rounds");
                assertEquals(iterations, metadata.limits().maxIterations());
                assertTrue(metadata.publishable());
                assertTrue(metadata.replaySafe());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> graph.plan().nodes().get("loop").loops().clear());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> graph.nodes().get("loop").loops().clear());
                hashes.add(
                        PublishedGraph.prepare("loop", "1", "handlers", graph)
                                .reference()
                                .definitionHash());
            }
        assertEquals(4, hashes.size());
        var unsafe = ActorAgentGraph.builder().node("step", List.of(), () -> context -> {}).build();
        var definition = new LoopDefinition("rounds", unsafe, LoopLimits.defaults());
        var raw =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                definition,
                                tasks.bind(pure().reference(), Values.empty()))
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () -> PublishedGraph.prepare("loop", "1", "handlers", raw));
        var retry =
                new NodeExecutionPolicy(
                        Duration.ZERO,
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ZERO,
                                Set.of(RetryPolicy.FailureKind.FAILURE)),
                        null);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .dynamicNode(
                                        "loop",
                                        List.of(),
                                        NodeBindings.none(),
                                        retry,
                                        NodeControls.defaults(),
                                        Map.of(),
                                        Map.of("rounds", definition),
                                        tasks.bind(pure().reference(), Values.empty()))
                                .build());
    }

    @Test
    void strictJsonPinsExactBodyAndRejectsUnknownActionsOrUnlimitedBoundsBeforeFactories()
            throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(),
                                config -> {
                                    throw new AssertionError("Parsing invoked factory");
                                });
        var graphs = new GraphRegistry();
        var body =
                graphs.publish(
                        "body",
                        "1",
                        "handlers",
                        ActorAgentGraph.builder()
                                .node(
                                        "step",
                                        List.of(),
                                        tasks.bind(pure().reference(), Values.empty()))
                                .build(),
                        null);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var root =
                mapper.readTree(
                        "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"loop\",\"tasks\":[{\"type\":\"pure\",\"version\":\"1\"}],\"loops\":{\"rounds\":{\"limits\":{\"maxIterations\":3,\"maxHistoryEntries\":0}}}}]}");
        ((com.fasterxml.jackson.databind.node.ObjectNode) root.at("/nodes/0/loops/rounds"))
                .set("graphRef", mapper.valueToTree(body.reference()));
        var valid = root.toString();
        var parser = new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), graphs);
        var graph = parser.parse(valid);
        assertEquals(
                body.reference(),
                graph.plan().nodes().get("loop").loops().get("rounds").reference());
        assertEquals(
                0, graph.nodes().get("loop").loops().get("rounds").limits().maxHistoryEntries());
        for (String invalid :
                List.of(
                        valid.replace("\"maxIterations\":3", "\"maxIterations\":0"),
                        valid.replace("\"maxIterations\":3", "\"maxIterations\":2147483648"),
                        valid.replace("\"maxHistoryEntries\":0", "\"maxHistoryEntries\":-1"),
                        valid.replace("\"maxIterations\":3", "\"predicateClass\":3"),
                        valid.replace("\"limits\"", "\"callback\""),
                        valid.replace("\"schemaVersion\":1,", ""),
                        valid.replace(body.reference().definitionHash(), "0".repeat(64))))
            assertThrows(IllegalArgumentException.class, () -> parser.parse(invalid));
        assertThrows(IllegalArgumentException.class, () -> new JsonGraphParser(tasks).parse(valid));
        assertThrows(IllegalArgumentException.class, () -> new LoopLimits(0, 1, 1, 1, 0, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new LoopLimits(1, 1, 1, 1, -1, 1, 1));
    }
}
