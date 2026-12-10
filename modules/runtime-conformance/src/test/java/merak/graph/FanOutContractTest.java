package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class FanOutContractTest {
    private static TaskDescriptor descriptor(String type) {
        return new TaskDescriptor(
                new TaskReference(type, "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static FanOutDefinition definition(ActorAgentGraph child, int concurrency) {
        return new FanOutDefinition(
                "items",
                child,
                new FanOutLimits(10, 20, 3, concurrency, 10000, 10000),
                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
    }

    @Test
    void templateConfigurationAndLimitsParticipateInParentHashWithoutInvokingFactories() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("value"),
                                config -> {
                                    throw new AssertionError("factory invoked during compilation");
                                });
        var first =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("value", "1"),
                                        Values.of("n", 1)))
                        .build();
        var second =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("value", "1"),
                                        Values.of("n", 2)))
                        .build();
        var hashes = new HashSet<String>();
        for (var child : List.of(first, second))
            for (int concurrency : List.of(1, 2)) {
                var graph =
                        ActorAgentGraph.builder()
                                .fanOutNode(
                                        "parent",
                                        List.of(),
                                        definition(child, concurrency),
                                        tasks.bind(
                                                new merak.graph.TaskReference("value", "1"),
                                                Values.empty()))
                                .build();
                var plan = graph.plan();
                var expansion = plan.nodes().get("parent").fanOuts().get("items");
                assertTrue(expansion.publishable());
                assertTrue(expansion.replaySafe());
                assertEquals(concurrency, expansion.limits().maxConcurrency());
                hashes.add(
                        PublishedGraph.prepare("parent", "1", "handlers", graph)
                                .reference()
                                .definitionHash());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> graph.nodes().get("parent").fanOuts().clear());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> plan.nodes().get("parent").fanOuts().clear());
            }
        assertEquals(4, hashes.size());
    }

    @Test
    void parentPublicationAndRetriesRejectUndeclaredChildEffects() {
        var tasks = new TaskRegistry().registerVersion(descriptor("pure"), config -> context -> {});
        var child = ActorAgentGraph.builder().node("raw", List.of(), () -> context -> {}).build();
        var graph =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "parent",
                                List.of(),
                                definition(child, 1),
                                tasks.bind(
                                        new merak.graph.TaskReference("pure", "1"), Values.empty()))
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () -> PublishedGraph.prepare("parent", "1", "handlers", graph));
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
                                .expandingNode(
                                        "parent",
                                        List.of(),
                                        NodeBindings.none(),
                                        retry,
                                        NodeControls.defaults(),
                                        Map.of("items", definition(child, 1)),
                                        tasks.bind(
                                                new merak.graph.TaskReference("pure", "1"),
                                                Values.empty()))
                                .build());
    }

    @Test
    void strictJsonResolvesExactChildReferenceAndRejectsUnknownOrInvalidFieldsBeforeFactories()
            throws Exception {
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("value"),
                                config -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                });
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "child",
                        "1",
                        "handlers",
                        ActorAgentGraph.builder()
                                .node(
                                        "work",
                                        List.of(),
                                        tasks.bind(
                                                new merak.graph.TaskReference("value", "1"),
                                                Values.empty()))
                                .build(),
                        null);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var root =
                mapper.readTree(
                        "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"parent\",\"tasks\":[{\"type\":\"value\",\"version\":\"1\"}],\"fanOuts\":{\"items\":{}}}]}");
        var declaration =
                (com.fasterxml.jackson.databind.node.ObjectNode) root.at("/nodes/0/fanOuts/items");
        declaration.set("graphRef", mapper.valueToTree(published.reference()));
        declaration.put("failurePolicy", "COLLECT_ALL");
        declaration.putObject("limits").put("maxChildren", 10).put("maxConcurrency", 2);
        var parser = new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), graphs);
        var graph = parser.parse(root.toString());
        assertEquals(
                published.reference(),
                graph.plan().nodes().get("parent").fanOuts().get("items").reference());
        assertEquals(
                FanOutDefinition.FailurePolicy.COLLECT_ALL,
                graph.nodes().get("parent").fanOuts().get("items").failurePolicy());
        String valid = root.toString();
        for (String invalid :
                List.of(
                        valid.replace("\"COLLECT_ALL\"", "\"IGNORE\""),
                        valid.replace("\"maxChildren\":10", "\"maxChildren\":-1"),
                        valid.replace("\"maxChildren\":10", "\"maxChildren\":2147483648"),
                        valid.replace("\"maxConcurrency\":2", "\"maxConcurrency\":0"),
                        valid.replace("\"maxConcurrency\":2", "\"script\":2"),
                        valid.replace("\"fanOuts\"", "\"dynamicFactory\""),
                        valid.replace("\"failurePolicy\"", "\"className\""),
                        valid.replace("\"schemaVersion\":1,", ""),
                        valid.replace(published.reference().definitionHash(), "0".repeat(64)))) {
            assertThrows(IllegalArgumentException.class, () -> parser.parse(invalid), invalid);
        }
        assertThrows(IllegalArgumentException.class, () -> new JsonGraphParser(tasks).parse(valid));
        assertEquals(0, calls.get());
    }

    @Test
    void resultRoundTripFreezesValuesAndValidatesFailureCountAndOrder() {
        var result =
                new FanOutResult(
                        "items",
                        List.of(
                                new FanOutResult.Item(
                                        0,
                                        "a",
                                        NodeState.SUCCEEDED,
                                        Values.of("n", List.of(1, 2)),
                                        Values.empty(),
                                        Optional.empty()),
                                new FanOutResult.Item(
                                        1,
                                        "b",
                                        NodeState.FAILED,
                                        Values.empty(),
                                        Values.empty(),
                                        Optional.of("java.lang.IllegalStateException"))));
        var roundTrip = FanOutResult.from(result.toValues());
        assertEquals(1, roundTrip.failedChildren());
        assertEquals("b", roundTrip.items().get(1).key());
        assertEquals(List.of(1, 2), roundTrip.items().get(0).output().require("n", List.class));
        assertThrows(UnsupportedOperationException.class, () -> roundTrip.items().clear());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FanOutResult(
                                "items", List.of(result.items().get(1), result.items().get(0))));
        var malformed = new LinkedHashMap<String, Object>();
        ((Map<?, ?>) result.toValues().require("fanOut", Map.class))
                .forEach((key, value) -> malformed.put((String) key, value));
        malformed.put("failedChildren", 0);
        assertThrows(
                IllegalArgumentException.class,
                () -> FanOutResult.from(Values.of("fanOut", malformed)));
    }
}
