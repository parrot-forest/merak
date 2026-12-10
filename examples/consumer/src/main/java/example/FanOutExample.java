package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/** 独立JAR通过代码或严格JSON声明动态子图，共用一个worker和一个Actor许可。 */
public final class FanOutExample {
    private FanOutExample() {}

    public static int run(int count, boolean json) throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("child", "1"),
                                config ->
                                        context ->
                                                context.setResult(
                                                        "n",
                                                        context.parameters()
                                                                .require("n", Integer.class)))
                        .registerVersion(
                                TaskDescriptor.inMemory("expand", "1"),
                                config ->
                                        (AsyncTask)
                                                context -> {
                                                    var items = new ArrayList<FanOutItem>();
                                                    for (int i = 0; i < count; i++)
                                                        items.add(
                                                                new FanOutItem(
                                                                        "key-" + i,
                                                                        Values.of("n", i + 1)));
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.expanding(
                                                                    Values.empty(),
                                                                    Values.empty(),
                                                                    new FanOutRequest(
                                                                            "items", items)));
                                                })
                        .registerVersion(
                                TaskDescriptor.inMemory("sum", "1"),
                                config ->
                                        context -> {
                                            var expanded =
                                                    FanOutResult.from(context.input("expand"));
                                            if (expanded.items().size() != count
                                                    || expanded.failedChildren() != 0)
                                                throw new IllegalStateException(
                                                        "Invalid child results");
                                            context.setResult(
                                                    "answer",
                                                    expanded.items().stream()
                                                            .mapToInt(
                                                                    item ->
                                                                            item.result()
                                                                                    .require(
                                                                                            "n",
                                                                                            Integer
                                                                                                    .class))
                                                            .sum());
                                        });
        var graphs = new GraphRegistry();
        var child =
                graphs.publish(
                        "child",
                        "1",
                        "handlers",
                        ActorAgentGraph.builder()
                                .node(
                                        "work",
                                        List.of(),
                                        tasks.bind(
                                                new merak.graph.TaskReference("child", "1"),
                                                Values.empty()))
                                .build(),
                        null);
        ActorAgentGraph graph;
        if (json) {
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var root =
                    mapper.readTree(
                            "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"expand\",\"tasks\":[{\"type\":\"expand\",\"version\":\"1\"}],\"fanOuts\":{\"items\":{\"limits\":{\"maxConcurrency\":3}}}},{\"id\":\"sum\",\"dependsOn\":[\"expand\"],\"tasks\":[{\"type\":\"sum\",\"version\":\"1\"}]}]}");
            ((com.fasterxml.jackson.databind.node.ObjectNode) root.at("/nodes/0/fanOuts/items"))
                    .set("graphRef", mapper.valueToTree(child.reference()));
            graph =
                    new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), graphs)
                            .parse(root.toString());
        } else
            graph =
                    ActorAgentGraph.builder()
                            .fanOutNode(
                                    "expand",
                                    List.of(),
                                    new FanOutDefinition(
                                            "items",
                                            child.graph(),
                                            FanOutLimits.defaults(),
                                            FanOutDefinition.FailurePolicy.FAIL_FAST,
                                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                    tasks.bind(
                                            new merak.graph.TaskReference("expand", "1"),
                                            Values.empty()))
                            .node(
                                    "sum",
                                    List.of("expand"),
                                    tasks.bind(
                                            new merak.graph.TaskReference("sum", "1"),
                                            Values.empty()))
                            .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("fanout_consumer", graph));
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Fan-out failed", result.cause());
            if (handle.nodeSnapshots().size() != count + 2
                    || handle.nodeSnapshots().values().stream()
                            .anyMatch(node -> node.state() != NodeState.SUCCEEDED))
                throw new IllegalStateException("Invalid child snapshots");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
