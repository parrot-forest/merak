package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** 独立JAR以同一引擎执行显式carry循环，支持代码和严格JSON固定模板。 */
public final class LoopExample {
    private LoopExample() {}

    public static int run(boolean json) throws Exception {
        return run(9, json);
    }

    public static int run(int count, boolean json) throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("step", "1"),
                                config ->
                                        (AsyncTask)
                                                context -> {
                                                    int n =
                                                            context.parameters()
                                                                            .require(
                                                                                    "n",
                                                                                    Integer.class)
                                                                    + 1;
                                                    if (context.attemptIdentity().node().iteration()
                                                            != n)
                                                        throw new IllegalStateException(
                                                                "Wrong iteration identity");
                                                    var state = Values.of("n", n);
                                                    var step =
                                                            n == count
                                                                    ? LoopStep.finish(
                                                                            state,
                                                                            Values.of("answer", 42))
                                                                    : LoopStep.next(state);
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.result(step.toValues()));
                                                })
                        .registerVersion(
                                TaskDescriptor.inMemory("start", "1"),
                                config ->
                                        context ->
                                                context.requestLoop(
                                                        count == 0
                                                                ? LoopRequest.finished(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        Values.of("answer", 42))
                                                                : new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("n", 0),
                                                                        java.util.Optional
                                                                                .empty())))
                        .registerVersion(
                                TaskDescriptor.inMemory("answer", "1"),
                                config ->
                                        context -> {
                                            var result = LoopResult.from(context.input("loop"));
                                            if (result.iterations() != count
                                                    || result.history().size() != Math.min(2, count)
                                                    || result.droppedHistory()
                                                            != Math.max(0, count - 2))
                                                throw new IllegalStateException(
                                                        "Wrong loop history");
                                            context.setResult(
                                                    "answer",
                                                    result.output()
                                                            .require("answer", Integer.class));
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
                                        tasks.bind(
                                                new merak.graph.TaskReference("step", "1"),
                                                Values.empty()))
                                .build(),
                        null);
        ActorAgentGraph graph;
        if (json) {
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var root =
                    mapper.readTree(
                            "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"loop\",\"tasks\":[{\"type\":\"start\",\"version\":\"1\"}],\"loops\":{\"rounds\":{\"limits\":{\"maxIterations\":9,\"maxHistoryEntries\":2}}}},{\"id\":\"answer\",\"dependsOn\":[\"loop\"],\"tasks\":[{\"type\":\"answer\",\"version\":\"1\"}]}]}");
            ((com.fasterxml.jackson.databind.node.ObjectNode) root.at("/nodes/0/loops/rounds"))
                    .set("graphRef", mapper.valueToTree(body.reference()));
            graph =
                    new JsonGraphParser(tasks, JsonGraphParser.Limits.defaults(), graphs)
                            .parse(root.toString());
        } else
            graph =
                    ActorAgentGraph.builder()
                            .loopNode(
                                    "loop",
                                    List.of(),
                                    new LoopDefinition(
                                            "rounds",
                                            body.graph(),
                                            new LoopLimits(
                                                    9, 100, 4, 1048576, 2, 1048576, 1048576)),
                                    tasks.bind(
                                            new merak.graph.TaskReference("start", "1"),
                                            Values.empty()))
                            .node(
                                    "answer",
                                    List.of("loop"),
                                    tasks.bind(
                                            new merak.graph.TaskReference("answer", "1"),
                                            Values.empty()))
                            .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("loop_consumer", graph));
            var result = handle.await();
            if (!result.isSucceed()) throw new IllegalStateException("Loop failed", result.cause());
            if (handle.nodeSnapshots().size() != count + 2
                    || handle.loopSnapshots().values().iterator().next().phase()
                            != LoopSnapshot.Phase.COMPLETED)
                throw new IllegalStateException("Wrong loop snapshots");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
