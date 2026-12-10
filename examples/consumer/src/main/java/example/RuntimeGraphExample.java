package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.util.*;

/** Runtime data determines a new topology; only task capabilities are pre-registered. */
public final class RuntimeGraphExample {
    private RuntimeGraphExample() {}

    public static int run(int count) throws Exception {
        if (count < 1 || count > 20)
            throw new IllegalArgumentException("Example count must be between 1 and 20");
        var constant = new TaskReference("example.constant", "1");
        var sum = new TaskReference("example.sum", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        constant,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration ->
                                        context ->
                                                context.setOutput(
                                                        "value",
                                                        configuration.require(
                                                                "value", Integer.class)))
                        .registerVersion(
                                new TaskDescriptor(
                                        sum,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                configuration ->
                                        context -> {
                                            int total = 0;
                                            for (var name :
                                                    context.parameters()
                                                            .require("sources", List.class))
                                                total +=
                                                        context.input((String) name)
                                                                .require("value", Integer.class);
                                            context.setResult("answer", total);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(constant)
                        .allowTask(sum)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            int requested =
                                                    context.parameters()
                                                            .require("count", Integer.class);
                                            var rows = new ArrayList<Map<String, Object>>();
                                            var names = new ArrayList<String>();
                                            for (int index = 1; index <= requested; index++) {
                                                String name = "item." + index;
                                                names.add(name);
                                                rows.add(
                                                        Map.of(
                                                                "id",
                                                                name,
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                constant.type(),
                                                                                "version",
                                                                                constant.version(),
                                                                                "config",
                                                                                Map.of(
                                                                                        "value",
                                                                                        index)))));
                                            }
                                            rows.add(
                                                    Map.of(
                                                            "id",
                                                            "total",
                                                            "dependsOn",
                                                            names,
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type",
                                                                            sum.type(),
                                                                            "version",
                                                                            sum.version()))));
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.subgraph(
                                                            "sum.plan",
                                                            GraphDocument.of(
                                                                    Values.copyOf(
                                                                            Map.of(
                                                                                    "schemaVersion",
                                                                                    1,
                                                                                    "nodes",
                                                                                    rows))),
                                                            Values.of("sources", names)));
                                        })
                        .node(
                                "result",
                                List.of("planner"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        GraphEvolutionResult.from(
                                                                        context.input("planner"))
                                                                .result()
                                                                .require("answer", Integer.class)))
                        .build();
        var configuration =
                MerakConfigurator.builder()
                        .workerThreads(1)
                        .queueCapacity(32)
                        .maxMaterializedNodes(1)
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            var result =
                    engine.submit(
                                    MerakJob.of("runtime.graph", graph)
                                            .withParameters(Values.of("count", count)))
                            .await();
            if (!result.isSucceed())
                throw new IllegalStateException("Generated graph failed", result.cause());
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(args.length == 0 ? 9 : Integer.parseInt(args[0])));
    }
}
