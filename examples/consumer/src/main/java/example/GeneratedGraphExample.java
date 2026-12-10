package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import java.util.ArrayList;
import java.util.List;

/** 根据本次参数生成完整图，经同一编译器和运行时执行。 */
public final class GeneratedGraphExample {
    private GeneratedGraphExample() {}

    public static int run() throws InterruptedException {
        var job =
                MerakJob.generated(
                                "generated_sum",
                                parameters -> {
                                    int count = parameters.require("count", Integer.class);
                                    var graph = ActorAgentGraph.builder();
                                    var inputs = new ArrayList<String>();
                                    for (int i = 0; i < count; i++) {
                                        int value = i + 1;
                                        String id = "item." + i;
                                        inputs.add(id);
                                        graph.node(
                                                id,
                                                List.of(),
                                                () -> context -> context.setOutput("value", value));
                                    }
                                    graph.node(
                                            "sum",
                                            inputs,
                                            () ->
                                                    context ->
                                                            context.setResult(
                                                                    "sum",
                                                                    context
                                                                            .inputs()
                                                                            .values()
                                                                            .stream()
                                                                            .mapToInt(
                                                                                    values ->
                                                                                            values
                                                                                                    .require(
                                                                                                            "value",
                                                                                                            Integer
                                                                                                                    .class))
                                                                            .sum()));
                                    return graph.build();
                                })
                        .withParameters(Values.of("count", 9));
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .queueCapacity(32)
                                .maxActiveJobs(4)
                                .build()
                                .toBuilder()
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(job);
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Generated graph failed", result.cause());
            var plan = handle.plan().orElseThrow();
            if (plan.nodes().size() != 10
                    || plan.edgeCount() != 9
                    || plan.roots().size() != 9
                    || !plan.sinks().equals(List.of("sum")))
                throw new IllegalStateException("Unexpected compiled plan");
            if (!plan.toJson().contains("\"formatVersion\":17"))
                throw new IllegalStateException("Missing plan format");
            var resources = engine.resourceStatistics();
            if (resources.admittedNodes() != 0
                    || resources.reservedNodeCells() != 0
                    || resources.reservedRunCells() != 0)
                throw new IllegalStateException(
                        "Resources were not released before result delivery");
            return result.result().require("sum", Integer.class);
        }
    }
}
