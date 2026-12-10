package example;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.JsonGraphParser;
import merak.graph.TaskRegistry;

/** 从独立JAR使用图参数schema、节点绑定和最终输出投影。 */
public final class GraphBindingsExample {
    private GraphBindingsExample() {}

    public static int run() throws InterruptedException {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("source", "1"),
                                config ->
                                        context -> {
                                            context.setOutput(
                                                    "raw",
                                                    context.boundInputs()
                                                            .require("seed", Integer.class));
                                            context.setResult("private", 99);
                                        })
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("double", "1"),
                                config ->
                                        context -> {
                                            context.setOutput(
                                                    "computed",
                                                    context.boundInputs()
                                                                    .require("value", Integer.class)
                                                            * 2);
                                        });
        var graph =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,
                 "inputSchema":{"type":"object","required":["seed"],"properties":{"seed":{"type":"integer"}}},
                 "nodes":[
                  {"id":"source","tasks":[{"type":"source","version":"1"}],
                   "inputBindings":{"seed":{"from":"parameter","key":"seed"}}},
                  {"id":"double","tasks":[{"type":"double","version":"1"}],
                   "inputBindings":{"value":{"from":"output","node":"source","key":"raw"}},
                   "outputMapping":{"answer":{"from":"localOutput","key":"computed"}},
                   "outputSchema":{"type":"object","required":["answer"],"properties":{"answer":{"type":"integer"}}}}
                 ],"outputMapping":{"answer":{"from":"output","node":"double","key":"answer"}}}
                """);
        try (var engine = MerakEngine.createAndStart()) {
            var handle =
                    engine.submit(
                            MerakJob.of("bindings", graph).withParameters(Values.of("seed", 21)));
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Bound graph failed", result.cause());
            var plan = handle.plan().orElseThrow();
            if (plan.schemaVersion() != 1
                    || !plan.nodes()
                            .get("double")
                            .dependencies()
                            .equals(java.util.List.of("source"))
                    || !plan.projectsOutput()
                    || !plan.toJson().contains("\"formatVersion\":17"))
                throw new IllegalStateException("Wrong binding plan");
            if (!result.result().equals(Values.of("answer", 42))
                    || result.outputs().get("double").get("computed").isPresent())
                throw new IllegalStateException("Output projection leaked unselected values");
            return result.result().require("answer", Integer.class);
        }
    }
}
