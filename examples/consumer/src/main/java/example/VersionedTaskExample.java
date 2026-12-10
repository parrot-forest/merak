package example;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.graph.ConfigurationSchema;
import merak.graph.GraphPlan;
import merak.graph.JsonGraphParser;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.graph.TaskRegistry;

/** 从公开JAR解析确切任务版本并验证配置合同。 */
public final class VersionedTaskExample {
    private VersionedTaskExample() {}

    public static int run() throws InterruptedException {
        var schema =
                ConfigurationSchema.of(
                        """
                {"type":"object","required":["value"],"additionalProperties":false,
                 "properties":{"value":{"type":"integer","minimum":1}}}
                """);
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("double", "2"),
                        schema,
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        config.require("value", Integer.class)
                                                                * 2));
        var graph =
                new JsonGraphParser(registry.snapshot())
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"answer","tasks":[{"type":"double","version":"2","config":{"value":21}}]}]}
                """);
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("versioned", graph));
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Versioned graph failed", result.cause());
            var binding = handle.plan().orElseThrow().nodes().get("answer").taskBindings().get(0);
            if (binding.binding() != GraphPlan.BindingKind.VERSIONED
                    || !binding.version().equals("2")
                    || !binding.configurationSchemaHash().equals(schema.sha256())
                    || binding.effect() != TaskDescriptor.Effect.PURE)
                throw new IllegalStateException("Wrong task contract in plan");
            return result.result().require("answer", Integer.class);
        }
    }
}
