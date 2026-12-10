package example;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.*;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** 从独立JAR发布、固定引用、切换alias及回退，仍使用唯一引擎。 */
public final class GraphPublicationExample {
    private GraphPublicationExample() {}

    public static int run() throws Exception {
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("constant", "1"),
                                config -> {
                                    calls.incrementAndGet();
                                    return context ->
                                            context.setResult(
                                                    "answer",
                                                    config.require("value", Integer.class));
                                });
        var one =
                ActorAgentGraph.builder()
                        .node(
                                "answer",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 21)))
                        .build();
        var two =
                ActorAgentGraph.builder()
                        .node(
                                "answer",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 42)))
                        .build();
        var registry = new GraphRegistry();
        var first = registry.publish("answer", "1", "handlers-1", one, "stable");
        var second = registry.publish("answer", "2", "handlers-1", two, null);
        if (calls.get() != 0
                || first.reference().definitionHash().equals(second.reference().definitionHash()))
            throw new IllegalStateException(
                    "Publication must be pure and include configuration identity");
        try (var engine = MerakEngine.createAndStart()) {
            var job = MerakJob.referenced("published", registry.selectAlias("answer", "stable"));
            var old = engine.submit(job);
            if (old.await().result().get("answer", Integer.class).get() != 21
                    || !old.graphReference().orElseThrow().equals(first.reference()))
                throw new IllegalStateException("Wrong pinned graph");
            registry.activate("stable", second.reference());
            if (engine.submit(job).await().result().get("answer", Integer.class).get() != 42)
                throw new IllegalStateException("Alias did not switch");
            registry.activate("stable", first.reference());
            if (engine.submit(job).await().result().get("answer", Integer.class).get() != 21
                    || !old.graphReference().orElseThrow().equals(first.reference()))
                throw new IllegalStateException("Rollback changed an earlier run");
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var reference = mapper.createObjectNode();
            reference.put("schemaVersion", 1);
            reference.set("graphRef", mapper.valueToTree(second.reference()));
            var graph =
                    new JsonGraphParser(
                                    new TaskRegistry(), JsonGraphParser.Limits.defaults(), registry)
                            .parse(reference.toString());
            var exact = engine.submit(MerakJob.of("exact_reference", graph));
            if (!exact.graphReference().orElseThrow().equals(second.reference()))
                throw new IllegalStateException("Wrong exact JSON identity");
            return exact.await().result().get("answer", Integer.class).get();
        }
    }
}
