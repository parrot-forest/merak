package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** A planner replaces its future region with a data-dependent graph in the original run. */
public final class RuntimePatchExample {
    private RuntimePatchExample() {}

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
                                            for (var input : context.inputs().values())
                                                total += input.require("value", Integer.class);
                                            context.setOutput("value", total);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(constant)
                        .allowTask(sum)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        context -> {
                                            var nodes = new ArrayList<Values>();
                                            var names = new ArrayList<String>();
                                            for (int value = 1;
                                                    value
                                                            <= context.parameters()
                                                                    .require(
                                                                            "count", Integer.class);
                                                    value++) {
                                                String name = "verify." + value;
                                                names.add(name);
                                                nodes.add(
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "id",
                                                                        name,
                                                                        "dependsOn",
                                                                        List.of("planner"),
                                                                        "tasks",
                                                                        List.of(
                                                                                Map.of(
                                                                                        "type",
                                                                                        constant
                                                                                                .type(),
                                                                                        "version",
                                                                                        constant
                                                                                                .version(),
                                                                                        "config",
                                                                                        Map.of(
                                                                                                "value",
                                                                                                value))))));
                                            }
                                            nodes.add(
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "id",
                                                                    "compose",
                                                                    "dependsOn",
                                                                    names,
                                                                    "tasks",
                                                                    List.of(
                                                                            Map.of(
                                                                                    "type",
                                                                                    sum.type(),
                                                                                    "version",
                                                                                    sum
                                                                                            .version())))));
                                            var reconnect =
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "dependsOn",
                                                                    List.of("compose"),
                                                                    "inputBindings",
                                                                    Map.of(
                                                                            "answer",
                                                                            Map.of(
                                                                                    "from",
                                                                                    "output",
                                                                                    "node",
                                                                                    "compose",
                                                                                    "key",
                                                                                    "value"))));
                                            var patch =
                                                    GraphPatch.builder()
                                                            .replaceRegion(
                                                                    Set.of("draft"),
                                                                    nodes,
                                                                    Map.of("deliver", reconnect))
                                                            .build();
                                            context.requestGraphEvolution(
                                                    GraphEvolutionRequest.patch(
                                                            "compose.plan", 0, patch));
                                        })
                        .node(
                                "draft",
                                List.of("planner"),
                                () ->
                                        context -> {
                                            throw new AssertionError("Replaced draft ran");
                                        })
                        .node(
                                "deliver",
                                List.of("draft"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.boundInputs()
                                                                .require("answer", Integer.class)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .queueCapacity(32)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("runtime.patch", graph)
                                    .withParameters(Values.of("count", count)));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (!result.isSucceed())
                throw new IllegalStateException("Runtime patch failed", result.cause());
            var topology = handle.topologySnapshots().get("/");
            if (topology.revision() != 1
                    || topology.active().containsKey("draft")
                    || topology.retired().size() != 2)
                throw new IllegalStateException("Unexpected runtime topology");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(args.length == 0 ? 9 : Integer.parseInt(args[0])));
    }
}
