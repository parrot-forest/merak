package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** An independent region stays unissued while an asynchronous planner builds its replacement. */
public final class RuntimeRegionExample {
    private RuntimeRegionExample() {}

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
        var independent = new CompletableFuture<Void>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "draft",
                                List.of(),
                                () -> {
                                    throw new AssertionError("Protected draft factory ran");
                                })
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    int size =
                                                            context.parameters()
                                                                    .require(
                                                                            "count", Integer.class);
                                                    return context.evolution()
                                                            .snapshot()
                                                            .thenCompose(
                                                                    snapshot -> {
                                                                        if (!snapshot.barriers()
                                                                                        .containsKey(
                                                                                                "future")
                                                                                || snapshot.active()
                                                                                                .get(
                                                                                                        "draft")
                                                                                                .node()
                                                                                                .attemptsStarted()
                                                                                        != 0)
                                                                            throw new IllegalStateException(
                                                                                    "Entry barrier was not installed");
                                                                        return context.evolution()
                                                                                .prepareEvolution(
                                                                                        PrepareEvolutionRequest
                                                                                                .region(
                                                                                                        snapshot
                                                                                                                .revision(),
                                                                                                        "future"));
                                                                    })
                                                            .thenCombine(
                                                                    independent,
                                                                    (prepared, ignored) -> {
                                                                        var nodes =
                                                                                new ArrayList<
                                                                                        Values>();
                                                                        var names =
                                                                                new ArrayList<
                                                                                        String>();
                                                                        for (int value = 1;
                                                                                value <= size;
                                                                                value++) {
                                                                            String name =
                                                                                    "verify."
                                                                                            + value;
                                                                            names.add(name);
                                                                            nodes.add(
                                                                                    Values.copyOf(
                                                                                            Map.of(
                                                                                                    "id",
                                                                                                    name,
                                                                                                    "dependsOn",
                                                                                                    List
                                                                                                            .of(
                                                                                                                    "planner"),
                                                                                                    "tasks",
                                                                                                    List
                                                                                                            .of(
                                                                                                                    Map
                                                                                                                            .of(
                                                                                                                                    "type",
                                                                                                                                    constant
                                                                                                                                            .type(),
                                                                                                                                    "version",
                                                                                                                                    constant
                                                                                                                                            .version(),
                                                                                                                                    "config",
                                                                                                                                    Map
                                                                                                                                            .of(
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
                                                                                                List
                                                                                                        .of(
                                                                                                                Map
                                                                                                                        .of(
                                                                                                                                "type",
                                                                                                                                sum
                                                                                                                                        .type(),
                                                                                                                                "version",
                                                                                                                                sum
                                                                                                                                        .version())))));
                                                                        var reconnect =
                                                                                Values.copyOf(
                                                                                        Map.of(
                                                                                                "dependsOn",
                                                                                                List
                                                                                                        .of(
                                                                                                                "compose"),
                                                                                                "inputBindings",
                                                                                                Map
                                                                                                        .of(
                                                                                                                "answer",
                                                                                                                Map
                                                                                                                        .of(
                                                                                                                                "from",
                                                                                                                                "output",
                                                                                                                                "node",
                                                                                                                                "compose",
                                                                                                                                "key",
                                                                                                                                "value"))));
                                                                        var patch =
                                                                                GraphPatch.builder()
                                                                                        .replaceRegion(
                                                                                                Set
                                                                                                        .of(
                                                                                                                "draft"),
                                                                                                nodes,
                                                                                                Map
                                                                                                        .of(
                                                                                                                "deliver",
                                                                                                                reconnect))
                                                                                        .build();
                                                                        return TaskOutcome.evolving(
                                                                                Values.empty(),
                                                                                Values.empty(),
                                                                                GraphEvolutionRequest
                                                                                        .patch(
                                                                                                "compose.plan",
                                                                                                prepared,
                                                                                                patch));
                                                                    });
                                                })
                        .node("free", List.of(), () -> context -> independent.complete(null))
                        .node(
                                "deliver",
                                List.of("draft"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.boundInputs()
                                                                .require("answer", Integer.class)))
                        .evolutionRegion(
                                new EvolutionRegion(
                                        "future",
                                        "planner",
                                        Set.of("draft", "deliver"),
                                        Duration.ofSeconds(10)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(2)
                                .queueCapacity(32)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("runtime.region", graph)
                                    .withParameters(Values.of("count", count)));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (!result.isSucceed())
                throw new IllegalStateException("Runtime region plan failed", result.cause());
            var topology = handle.topologySnapshots().get("/");
            if (topology.revision() != 1
                    || topology.active().containsKey("draft")
                    || !topology.holds().isEmpty()
                    || !topology.barriers().isEmpty())
                throw new IllegalStateException("Unexpected runtime topology");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(args.length == 0 ? 9 : Integer.parseInt(args[0])));
    }
}
