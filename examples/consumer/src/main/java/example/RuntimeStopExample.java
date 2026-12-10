package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Stop an active read operation, then replace it with a newly generated region in the same run. */
public final class RuntimeStopExample {
    private RuntimeStopExample() {}

    public static int run(int count) throws Exception {
        return run(count, false);
    }

    public static int runWrite(int count) throws Exception {
        return run(count, true);
    }

    private static int run(int count, boolean write) throws Exception {
        if (count < 1 || count > 20)
            throw new IllegalArgumentException("Example count must be between 1 and 20");
        var old = new TaskReference("example.old", "1");
        var constant = new TaskReference("example.constant", "1");
        var sum = new TaskReference("example.sum", "1");
        var entered = new CompletableFuture<Void>();
        var cancelled = new AtomicInteger();
        var descriptor =
                write
                        ? new TaskDescriptor(
                                old,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.IDEMPOTENT,
                                TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT)
                        : new TaskDescriptor(
                                old,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.READ_ONLY,
                                TaskDescriptor.Recovery.NONE,
                                merak.graph.TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                ignored ->
                                        (AsyncTask)
                                                context -> {
                                                    // 本例SDK替身始终尚未提交写入，实际SDK必须先取得未提交效果的取消确认。
                                                    context.onCancellation(
                                                            () -> {
                                                                cancelled.incrementAndGet();
                                                                context.acknowledgeCancellation();
                                                            });
                                                    entered.complete(null);
                                                    return new CompletableFuture<>();
                                                })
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
                                ignored ->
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
                        .allowStopping(true)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .node("target", List.of(), tasks.bind(old, Values.empty()))
                        .evolvingNode(
                                "planner",
                                List.of(),
                                policy,
                                () ->
                                        (AsyncTask)
                                                context ->
                                                        entered.thenCompose(
                                                                        ignored ->
                                                                                context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .stopping(
                                                                                                                0,
                                                                                                                Set
                                                                                                                        .of(
                                                                                                                                "target",
                                                                                                                                "deliver"),
                                                                                                                Duration
                                                                                                                        .ofSeconds(
                                                                                                                                10))))
                                                                .thenApply(
                                                                        prepared -> {
                                                                            if (prepared.stopPhase()
                                                                                    != PreparedEvolution
                                                                                            .StopPhase
                                                                                            .CONFIRMED)
                                                                                throw new IllegalStateException(
                                                                                        "Stop was not confirmed");
                                                                            var nodes =
                                                                                    new ArrayList<
                                                                                            Values>();
                                                                            var names =
                                                                                    new ArrayList<
                                                                                            String>();
                                                                            for (int value = 1;
                                                                                    value <= count;
                                                                                    value++) {
                                                                                String name =
                                                                                        "verify."
                                                                                                + value;
                                                                                names.add(name);
                                                                                nodes.add(
                                                                                        Values
                                                                                                .copyOf(
                                                                                                        Map
                                                                                                                .of(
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
                                                                                    GraphPatch
                                                                                            .builder()
                                                                                            .replaceRegion(
                                                                                                    Set
                                                                                                            .of(
                                                                                                                    "target"),
                                                                                                    nodes,
                                                                                                    Map
                                                                                                            .of(
                                                                                                                    "deliver",
                                                                                                                    reconnect))
                                                                                            .build();
                                                                            return TaskOutcome
                                                                                    .evolving(
                                                                                            Values
                                                                                                    .empty(),
                                                                                            Values
                                                                                                    .empty(),
                                                                                            GraphEvolutionRequest
                                                                                                    .patch(
                                                                                                            "replacement",
                                                                                                            prepared,
                                                                                                            patch));
                                                                        }))
                        .node(
                                "deliver",
                                List.of("target"),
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
                                .maxMaterializedNodes(2)
                                .build())) {
            var handle = engine.submit(MerakJob.of("runtime.stop", graph));
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (!result.isSucceed())
                throw new IllegalStateException(
                        "Stopped region replacement failed", result.cause());
            var topology = handle.topologySnapshots().get("/");
            if (cancelled.get() != 1
                    || topology.revision() != 1
                    || topology.active().containsKey("target")
                    || topology.retired().values().stream()
                            .noneMatch(
                                    node ->
                                            node.node().identity().nodeId().equals("target")
                                                    && node.node().state() == NodeState.CANCELLED))
                throw new IllegalStateException("Old cancellation history was lost");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(args.length == 0 ? 9 : Integer.parseInt(args[0])));
    }
}
