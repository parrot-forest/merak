package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/** 从真实JAR解析、发布分支图及显式失败处理图，所有控制仅使用声明端口和白名单任务。 */
public final class BranchJoinExample {
    private BranchJoinExample() {}

    public static int run() throws Exception {
        var calls = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("condition", "1"),
                                config ->
                                        (AsyncTask)
                                                context -> {
                                                    String side =
                                                            config.require("side", String.class);
                                                    return CompletableFuture.completedFuture(
                                                            TaskOutcome.routed(
                                                                    Values.of("seed", 21),
                                                                    Values.of("source", 1),
                                                                    side.equals("none")
                                                                            ? Set.of()
                                                                            : Set.of(side)));
                                                })
                        .registerVersion(
                                TaskDescriptor.inMemory("work", "1"),
                                config ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setOutput("value", 42);
                                        })
                        .registerVersion(
                                TaskDescriptor.inMemory("join", "1"),
                                config ->
                                        context -> {
                                            long skipped =
                                                    context.inputOutcomes().values().stream()
                                                            .filter(
                                                                    input ->
                                                                            input.state()
                                                                                    == NodeState
                                                                                            .SKIPPED)
                                                            .count();
                                            if (skipped != (context.inputs().isEmpty() ? 2 : 1))
                                                throw new IllegalStateException(
                                                        "Unselected edges were not closed explicitly");
                                            context.setResult(
                                                    "answer",
                                                    context.inputs().isEmpty()
                                                            ? 0
                                                            : context.inputs()
                                                                    .values()
                                                                    .iterator()
                                                                    .next()
                                                                    .require(
                                                                            "value",
                                                                            Integer.class));
                                        });
        int total = 0;
        try (var engine =
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(1).build())) {
            for (String side : java.util.List.of("left", "right", "none")) {
                var definition =
                        new JsonGraphParser(tasks)
                                .parse(
                                        """
                        {"schemaVersion":1,"nodes":[
                        {"id":"root","controls":{"ports":{"left":"left","right":"right"}},"tasks":[{"type":"condition","version":"1","config":{"side":"%s"}}]},
                        {"id":"left","dependsOn":["root"],"tasks":[{"type":"work","version":"1"}]},
                        {"id":"right","dependsOn":["root"],"tasks":[{"type":"work","version":"1"}]},
                        {"id":"join","dependsOn":["left","right"],"controls":{"join":"ALL_TERMINAL"},"tasks":[{"type":"join","version":"1"}]}],
                        "outputMapping":{"answer":{"from":"result","node":"join","key":"answer"}}}
                        """
                                                .formatted(side));
                var publication = PublishedGraph.prepare("branch", side, "handlers-1", definition);
                var registry = new GraphRegistry().publish(publication, "stable");
                var handle =
                        engine.submit(
                                MerakJob.referenced(
                                        "branch", registry.selectAlias("branch", "stable")));
                var result = handle.await();
                if (!result.isSucceed()
                        || !handle.graphReference().orElseThrow().equals(publication.reference()))
                    throw new IllegalStateException("Branch publication failed");
                if (side.equals("none")
                        && (handle.nodeSnapshots().get("left").attemptsStarted() != 0
                                || handle.nodeSnapshots().get("right").attemptsStarted() != 0))
                    throw new IllegalStateException("Skipped paths created task attempts");
                total += result.result().get("answer", Integer.class).get();
            }
            if (calls.get() != 2 || engine.resourceStatistics().retainedAttemptRecords() != 0)
                throw new IllegalStateException("Branch task or resource count is wrong");
        }
        return total;
    }

    public static int handleFailure() throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("fail", "1"),
                                config ->
                                        (AsyncTask)
                                                context ->
                                                        CompletableFuture.failedFuture(
                                                                new IllegalArgumentException(
                                                                        "read failed")))
                        .registerVersion(
                                TaskDescriptor.inMemory("recover", "1"),
                                config ->
                                        context -> {
                                            var input = context.inputOutcomes().get("source");
                                            if (input.state() != NodeState.FAILED
                                                    || !input.failureType()
                                                            .orElseThrow()
                                                            .equals(
                                                                    IllegalArgumentException.class
                                                                            .getName())
                                                    || !context.inputs().isEmpty())
                                                throw new IllegalStateException(
                                                        "Failure handler received the wrong input outcome");
                                            context.setResult("answer", 42);
                                        });
        var graph =
                new JsonGraphParser(tasks)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[
                {"id":"source","tasks":[{"type":"fail","version":"1"}]},
                {"id":"handler","dependsOn":["source"],"controls":{"join":"ALL_TERMINAL","handledFailureInputs":["source"]},
                 "tasks":[{"type":"recover","version":"1"}]}]}
                """);
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("recover", graph));
            var result = handle.await();
            if (!result.isSucceed()
                    || handle.nodeSnapshots().get("source").state() != NodeState.FAILED
                    || result.outputs().containsKey("source"))
                throw new IllegalStateException(
                        "Explicit failure handling lost the failed node state");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
        System.out.println(handleFailure());
    }
}
