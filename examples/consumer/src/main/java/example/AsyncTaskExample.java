package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** 模拟宿主异步服务；等待期间唯一worker仍可执行其它作业，完成后继续同一流水线。 */
public final class AsyncTaskExample {
    private AsyncTaskExample() {}

    private static TaskDescriptor pure(String type) {
        return new TaskDescriptor(
                new TaskReference(type, "1"),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    public static int run() throws Exception {
        var response = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure("read"),
                                config ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                entered.countDown();
                                                return response;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                if (!Thread.currentThread()
                                                        .getName()
                                                        .startsWith("merak-worker-"))
                                                    throw new IllegalStateException(
                                                            "Post ran outside the worker pool");
                                                posts.incrementAndGet();
                                            }
                                        })
                        .registerVersion(
                                pure("double"),
                                config ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.result()
                                                                        .require(
                                                                                "value",
                                                                                Integer.class)
                                                                * 2));
        var definition =
                new JsonGraphParser(tasks)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"read","tasks":[{"type":"read","version":"1"},{"type":"double","version":"1"}]}]}
                """);
        var published = PublishedGraph.prepare("async", "1", "handlers-1", definition);
        var graphs = new GraphRegistry().publish(published, "stable");
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.referenced("async_read", graphs.selectAlias("async", "stable"))
                                    .withTimeout(Duration.ofSeconds(5)));
            if (!entered.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("Async task did not start");
            var other =
                    ActorAgentGraph.builder()
                            .node(
                                    "quick",
                                    List.of(),
                                    () -> context -> context.setResult("quick", 7))
                            .build();
            if (engine.submit(MerakJob.of("quick", other))
                            .await()
                            .result()
                            .get("quick", Integer.class)
                            .get()
                    != 7)
                throw new IllegalStateException("Waiting async task occupied the only worker");
            response.complete(TaskOutcome.result(Values.of("value", 21)));
            var result = handle.await();
            if (result.status() != MerakJobResult.Status.SUCCEEDED
                    || posts.get() != 1
                    || !handle.graphReference().orElseThrow().equals(published.reference()))
                throw new IllegalStateException("Async pipeline contract failed");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
