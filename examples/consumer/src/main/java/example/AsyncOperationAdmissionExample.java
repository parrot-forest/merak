package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** 独立JAR宿主：JSON发布图、类别准入、取消确认后再接收新请求。 */
public final class AsyncOperationAdmissionExample {
    private AsyncOperationAdmissionExample() {}

    public static int run() throws Exception {
        var starts = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var remote = new CompletableFuture<TaskOutcome>();
        var request = new AtomicReference<AsyncTaskContext>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("remote", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new AsyncTask() {
                                            public String operationCategory() {
                                                return "http";
                                            }

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                if (starts.incrementAndGet() == 1) {
                                                    request.set(context);
                                                    entered.countDown();
                                                    return remote;
                                                }
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.result(
                                                                Values.of("answer", 42)));
                                            }
                                        });
        var definition =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"n","tasks":[{"type":"remote","version":"1"}]}]}
                """);
        var graphs =
                new GraphRegistry()
                        .publish(
                                PublishedGraph.prepare("remote", "1", "handlers-1", definition),
                                "stable");
        var reference = graphs.selectAlias("remote", "stable");
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxInFlightAsyncOperations(2)
                                .asyncCategoryLimits(Map.of("http", 1))
                                .build())) {
            var first = engine.submit(MerakJob.referenced("first", reference));
            if (!entered.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("SDK did not start");
            if (request.get().acknowledgeCancellation())
                throw new IllegalStateException("Premature cancellation acknowledgement");
            first.cancel();
            if (first.await().status() != MerakJobResult.Status.CANCELLED)
                throw new IllegalStateException("Local cancellation failed");
            remote.cancel(true);
            var rejected = engine.submit(MerakJob.referenced("blocked", reference)).await();
            if (!(rejected.cause() instanceof RejectedExecutionException)
                    || starts.get() != 1
                    || engine.asyncOperationStatistics().inFlight() != 1)
                throw new IllegalStateException(
                        "Unconfirmed remote operation escaped the category limit");
            // 此示例的模拟宿主在此确认远端已停止；真实SDK须使用其终止确认信号。
            if (!request.get().acknowledgeCancellation())
                throw new IllegalStateException("Confirmed cancellation did not release capacity");
            var result = engine.submit(MerakJob.referenced("next", reference)).await();
            var stats = engine.asyncOperationStatistics();
            if (stats.inFlight() != 0
                    || stats.accepted() != 2
                    || stats.completed() != 1
                    || stats.cancellationAcknowledged() != 1)
                throw new IllegalStateException("Operation accounting is inconsistent");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
