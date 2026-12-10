package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.ActorAgentGraph;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** 单worker保留32个未完成外部请求，同时执行其它作业，全部使用原有界运行时。 */
public final class AsyncWindowExample {
    private AsyncWindowExample() {}

    public static int run() throws Exception {
        int count = 32;
        var entered = new CountDownLatch(count);
        var posts = new AtomicInteger();
        var stages = new ArrayList<CompletableFuture<TaskOutcome>>();
        var ids = new ArrayList<String>();
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < count; i++) {
            String id = "n" + i;
            ids.add(id);
            var future = new CompletableFuture<TaskOutcome>();
            stages.add(future);
            builder.node(
                    id,
                    List.of(),
                    () ->
                            new AsyncTask() {
                                @Override
                                public java.util.concurrent.CompletionStage<TaskOutcome>
                                        executeAsync(AsyncTaskContext context) {
                                    entered.countDown();
                                    return future;
                                }

                                @Override
                                public void postExecute(MerakTaskContext context) {
                                    posts.incrementAndGet();
                                }
                            });
        }
        var graph =
                builder.node(
                                "join",
                                ids,
                                () ->
                                        context -> {
                                            if (!new ArrayList<>(context.inputs().keySet())
                                                    .equals(ids))
                                                throw new IllegalStateException(
                                                        "Join input order changed");
                                            context.setResult(
                                                    "answer",
                                                    context.inputs().values().stream()
                                                            .mapToInt(
                                                                    value ->
                                                                            value.require(
                                                                                    "value",
                                                                                    Integer.class))
                                                            .sum());
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .queueCapacity(4)
                                .maxMaterializedNodes(33)
                                .maxInFlightAsyncOperations(count)
                                .maxRetainedAttemptRecords(34)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("pending_reads", graph)
                                    .withTimeout(Duration.ofSeconds(15)));
            if (!entered.await(5, TimeUnit.SECONDS))
                throw new IllegalStateException(
                        "Async waits occupied the worker scheduling window");
            var probe =
                    ActorAgentGraph.builder()
                            .node(
                                    "probe",
                                    List.of(),
                                    () -> context -> context.setResult("answer", 42))
                            .build();
            if (engine.submit(MerakJob.of("control", probe))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get()
                    != 42)
                throw new IllegalStateException("Pending async requests prevented other work");
            for (int i = count - 1; i >= 0; i--)
                stages.get(i)
                        .complete(
                                new TaskOutcome(
                                        Values.of("value", i + 1),
                                        Values.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty(),
                                        java.util.Optional.empty()));
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Async aggregation failed", result.cause());
            if (posts.get() != count)
                throw new IllegalStateException("Async cleanup count changed");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (engine.runningTaskCount() != 0
                    || engine.queuedTaskCount() != 0
                    || engine.asyncStatistics().liveOperations() != 0) {
                if (System.nanoTime() >= deadline)
                    throw new IllegalStateException("Async work did not drain");
                Thread.sleep(1);
            }
            if (engine.asyncOperationStatistics().inFlight() != 0
                    || engine.resourceStatistics().retainedAttemptRecords() != 0
                    || engine.resourceStatistics().reservedNodeCells() != 0)
                throw new IllegalStateException("Async resources retained");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
