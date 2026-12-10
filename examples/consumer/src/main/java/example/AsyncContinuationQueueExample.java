package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 仅使用公开JAR API验证宿主worker饱和时续跑超时与后续post清理。 */
public final class AsyncContinuationQueueExample {
    private AsyncContinuationQueueExample() {}

    public static AttemptTimeoutException.Phase run() throws Exception {
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1));
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var occupied = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        var response = new CompletableFuture<TaskOutcome>();
        var posts = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("async", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new AsyncTask() {
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                entered.countDown();
                                                return response;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                if (!context.isCancelled())
                                                    throw new IllegalStateException(
                                                            "Expired continuation did not mark the attempt cancelled");
                                                posts.incrementAndGet();
                                                posted.countDown();
                                            }
                                        });
        var definition =
                new JsonGraphParser(tasks)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"async","tasks":[{"type":"async","version":"1"}],
                  "executionPolicy":{"queueTimeoutMillis":300}}]}
                """);
        var conf =
                MerakConfigurator.builder()
                        .workerThreads(1)
                        .queueCapacity(1)
                        .maxActiveJobs(4)
                        .build()
                        .toBuilder()
                        .workerExecutor(workers)
                        .build();
        try (var engine = MerakEngine.createAndStart(conf)) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("continuation_queue", definition)
                                        .withTimeout(Duration.ZERO));
                if (!entered.await(3, TimeUnit.SECONDS))
                    throw new IllegalStateException("Async operation did not start");
                workers.submit(
                        () -> {
                            occupied.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        });
                if (!occupied.await(3, TimeUnit.SECONDS))
                    throw new IllegalStateException("Host worker did not enter the gate");
                workers.submit(() -> {});
                response.complete(TaskOutcome.result(Values.of("uncommitted", 42)));
                var result = handle.completion().toCompletableFuture().get(3, TimeUnit.SECONDS);
                if (result.status() != MerakJobResult.Status.FAILED
                        || !(result.cause() instanceof AttemptTimeoutException timeout)
                        || timeout.phase() != AttemptTimeoutException.Phase.CONTINUATION_QUEUE
                        || result.result().get("uncommitted").isPresent()
                        || posts.get() != 0
                        || engine.asyncStatistics().liveOperations() != 1)
                    throw new IllegalStateException(
                            "Continuation timeout did not preserve cleanup ownership");
                release.countDown();
                if (!posted.await(3, TimeUnit.SECONDS))
                    throw new IllegalStateException("Post cleanup did not execute");
                if (posts.get() != 1 || workers.isShutdown())
                    throw new IllegalStateException("Cleanup count or borrowed ownership changed");
                return timeout.phase();
            } finally {
                release.countDown();
            }
        } finally {
            release.countDown();
            workers.shutdownNow();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
