package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** 使用宿主工作池制造领取前排队，直接PATCH等待旧Actor确认后才应用新代际。 */
public final class QueuedPatchExample {
    private QueuedPatchExample() {}

    public static int run() throws Exception {
        var pauseNext = new AtomicBoolean();
        var beforeClaim = new CountDownLatch(1);
        var workerRelease = new CountDownLatch(1);
        var oldCalls = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (!pauseNext.compareAndSet(true, false)) return;
                        beforeClaim.countDown();
                        boolean interrupted = false;
                        while (workerRelease.getCount() != 0)
                            try {
                                if (!workerRelease.await(10, TimeUnit.SECONDS))
                                    throw new IllegalStateException(
                                            "Example queue was not released");
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        if (interrupted) thread.interrupt();
                    }
                };
        var sourceReady = new CompletableFuture<Void>();
        var gateReady = new CompletableFuture<Void>();
        var source = new CompletableFuture<TaskOutcome>();
        var gate = new CompletableFuture<TaskOutcome>();
        var replacement = new TaskReference("queued.replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        replacement,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> context.setResult("answer", 42));
        var capability =
                GraphEvolutionPolicy.builder(tasks, "example.1")
                        .allowTask(replacement)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                capability,
                                () ->
                                        (AsyncTask)
                                                context -> {
                                                    sourceReady.complete(null);
                                                    return source;
                                                })
                        .node(
                                "gate",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                gateReady.complete(null);
                                                return gate;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                pauseNext.set(true);
                                            }
                                        })
                        .node(
                                "target",
                                List.of("gate"),
                                () -> {
                                    oldCalls.incrementAndGet();
                                    return context -> {
                                        throw new IllegalStateException(
                                                "Revoked task factory was invoked");
                                    };
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .queueCapacity(16)
                                .maxActiveJobs(1)
                                .maxMaterializedNodes(3)
                                .workerExecutor(workers)
                                .build())) {
            var handle = engine.submit(MerakJob.of("queued.patch", graph));
            try {
                sourceReady.get(5, TimeUnit.SECONDS);
                gateReady.get(5, TimeUnit.SECONDS);
                gate.complete(TaskOutcome.empty());
                if (!beforeClaim.await(5, TimeUnit.SECONDS))
                    throw new IllegalStateException("Target was not queued");
                var patch =
                        GraphPatch.builder()
                                .replaceNode(
                                        Values.copyOf(
                                                Map.of(
                                                        "id",
                                                        "target",
                                                        "dependsOn",
                                                        List.of("source"),
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        replacement.type(),
                                                                        "version",
                                                                        replacement.version())))))
                                .build();
                source.complete(
                        TaskOutcome.evolving(
                                Values.empty(),
                                Values.empty(),
                                GraphEvolutionRequest.patch("replace", 0, patch)));
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (handle.topologySnapshots().get("/").revision() != 1) {
                    if (System.nanoTime() >= until)
                        throw new IllegalStateException("Queued patch did not commit");
                    Thread.sleep(1);
                }
                var old =
                        handle.topologySnapshots()
                                .get("/")
                                .retired()
                                .values()
                                .iterator()
                                .next()
                                .node();
                if (oldCalls.get() != 0
                        || old.state() != NodeState.CANCELLED
                        || old.attemptsStarted() != 1)
                    throw new IllegalStateException("Revoked attempt history was lost");
                workerRelease.countDown();
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (!result.isSucceed())
                    throw new IllegalStateException("Queued patch failed", result.cause());
                return result.result().get("answer", Integer.class).get();
            } finally {
                workerRelease.countDown();
            }
        } finally {
            workerRelease.countDown();
            workers.shutdownNow();
            if (!workers.awaitTermination(5, TimeUnit.SECONDS))
                throw new IllegalStateException("Example worker did not exit");
        }
    }
}
