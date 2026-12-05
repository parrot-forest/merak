package example;

import merak.MerakEngine;
import merak.api.*;
import merak.graph.ActorAgentGraph;
import java.util.List;
import java.util.concurrent.*;

/** 用户已拿到取消结果后，仍可读取迟到post异常的有界摘要。 */
public final class CleanupDiagnosticsExample {
    private CleanupDiagnosticsExample() {}

    public static String run() throws Exception {
        var entered = new CountDownLatch(1);
        var releasePost = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        try (var engine = MerakEngine.createAndStart()) {
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "n",
                                    List.of(),
                                    () ->
                                            new AsyncTask() {
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    entered.countDown();
                                                    return new CompletableFuture<>();
                                                }

                                                public void postExecute(MerakTaskContext context)
                                                        throws Exception {
                                                    try {
                                                        if (!releasePost.await(3, TimeUnit.SECONDS))
                                                            throw new IllegalStateException(
                                                                    "Post release was not received");
                                                        throw new IllegalStateException(
                                                                "late cleanup error");
                                                    } finally {
                                                        posted.countDown();
                                                    }
                                                }
                                            })
                            .build();
            var handle = engine.submit(MerakJob.of("cleanup", graph));
            if (!entered.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("Async operation did not start");
            handle.cancel();
            var result = handle.await();
            var identity = handle.identitySnapshot();
            releasePost.countDown();
            if (!posted.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("Post was not called");
            long start = System.nanoTime();
            while (handle.cleanupDiagnostics().recorded() == 0
                    && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3)) Thread.sleep(1);
            var diagnostic = handle.cleanupDiagnostics().diagnostics().get(0);
            if (result.status() != MerakJobResult.Status.CANCELLED
                    || handle.await() != result
                    || !identity.equals(handle.identitySnapshot())
                    || diagnostic.phase() != CleanupDiagnostic.Phase.POST
                    || !diagnostic.recordedAfterTerminal()
                    || !diagnostic.attempt().node().runId().equals(handle.id()))
                throw new IllegalStateException(
                        "Cleanup diagnostics changed the terminal result or lost attempt identity");
            return diagnostic.message();
        } finally {
            releasePost.countDown();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
