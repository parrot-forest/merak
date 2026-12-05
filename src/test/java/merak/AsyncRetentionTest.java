package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class AsyncRetentionTest {
    private record Probe(
            JobHandle handle,
            CompletableFuture<TaskOutcome> stillPending,
            WeakReference<Object> payload) {}

    @Test
    @Timeout(20)
    void cancelledPendingStageDoesNotKeepTheOldPipelineFactoryPayload() throws Exception {
        var queue = new ReferenceQueue<Object>();
        try (var engine = MerakEngine.createAndStart()) {
            var probe = run(engine, queue);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(4),
                    () -> {
                        while (engine.runningTaskCount() != 0
                                || engine.asyncStatistics().liveOperations() != 0) Thread.sleep(1);
                    });
            for (int i = 0; i < 30 && probe.payload().get() != null; i++) {
                System.gc();
                queue.remove(100);
            }
            assertNull(
                    probe.payload().get(),
                    "Unfinished external stage must not retain a cancelled task factory");
            assertFalse(probe.stillPending().isDone());
            assertEquals(MerakJobResult.Status.CANCELLED, probe.handle().await().status());
            probe.stillPending().complete(TaskOutcome.result(Values.of("late", 42)));
            assertTrue(probe.handle().await().getObject("late").isEmpty());
        }
    }

    private static Probe run(MerakEngine engine, ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "n",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            public java.util.concurrent.CompletionStage<TaskOutcome>
                                                    executeAsync(AsyncTaskContext context) {
                                                assertNotNull(payload);
                                                entered.countDown();
                                                return stage;
                                            }

                                            public void postExecute(MerakTaskContext context) {
                                                posted.countDown();
                                            }
                                        })
                        .build();
        var handle = engine.submit(MerakJob.of("async_retention", graph));
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        handle.cancel();
        assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
        assertTrue(posted.await(3, TimeUnit.SECONDS));
        return new Probe(handle, stage, new WeakReference<>(payload, queue));
    }

    @Test
    @Timeout(20)
    void unfinishedLegacyAsyncStageDoesNotRetainTheStrategyAdapterOrFactoryPayload()
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        try (var engine = MerakEngine.createAndStart()) {
            var probe = runLegacy(engine, queue);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(4),
                    () -> {
                        while (engine.runningTaskCount() != 0
                                || engine.asyncStatistics().liveOperations() != 0) Thread.sleep(1);
                    });
            for (int i = 0; i < 30 && probe.payload().get() != null; i++) {
                System.gc();
                queue.remove(100);
            }
            assertNull(
                    probe.payload().get(),
                    "Detached legacy stage must not retain the strategy factory payload");
            assertFalse(probe.stillPending().isDone());
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            probe.stillPending().complete(TaskOutcome.result(Values.of("late", 999)));
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertTrue(probe.handle().await().getObject("late").isEmpty());
        }
    }

    private static Probe runLegacy(MerakEngine engine, ReferenceQueue<Object> queue)
            throws Exception {
        var payload = new Object();
        var stage = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var posted = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "legacy",
                                List.of(),
                                () ->
                                        new AsyncStrategyTask() {
                                            public java.util.concurrent.CompletionStage<TaskOutcome>
                                                    executeAsync(AsyncTaskContext context) {
                                                assertNotNull(payload);
                                                entered.countDown();
                                                return stage;
                                            }

                                            public void postStrategyExecute(
                                                    merak.core.task.TaskContext context) {
                                                posted.countDown();
                                            }
                                        })
                        .build();
        var handle = engine.submit(MerakJob.of("legacy_retention", graph));
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        handle.cancel();
        assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
        assertTrue(posted.await(3, TimeUnit.SECONDS));
        return new Probe(handle, stage, new WeakReference<>(payload, queue));
    }
}
