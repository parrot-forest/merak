package merak;

import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class SchedulingFairnessTest {
    @Test
    void aWideJobDoesNotFloodTheWorkerQueueAndAnAdmittedSmallJobProgresses() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var completed = new AtomicInteger();
        var smallPosition = new AtomicInteger(-1);
        var thread = new AtomicReference<String>();
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 100; i++) {
            boolean first = i == 0;
            builder.node(
                    "wide" + i,
                    List.of(),
                    () ->
                            context -> {
                                if (first) {
                                    entered.countDown();
                                    release.await();
                                }
                                completed.incrementAndGet();
                            });
        }
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(4)
                                .build())) {
            var wide = engine.submit(MerakJob.of("wide", builder.build()));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, engine.materializedNodeCount());
            assertEquals(0, engine.queuedTaskCount());
            var small =
                    engine.submit(
                            MerakJob.of(
                                    "small",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "small",
                                                    List.of(),
                                                    () ->
                                                            context -> {
                                                                smallPosition.set(completed.get());
                                                                thread.set(
                                                                        Thread.currentThread()
                                                                                .getName());
                                                            })
                                            .build()));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.queuedTaskCount() != 1) Thread.sleep(2);
                    });
            release.countDown();
            assertTrue(small.await().isSucceed());
            assertEquals(1, smallPosition.get());
            assertTrue(thread.get().startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
            var result = wide.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(100, result.outputs().size());
            assertEquals(100, completed.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void aBlockedCompletionCallbackDoesNotOccupyAnActorOrBusinessWorker() throws Exception {
        var entered = new CountDownLatch(1);
        var releaseTask = new CountDownLatch(1);
        var callbackEntered = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var callbackThread = new AtomicReference<String>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(4)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "observed",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "task",
                                                    List.of(),
                                                    () ->
                                                            context -> {
                                                                entered.countDown();
                                                                releaseTask.await();
                                                            })
                                            .build()));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var callback =
                    handle.completion()
                            .thenAccept(
                                    result -> {
                                        callbackThread.set(Thread.currentThread().getName());
                                        callbackEntered.countDown();
                                        try {
                                            assertTrue(releaseCallback.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException failure) {
                                            Thread.currentThread().interrupt();
                                            throw new IllegalStateException(failure);
                                        }
                                    })
                            .toCompletableFuture();
            releaseTask.countDown();
            assertTrue(callbackEntered.await(5, TimeUnit.SECONDS));
            assertFalse(
                    callbackThread.get().startsWith(merak.RuntimeTestConfiguration.workerPrefix()));
            assertFalse(callbackThread.get().contains("akka"));
            var other =
                    engine.submit(
                                    MerakJob.of(
                                            "other",
                                            ActorAgentGraph.builder()
                                                    .node("other", List.of(), () -> context -> {})
                                                    .build()))
                            .await();
            assertEquals(MerakJobResult.Status.SUCCEEDED, other.status());
            releaseCallback.countDown();
            callback.get(5, TimeUnit.SECONDS);
        } finally {
            releaseTask.countDown();
            releaseCallback.countDown();
        }
    }

    @Test
    void aWideJobUsesOnlyItsBoundedShareOfAvailableBacklog() throws Exception {
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 100; i++)
            builder.node(
                    "node" + i,
                    List.of(),
                    () ->
                            ctx -> {
                                entered.countDown();
                                release.await();
                            });
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var wide = engine.submit(MerakJob.of("wide", builder.build()));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.materializedNodeCount() != 4 || engine.queuedTaskCount() != 2)
                            Thread.sleep(2);
                    });
            var small =
                    engine.submit(
                            MerakJob.of(
                                    "small",
                                    ActorAgentGraph.builder()
                                            .node("small", List.of(), () -> ctx -> {})
                                            .build()));
            release.countDown();
            assertTrue(small.await().isSucceed());
            assertTrue(wide.await().isSucceed());
        } finally {
            release.countDown();
        }
    }
}
