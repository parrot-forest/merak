package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CancellationActionIntegrationTest {
    private static MerakJob job(Task task) {
        return MerakJob.of(
                "cancel_actions",
                ActorAgentGraph.builder().node("node", List.of(), () -> task).build());
    }

    private static MerakConfigurator configuration(int capacity) {
        return merak.RuntimeTestConfiguration.platformBuilder()
                .workerThreads(2)
                .queueCapacity(16)
                .maxActiveJobs(4)
                .build()
                .toBuilder()
                .cancellationThreads(1)
                .cancellationQueueCapacity(capacity)
                .build();
    }

    private static void idle(MerakEngine engine) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (engine.cancellationStatistics().liveRegistrations() != 0)
                        Thread.sleep(1);
                });
    }

    @Test
    void slowCancellationRunsOnDedicatedThreadsAndDoesNotBlockJobControl() throws Exception {
        var registered = new CountDownLatch(1);
        var cancelling = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var callbackThread = new AtomicReference<String>();
        var saved = new AtomicReference<MerakTaskContext>();
        var calls = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(configuration(4))) {
            try {
                var handle =
                        engine.submit(
                                job(
                                        context -> {
                                            saved.set(context);
                                            context.onCancellation(
                                                    () -> {
                                                        callbackThread.set(
                                                                Thread.currentThread().getName());
                                                        calls.incrementAndGet();
                                                        cancelling.countDown();
                                                        await(release);
                                                    });
                                            registered.countDown();
                                            new CountDownLatch(1).await();
                                        }));
                assertTrue(registered.await(5, TimeUnit.SECONDS));
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)
                                .status());
                assertTrue(cancelling.await(5, TimeUnit.SECONDS));
                assertTrue(callbackThread.get().startsWith("merak-cancel-"));
                assertEquals(1, engine.cancellationStatistics().runningActions());
                assertTrue(
                        engine.submit(job(context -> context.setResult("value", 42)))
                                .await()
                                .isSucceed());
                assertThrows(
                        java.util.concurrent.CancellationException.class,
                        () -> saved.get().onCancellation(() -> fail("Late registration")));
                release.countDown();
                idle(engine);
                assertEquals(1, calls.get());
                assertEquals(1, engine.cancellationStatistics().completed());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void normalCompletionAndExplicitDismissalDoNotExecuteCancellationActions() throws Exception {
        var calls = new AtomicInteger();
        var saved = new AtomicReference<MerakTaskContext>();
        try (var engine = MerakEngine.createAndStart(configuration(2))) {
            assertTrue(
                    engine.submit(
                                    job(
                                            context -> {
                                                saved.set(context);
                                                var first =
                                                        context.onCancellation(
                                                                calls::incrementAndGet);
                                                first.close();
                                                first.close();
                                                context.onCancellation(calls::incrementAndGet);
                                            }))
                            .await()
                            .isSucceed());
            idle(engine);
            assertEquals(0, calls.get());
            assertEquals(0, engine.cancellationStatistics().dispatched());
            assertThrows(
                    IllegalStateException.class,
                    () -> saved.get().onCancellation(calls::incrementAndGet));
            var entered = new CountDownLatch(1);
            var cancelled =
                    engine.submit(
                            job(
                                    context -> {
                                        context.onCancellation(calls::incrementAndGet).close();
                                        entered.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            cancelled.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, cancelled.await().status());
            idle(engine);
            assertEquals(0, calls.get());
        }
    }

    @Test
    void failureInvokesRegisteredCleanupButCleanupErrorNeverReplacesPrimaryFailure()
            throws Exception {
        var primary = new IllegalStateException("task failed");
        try (var engine = MerakEngine.createAndStart(configuration(2))) {
            var result =
                    engine.submit(
                                    job(
                                            context -> {
                                                context.onCancellation(
                                                        () -> {
                                                            throw new AssertionError(
                                                                    "cleanup failed");
                                                        });
                                                throw primary;
                                            }))
                            .await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertSame(primary, result.cause());
            idle(engine);
            assertEquals(1, engine.cancellationStatistics().failures());
            assertEquals(0, engine.cancellationStatistics().completed());
            assertTrue(engine.submit(job(context -> {})).await().isSucceed());
        }
    }

    @Test
    void fullCancellationCapacityRejectsRegistrationBeforeExternalOperationStarts()
            throws Exception {
        var registered = new CountDownLatch(1);
        var cancelling = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var external = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(configuration(1))) {
            try {
                var first =
                        engine.submit(
                                job(
                                        context -> {
                                            context.onCancellation(
                                                    () -> {
                                                        cancelling.countDown();
                                                        await(release);
                                                    });
                                            registered.countDown();
                                            new CountDownLatch(1).await();
                                        }));
                assertTrue(registered.await(5, TimeUnit.SECONDS));
                first.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
                assertTrue(cancelling.await(5, TimeUnit.SECONDS));
                var rejected =
                        engine.submit(
                                        job(
                                                context -> {
                                                    context.onCancellation(() -> {});
                                                    external.incrementAndGet();
                                                }))
                                .await();
                assertEquals(MerakJobResult.Status.FAILED, rejected.status());
                assertInstanceOf(
                        java.util.concurrent.RejectedExecutionException.class, rejected.cause());
                assertEquals(0, external.get());
                assertEquals(1, engine.cancellationStatistics().rejected());
                release.countDown();
                idle(engine);
                assertTrue(
                        engine.submit(
                                        job(
                                                context -> {
                                                    context.onCancellation(() -> {});
                                                    external.incrementAndGet();
                                                }))
                                .await()
                                .isSucceed());
                assertEquals(1, external.get());
                idle(engine);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void strategyViewsUseTheSameScopeAndTimeoutRequestsExternalCancellation() throws Exception {
        var cancelled = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "strategy",
                                List.of(),
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                context.onCancellation(
                                                        () -> {
                                                            calls.incrementAndGet();
                                                            cancelled.countDown();
                                                        });
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                entered.countDown();
                                                try {
                                                    new CountDownLatch(1).await();
                                                } catch (InterruptedException failure) {
                                                    Thread.currentThread().interrupt();
                                                }
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {}
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration(2))) {
            var handle =
                    engine.submit(
                            MerakJob.of("timeout_actions", graph)
                                    .withTimeout(Duration.ofMillis(500)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(MerakJobResult.Status.TIMED_OUT, handle.await().status());
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            idle(engine);
            assertEquals(1, calls.get());
        }
    }

    @Test
    void manualContextsAndInvalidConfigurationRejectUnsupportedRegistrations() {
        try (var engine = MerakEngine.createAndStart(configuration(1))) {
            assertEquals(CancellationStatistics.empty(), engine.cancellationStatistics());
        }
        var context =
                new MerakTaskContext(
                        UUID.randomUUID(), "node", Values.empty(), Map.of(), () -> false);
        assertThrows(UnsupportedOperationException.class, () -> context.onCancellation(() -> {}));
        assertThrows(NullPointerException.class, () -> context.onCancellation(null));
        var config = configuration(1).toBuilder().cancellationThreads(0).build();
        assertThrows(IllegalArgumentException.class, () -> MerakEngine.createAndStart(config));
        var invalidQueue = configuration(1).toBuilder().cancellationQueueCapacity(0).build();
        assertThrows(
                IllegalArgumentException.class, () -> MerakEngine.createAndStart(invalidQueue));
    }

    @Test
    void workRegistrationIsSealedBeforeRunTerminalIsPublished() throws Exception {
        var removeEntered = new CountDownLatch(1);
        var releaseRemoval = new CountDownLatch(1);
        var blockRemoval = new java.util.concurrent.atomic.AtomicBoolean();
        var entered = new CountDownLatch(1);
        var saved = new AtomicReference<MerakTaskContext>();
        var workers =
                new java.util.concurrent.ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new java.util.concurrent.ArrayBlockingQueue<>(8)) {
                    @Override
                    public boolean remove(Runnable task) {
                        if (blockRemoval.compareAndSet(true, false)) {
                            removeEntered.countDown();
                            await(releaseRemoval);
                        }
                        return super.remove(task);
                    }
                };
        try {
            var conf =
                    merak.RuntimeTestConfiguration.platformBuilder()
                            .workerThreads(1)
                            .queueCapacity(8)
                            .maxActiveJobs(2)
                            .workerExecutor(workers)
                            .build();
            try (var engine = MerakEngine.createAndStart(conf)) {
                try {
                    var handle =
                            engine.submit(
                                    job(
                                            context -> {
                                                saved.set(context);
                                                entered.countDown();
                                                new CountDownLatch(1).await();
                                            }));
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    blockRemoval.set(true);
                    handle.cancel();
                    assertTrue(removeEntered.await(5, TimeUnit.SECONDS));
                    assertEquals(RunState.RUNNING, handle.snapshot().orElseThrow().state());
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                    assertThrows(
                            java.util.concurrent.CancellationException.class,
                            () -> saved.get().onCancellation(() -> fail("Sealed scope")));
                    releaseRemoval.countDown();
                    assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                    assertEquals(RunState.CANCELLED, handle.snapshot().orElseThrow().state());
                } finally {
                    releaseRemoval.countDown();
                }
            }
        } finally {
            releaseRemoval.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new AssertionError("Latch timed out");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }
}
