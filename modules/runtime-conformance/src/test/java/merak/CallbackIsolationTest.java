package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CallbackIsolationTest {
    private static MerakJob job(Task task) {
        return MerakJob.of(
                "callback_isolation",
                ActorAgentGraph.builder().node("node", List.of(), () -> task).build());
    }

    private static MerakConfigurator configuration(int callbacks, int publications) {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(2)
                .queueCapacity(16)
                .maxActiveJobs(8)
                .build()
                .toBuilder()
                .callbackThreads(1)
                .callbackQueueCapacity(callbacks)
                .completionThreads(1)
                .completionQueueCapacity(publications)
                .build();
    }

    private static void idle(MerakEngine engine) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (engine.observationStatistics().callbacks().reserved() != 0
                            || engine.observationStatistics().completions().reserved() != 0)
                        Thread.sleep(1);
                });
    }

    @Test
    void slowApiCallbackCannotBlockAwaitOrOtherResultsAndCapacityRejectsBeforeBusiness()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var effects = new AtomicInteger();
        var thread = new AtomicReference<String>();
        try (var engine = MerakEngine.createAndStart(configuration(1, 8))) {
            try {
                engine.submit(
                        job(context -> {}),
                        merak.api.RunOptions.builder()
                                .observer(
                                        (result, failure) -> {
                                            thread.set(Thread.currentThread().getName());
                                            entered.countDown();
                                            await(release);
                                        })
                                .build());
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(thread.get().startsWith("merak-callback-"));
                var handle = engine.submit(job(context -> context.setResult("value", 42)));
                assertEquals(42, handle.await().result().require("value", Integer.class));
                var result = handle.completion().toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertTrue(result.isSucceed());
                assertThrows(
                        RejectedExecutionException.class,
                        () ->
                                handle.completion()
                                        .thenAccept(value -> fail("No callback capacity")));
                var rejectedJob = job(context -> effects.incrementAndGet());
                assertThrows(
                        RejectedExecutionException.class,
                        () ->
                                engine.submit(
                                        rejectedJob,
                                        merak.api.RunOptions.builder()
                                                .observer(
                                                        (value, error) -> fail("Rejected callback"))
                                                .build()));
                assertEquals(0, effects.get());
                assertTrue(engine.submit(rejectedJob).await().isSucceed());
                assertEquals(1, effects.get());
                release.countDown();
                idle(engine);
                assertTrue(engine.observationStatistics().callbacks().rejected() >= 2);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void defaultFutureCallbacksAreIsolatedAndCannotOverrideCanonicalResult() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var taskEntered = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var thread = new AtomicReference<String>();
        try (var engine = MerakEngine.createAndStart(configuration(2, 8))) {
            try {
                var handle =
                        engine.submit(
                                job(
                                        context -> {
                                            taskEntered.countDown();
                                            taskRelease.await();
                                            context.setResult("value", 42);
                                        }));
                assertTrue(taskEntered.await(5, TimeUnit.SECONDS));
                var view = handle.completion().toCompletableFuture();
                var observed =
                        view.thenApply(
                                result -> {
                                    thread.set(Thread.currentThread().getName());
                                    entered.countDown();
                                    await(release);
                                    return result.status();
                                });
                taskRelease.countDown();
                assertTrue(handle.await().isSucceed());
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(thread.get().startsWith("merak-callback-"));
                assertTrue(view.get(2, TimeUnit.SECONDS).isSucceed());
                assertTrue(
                        engine.submit(job(context -> {}))
                                .completion()
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)
                                .isSucceed());
                var ownCopy = handle.completion().toCompletableFuture();
                ownCopy.obtrudeException(new IllegalStateException("caller mutation"));
                assertTrue(handle.await().isSucceed());
                assertEquals(
                        42,
                        handle.completion()
                                .toCompletableFuture()
                                .get()
                                .result()
                                .require("value", Integer.class));
                release.countDown();
                assertEquals(MerakJobResult.Status.SUCCEEDED, observed.get(5, TimeUnit.SECONDS));
                idle(engine);
            } finally {
                release.countDown();
                taskRelease.countDown();
            }
        }
    }

    @Test
    void blockedPublicationIsBoundedAndCanonicalResultRemainsAvailable() throws Exception {
        var taskEntered = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var effects = new AtomicInteger();
        var thread = new AtomicReference<String>();
        try (var engine = MerakEngine.createAndStart(configuration(2, 1))) {
            try {
                var handle =
                        engine.submit(
                                job(
                                        context -> {
                                            taskEntered.countDown();
                                            taskRelease.await();
                                        }));
                assertTrue(taskEntered.await(5, TimeUnit.SECONDS));
                var first = handle.completion().toCompletableFuture();
                assertThrows(RejectedExecutionException.class, handle::completion);
                var hostComposed =
                        CompletableFuture.allOf(first)
                                .thenRun(
                                        () -> {
                                            thread.set(Thread.currentThread().getName());
                                            blocked.countDown();
                                            await(release);
                                        });
                taskRelease.countDown();
                assertTrue(handle.await().isSucceed());
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                assertTrue(thread.get().startsWith("merak-completion-"));
                assertTrue(first.get().isSucceed());
                assertTrue(
                        handle.completion().toCompletableFuture().get().isSucceed(),
                        "已完成内部结果可再读取，不依赖阻塞的发布线程");
                assertThrows(
                        RejectedExecutionException.class,
                        () -> engine.submit(job(context -> effects.incrementAndGet())));
                assertEquals(0, effects.get());
                assertEquals(0, engine.activeJobCount());
                release.countDown();
                hostComposed.get(5, TimeUnit.SECONDS);
                idle(engine);
                assertTrue(
                        engine.submit(job(context -> effects.incrementAndGet()))
                                .completion()
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)
                                .isSucceed());
                assertEquals(1, effects.get());
            } finally {
                release.countDown();
                taskRelease.countDown();
            }
        }
    }

    @Test
    void futureAndCallbackApiCanCloseEngineWithoutWaitingForTheirOwnThreads() throws Exception {
        for (boolean api : new boolean[] {false, true}) {
            var engine = MerakEngine.createAndStart(configuration(4, 4));
            try {
                var done = new CompletableFuture<Boolean>();
                if (api)
                    engine.submit(
                            job(context -> {}),
                            merak.api.RunOptions.builder()
                                    .observer(
                                            (result, failure) -> {
                                                engine.close();
                                                done.complete(result.isSucceed());
                                            })
                                    .build());
                else
                    engine.submit(job(context -> {}))
                            .completion()
                            .toCompletableFuture()
                            .thenAccept(
                                    result -> {
                                        engine.close();
                                        done.complete(result.isSucceed());
                                    });
                assertTrue(done.get(3, TimeUnit.SECONDS));
                assertTrue(engine.isClosed());
            } finally {
                engine.close();
            }
        }
    }

    @Test
    void callbackAndFailureHandlerAreBothIsolatedAndDoNotRewriteSuccessfulResult()
            throws Exception {
        var handled = new CountDownLatch(1);
        var thread = new AtomicReference<String>();
        try (var engine = MerakEngine.createAndStart(configuration(2, 4))) {
            engine.submit(
                    job(context -> context.setResult("value", 42)),
                    RunOptions.builder()
                            .observer(
                                    new RunObserver() {
                                        @Override
                                        public void onCompletion(
                                                MerakJobResult result, Throwable failure) {
                                            assertTrue(result.isSucceed());
                                            assertEquals(
                                                    42,
                                                    result.result()
                                                            .require("value", Integer.class));
                                            throw new IllegalArgumentException("callback");
                                        }

                                        @Override
                                        public void onFailure(Throwable failure) {
                                            assertInstanceOf(CompletionException.class, failure);
                                            assertInstanceOf(
                                                    IllegalArgumentException.class,
                                                    failure.getCause());
                                            thread.set(Thread.currentThread().getName());
                                            handled.countDown();
                                        }
                                    })
                            .build());
            assertTrue(handled.await(5, TimeUnit.SECONDS));
            idle(engine);
            assertTrue(thread.get().startsWith("merak-callback-"));
            assertEquals(1, engine.metrics().callbackFailures());
            assertEquals(1, engine.metrics().terminalCounts().get(MerakJobResult.Status.SUCCEEDED));
        }
    }

    @Test
    void callbackClosePreservesCompletedReadsAndLateDefaultRegistrationRejectsExplicitly()
            throws Exception {
        var engine = MerakEngine.createAndStart(configuration(2, 4));
        var host = Executors.newSingleThreadExecutor(r -> new Thread(r, "host-after-close"));
        try {
            var handle = engine.submit(job(context -> context.setResult("value", 42)));
            assertTrue(handle.await().isSucceed());
            engine.close();
            var view = handle.completion().toCompletableFuture();
            assertTrue(view.get(2, TimeUnit.SECONDS).isSucceed());
            assertTrue(handle.completion().toCompletableFuture().get().isSucceed());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> view.thenAccept(result -> fail("Dispatcher closed")));
            assertEquals(
                    "host-after-close",
                    view.thenApplyAsync(result -> Thread.currentThread().getName(), host)
                            .get(5, TimeUnit.SECONDS));
        } finally {
            engine.close();
            host.shutdownNow();
            assertTrue(host.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void registeredExternalContinuationSurvivesCloseWithoutKeepingIdleThreadsAlive()
            throws Exception {
        var external = new CompletableFuture<Integer>();
        var composed = new CountDownLatch(1);
        var originalThread = new AtomicReference<String>();
        var engine =
                MerakEngine.createAndStart(
                        configuration(4, 4).toBuilder().closeTimeoutMillis(1000).build());
        try {
            var waiting =
                    engine.submit(job(context -> {}))
                            .completion()
                            .toCompletableFuture()
                            .thenCompose(
                                    result -> {
                                        originalThread.set(Thread.currentThread().getName());
                                        composed.countDown();
                                        return external;
                                    });
            var delivered =
                    waiting.thenApply(
                            value -> {
                                assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("merak-callback-"));
                                return value + 1;
                            });
            assertTrue(composed.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.observationStatistics().callbacks().reserved() != 1)
                            Thread.sleep(1);
                    });
            engine.close();
            assertTrue(engine.isClosed());
            assertFalse(delivered.isDone());
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (Thread.getAllStackTraces().keySet().stream()
                                .anyMatch(thread -> thread.getName().equals(originalThread.get())))
                            Thread.sleep(2);
                    });
            external.complete(41);
            assertEquals(42, delivered.get(5, TimeUnit.SECONDS));
            idle(engine);
        } finally {
            external.complete(41);
            engine.close();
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
