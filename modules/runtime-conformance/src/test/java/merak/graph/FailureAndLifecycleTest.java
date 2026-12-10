package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static merak.graph.EngineTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class FailureAndLifecycleTest {
    @ParameterizedTest
    @ValueSource(strings = {"factory", "nullFactory", "pre", "execute", "post", "error"})
    void taskFailuresCompleteJobAndSuppressDependents(String phase) throws Exception {
        AtomicBoolean downstream = new AtomicBoolean();
        RuntimeException failure = new RuntimeException(phase);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "bad",
                                List.of(),
                                () -> {
                                    if (phase.equals("factory")) throw failure;
                                    if (phase.equals("nullFactory")) return null;
                                    return new Task() {
                                        @Override
                                        public boolean preExecute(MerakTaskContext context) {
                                            if (phase.equals("pre")) throw failure;
                                            return true;
                                        }

                                        @Override
                                        public void execute(MerakTaskContext context) {
                                            if (phase.equals("execute")) throw failure;
                                            if (phase.equals("error"))
                                                throw new AssertionError("failure");
                                        }

                                        @Override
                                        public void postExecute(MerakTaskContext context) {
                                            if (phase.equals("post")) throw failure;
                                        }
                                    };
                                })
                        .node("dependent", List.of("bad"), () -> context -> downstream.set(true))
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("failure", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertTrue(result.isFailed());
            assertNotNull(result.cause());
            assertFalse(downstream.get());
            idle(engine);
            assertTrue(engine.submit(job(context -> {})).await().isSucceed());
        }
    }

    @Test
    void preservesExecuteFailureAndSuppressesPostFailure() throws Exception {
        Exception original = new Exception("execute");
        Exception suppressed = new Exception("post");
        Task task =
                new Task() {
                    @Override
                    public void execute(MerakTaskContext context) throws Exception {
                        throw original;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) throws Exception {
                        throw suppressed;
                    }
                };
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(job(task)).await();
            assertSame(original, result.cause());
            assertArrayEquals(new Throwable[] {suppressed}, result.cause().getSuppressed());
        }
    }

    @Test
    void failuresKeepCompletedPredecessorResults() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "first",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("x", 1);
                                            context.setOutput("x", 2);
                                        })
                        .node(
                                "second",
                                List.of("first"),
                                () ->
                                        context -> {
                                            throw new IllegalStateException("stop");
                                        })
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("partial", graph)).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertEquals(1, result.result().require("x", Integer.class));
            assertEquals(2, result.outputs().get("first").require("x", Integer.class));
            assertEquals(1, result.outputs().size());
        }
    }

    @Test
    void deadlineInterruptsWorkAndFreesCapacity() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(10)
                                .maxActiveJobs(1)
                                .build())) {
            var handle =
                    engine.submit(
                            job(context -> {
                                        started.countDown();
                                        try {
                                            new CountDownLatch(1).await();
                                        } catch (InterruptedException e) {
                                            interrupted.countDown();
                                            throw e;
                                        }
                                    })
                                    .withTimeout(Duration.ofMillis(400)));
            await(started);
            var result = handle.await();
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertInstanceOf(java.util.concurrent.TimeoutException.class, result.cause());
            await(interrupted);
            idle(engine);
            assertTrue(engine.submit(job(context -> {})).await().isSucceed());
        }
    }

    @Test
    void explicitCancelInterruptsWorkAndCompletesOnlyOnce() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        AtomicInteger callbacks = new AtomicInteger();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            JobHandle handle =
                    engine.submit(
                            job(context -> {
                                        started.countDown();
                                        try {
                                            new CountDownLatch(1).await();
                                        } catch (InterruptedException e) {
                                            interrupted.countDown();
                                            throw e;
                                        }
                                    })
                                    .withTimeout(Duration.ZERO));
            var callback =
                    handle.completion()
                            .thenAccept(result -> callbacks.incrementAndGet())
                            .toCompletableFuture();
            await(started);
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(handle.id(), result.jobId());
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            assertInstanceOf(CancellationException.class, result.cause());
            await(interrupted);
            callback.get();
            assertEquals(1, callbacks.get());
            assertFalse(handle.cancel());
            assertFalse(engine.cancel(UUID.randomUUID()));
            idle(engine);
        }
    }

    @Test
    void immediateCancelBeforeNodeStartsStillCompletes() throws Exception {
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(200)
                                .maxActiveJobs(200)
                                .build())) {
            for (int i = 0; i < 50; i++) {
                JobHandle handle = engine.submit(job(context -> new CountDownLatch(1).await()));
                handle.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            }
            idle(engine);
        }
    }

    @Test
    void cancellingQueuedTaskRemovesItWithoutRunningUserCode() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean ran = new AtomicBoolean();
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(2)
                                .maxActiveJobs(10)
                                .build())) {
            JobHandle blocker =
                    engine.submit(
                            job(
                                    context -> {
                                        started.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            await(started);
            JobHandle queued = engine.submit(job(context -> ran.set(true)));
            eventually(() -> engine.queuedTaskCount() == 1);
            queued.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, queued.await().status());
            eventually(() -> engine.queuedTaskCount() == 0);
            assertFalse(ran.get());
            blocker.cancel();
            blocker.await();
            idle(engine);
        }
    }

    @Test
    void boundedWorkerQueueRejectsExcessWorkAsFailedResult() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(10)
                                .build())) {
            JobHandle blocker =
                    engine.submit(
                            job(
                                    context -> {
                                        started.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            await(started);
            JobHandle queued = engine.submit(job(context -> {}));
            eventually(() -> engine.queuedTaskCount() == 1);
            var failed =
                    engine.submit(job(context -> fail("Rejected task must not execute"))).await();
            assertEquals(MerakJobResult.Status.FAILED, failed.status());
            assertInstanceOf(RejectedExecutionException.class, failed.cause());
            blocker.cancel();
            assertEquals(MerakJobResult.Status.CANCELLED, blocker.await().status());
            assertTrue(queued.await().isSucceed());
            idle(engine);
        }
    }

    @Test
    void admissionLimitRejectsUntilCurrentJobCompletes() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(2)
                                .maxActiveJobs(1)
                                .build())) {
            JobHandle blocker =
                    engine.submit(
                            job(
                                    context -> {
                                        started.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            await(started);
            assertThrows(RejectedExecutionException.class, () -> engine.submit(job(context -> {})));
            blocker.cancel();
            blocker.await();
            idle(engine);
            assertTrue(engine.submit(job(context -> {})).await().isSucceed());
        }
    }

    @Test
    void closeCancelsRunningAndQueuedJobsAndRejectsSubmissions() throws Exception {
        MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(20)
                                .maxActiveJobs(20)
                                .build());
        CountDownLatch started = new CountDownLatch(1);
        JobHandle running =
                engine.submit(
                        job(
                                context -> {
                                    started.countDown();
                                    new CountDownLatch(1).await();
                                }));
        await(started);
        JobHandle queued = engine.submit(job(context -> {}));
        engine.close();
        assertTrue(engine.isClosed());
        assertEquals(MerakJobResult.Status.CANCELLED, running.await().status());
        assertEquals(MerakJobResult.Status.CANCELLED, queued.await().status());
        assertEquals(0, engine.activeJobCount());
        assertEquals(0, engine.runningTaskCount());
        assertFalse(engine.cancel(running.id()));
        assertThrows(IllegalStateException.class, () -> engine.submit(job(context -> {})));
        engine.close();
    }

    @Test
    void interruptedSynchronousCallerCancelsJobAndRetainsInterruptStatus() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean retained = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            Thread caller =
                    new Thread(
                            () -> {
                                try {
                                    engine.submit(
                                                    job(
                                                            context -> {
                                                                started.countDown();
                                                                new CountDownLatch(1).await();
                                                            }))
                                            .await();
                                } catch (InterruptedException e) {
                                    retained.set(Thread.currentThread().isInterrupted());
                                } catch (Throwable e) {
                                    failure.set(e);
                                }
                            });
            caller.start();
            await(started);
            caller.interrupt();
            caller.join(5000);
            assertFalse(caller.isAlive());
            assertNull(failure.get());
            assertTrue(retained.get());
            idle(engine);
        }
    }

    @Test
    void completionViewsCannotOverrideEngineResult() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            JobHandle handle =
                    engine.submit(
                            job(
                                    context -> {
                                        started.countDown();
                                        await(release);
                                    }));
            await(started);
            var external = handle.completion().toCompletableFuture();
            external.cancel(true);
            assertEquals(1, engine.activeJobCount());
            release.countDown();
            assertTrue(handle.await().isSucceed());
        } finally {
            release.countDown();
        }
    }

    @Test
    void validatesJobAndEngineConfiguration() {
        var graph = ActorAgentGraph.builder().node("node", List.of(), () -> context -> {}).build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(0)
                                .queueCapacity(1)
                                .maxActiveJobs(1)
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(0)
                                .maxActiveJobs(1)
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(1)
                                .maxActiveJobs(0)
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () -> new MerakJob(" ", graph, Values.empty(), Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> new MerakJob(null, graph, Values.empty(), Duration.ZERO));
        assertThrows(NullPointerException.class, () -> MerakJob.of("job", null));
        assertThrows(
                NullPointerException.class, () -> MerakJob.of("job", graph).withParameters(null));
        assertThrows(NullPointerException.class, () -> MerakJob.of("job", graph).withTimeout(null));
        assertThrows(
                IllegalArgumentException.class,
                () -> MerakJob.of("job", graph).withTimeout(Duration.ofNanos(-1)));
        var overflow =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MerakJob.of("job", graph)
                                        .withTimeout(Duration.ofSeconds(Long.MAX_VALUE)));
        assertInstanceOf(ArithmeticException.class, overflow.getCause());
        assertThrows(NullPointerException.class, () -> MerakEngine.createAndStart(null));
        assertNotSame(
                merak.RuntimeTestConfiguration.builder().build(),
                merak.RuntimeTestConfiguration.builder().build());
    }

    @Test
    void invalidSubmissionsDoNotConsumeCapacity() throws Exception {
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertThrows(NullPointerException.class, () -> engine.submit(null));
            assertThrows(NullPointerException.class, () -> engine.cancel(null));
            assertEquals(0, engine.activeJobCount());
            assertTrue(engine.submit(job(context -> {})).await().isSucceed());
        }
    }

    @Test
    void deadlineCanExpireBeforeActivationWithoutExecutingTask() throws Exception {
        AtomicBoolean ran = new AtomicBoolean();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(job(context -> ran.set(true)).withTimeout(Duration.ofNanos(1)))
                            .await();
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertFalse(ran.get());
            idle(engine);
        }
    }
}
