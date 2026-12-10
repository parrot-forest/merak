package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ResourceOwnershipTest {
    private final ExtensionRegistry registry = new ExtensionRegistry();

    private static ThreadPoolExecutor pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8));
    }

    private static void ignoreInterrupts(CountDownLatch release, CountDownLatch interrupted) {
        while (release.getCount() != 0) {
            try {
                release.await();
            } catch (InterruptedException ignored) {
                interrupted.countDown();
            }
        }
    }

    private static MerakJob simple() {
        return MerakJob.of(
                "simple",
                ActorAgentGraph.builder().node("node", List.of(), () -> context -> {}).build());
    }

    @Test
    void borrowedWorkerAndCompilerKeepHostWorkAndRemainUsableAfterClose() throws Exception {
        var workers = pool();
        var compilers = pool();
        var release = new CountDownLatch(1);
        var started = new CountDownLatch(2);
        var interrupted = new CountDownLatch(2);
        var conf =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(8)
                        .maxActiveJobs(2)
                        .build()
                        .toBuilder()
                        .compilerThreads(1)
                        .compilerQueueCapacity(8)
                        .workerExecutor(workers)
                        .compilerExecutor(compilers)
                        .build();
        try {
            for (var executor : List.of(workers, compilers))
                executor.submit(
                        () -> {
                            started.countDown();
                            ignoreInterrupts(release, interrupted);
                        });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            try (var engine =
                    MerakEngine.createAndStart(conf.toBuilder().extensions(registry).build())) {
                assertEquals(0, engine.runningTaskCount());
                assertEquals(0, engine.runningCompilationCount());
                var handle = engine.submit(simple());
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.queuedCompilationCount() != 1) Thread.sleep(1);
                        });
                engine.close();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertEquals(0, engine.activeJobCount());
                assertEquals(0, engine.queuedCompilationCount());
                assertEquals(0, engine.runningTaskCount());
                assertEquals(0, engine.runningCompilationCount());
            }
            assertFalse(workers.isShutdown());
            assertFalse(compilers.isShutdown());
            assertEquals(2, interrupted.getCount());
            release.countDown();
            assertEquals(42, workers.submit(() -> 42).get(5, TimeUnit.SECONDS));
            assertEquals(43, compilers.submit(() -> 43).get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            workers.shutdownNow();
            compilers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compilers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void closeUsesOneBudgetAcrossOwnedWorkerAndCompilerThatIgnoreInterrupts() throws Exception {
        var release = new CountDownLatch(1);
        var workerStarted = new CountDownLatch(1);
        var compilerStarted = new CountDownLatch(1);
        var interrupted = new CountDownLatch(2);
        String parser = "close_budget_" + UUID.randomUUID();
        registry.registerParser(
                parser,
                (dsl, extensions) -> {
                    compilerStarted.countDown();
                    ignoreInterrupts(release, interrupted);
                    return dsl.getDag();
                });
        var conf =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(8)
                        .maxActiveJobs(4)
                        .closeTimeoutMillis(800)
                        .build();
        var engine = MerakEngine.createAndStart(conf.toBuilder().extensions(registry).build());
        try {
            var compiling = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 1);
            compiling.setDslParserType(parser);
            var first = engine.submit(compiling);
            assertTrue(compilerStarted.await(5, TimeUnit.SECONDS));
            var second =
                    engine.submit(
                            MerakJob.of(
                                    "worker",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "node",
                                                    List.of(),
                                                    () ->
                                                            context -> {
                                                                workerStarted.countDown();
                                                                ignoreInterrupts(
                                                                        release, interrupted);
                                                            })
                                            .build()));
            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            long started = System.nanoTime();
            engine.close();
            long elapsed = System.nanoTime() - started;
            assertTrue(elapsed < Duration.ofSeconds(3).toNanos(), "关闭不能分别对每个池重置等待预算");
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(MerakJobResult.Status.CANCELLED, first.await().status());
            assertEquals(MerakJobResult.Status.CANCELLED, second.await().status());
            assertEquals(1, engine.runningTaskCount());
            assertEquals(1, engine.runningCompilationCount());
            release.countDown();
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.runningTaskCount() != 0
                                || engine.runningCompilationCount() != 0) Thread.sleep(1);
                    });
            engine.close();
        } finally {
            release.countDown();
            engine.close();
        }
    }

    @Test
    void invalidBorrowedPoolsAndCloseBudgetsAreRejectedBeforeStartup() {
        var valid = pool();
        var unbounded =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        try {
            var base =
                    merak.RuntimeTestConfiguration.platformBuilder()
                            .workerThreads(1)
                            .queueCapacity(8)
                            .maxActiveJobs(2)
                            .build();
            for (long budget : new long[] {0, -1, Long.MAX_VALUE})
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MerakEngine.createAndStart(
                                        base.toBuilder()
                                                .closeTimeoutMillis(budget)
                                                .build()
                                                .toBuilder()
                                                .extensions(registry)
                                                .build()));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MerakEngine.createAndStart(
                                    base.toBuilder().workerExecutor(unbounded).build().toBuilder()
                                            .extensions(registry)
                                            .build()));
            valid.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MerakEngine.createAndStart(
                                    base.toBuilder().workerExecutor(valid).build().toBuilder()
                                            .extensions(registry)
                                            .build()));
            valid.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MerakEngine.createAndStart(
                                    base.toBuilder()
                                            .workerThreads(2)
                                            .workerExecutor(valid)
                                            .build()
                                            .toBuilder()
                                            .extensions(registry)
                                            .build()));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MerakEngine.createAndStart(
                                    base.toBuilder()
                                            .compilerThreads(1)
                                            .compilerQueueCapacity(8)
                                            .workerExecutor(valid)
                                            .compilerExecutor(valid)
                                            .build()
                                            .toBuilder()
                                            .extensions(registry)
                                            .build()));
            valid.shutdown();
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MerakEngine.createAndStart(
                                    base.toBuilder().workerExecutor(valid).build().toBuilder()
                                            .extensions(registry)
                                            .build()));
        } finally {
            valid.shutdownNow();
            unbounded.shutdownNow();
        }
    }
}
