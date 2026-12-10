package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CompilationLifecycleTest {
    private final ExtensionRegistry registry = new ExtensionRegistry();

    private static MerakConfigurator configuration(int active) {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(1)
                .queueCapacity(8)
                .maxActiveJobs(active)
                .build()
                .toBuilder()
                .compilerThreads(1)
                .compilerQueueCapacity(1)
                .build();
    }

    private static MerakJob plain(AtomicInteger effects) {
        return MerakJob.of(
                "plain",
                ActorAgentGraph.builder()
                        .node("effect", List.of(), () -> context -> effects.incrementAndGet())
                        .build());
    }

    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    private static void ignoreInterrupts(CountDownLatch release, CountDownLatch interrupted) {
        boolean observed = false;
        while (release.getCount() != 0) {
            try {
                release.await();
            } catch (InterruptedException ignored) {
                observed = true;
                interrupted.countDown();
            }
        }
        if (observed) Thread.currentThread().interrupt();
    }

    @Test
    void timeoutFencesLateCompilerAndQueueCancellationReleasesBoundedCapacity() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        String parser = "late_compiler_" + UUID.randomUUID();
        registry.registerParser(
                parser,
                (dsl, extensions) -> {
                    entered.countDown();
                    ignoreInterrupts(release, interrupted);
                    return dsl.getDag();
                });
        var effects = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration(4).toBuilder().extensions(registry).build())) {
            var job =
                    MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 21)
                            .withTimeout(Duration.ofMillis(500));
            job.setDslParserType(parser);
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var compiling = handle.snapshot().orElseThrow();
            assertEquals(RunState.COMPILING, compiling.state());
            assertEquals(1, engine.activeJobCount());
            assertEquals(0, engine.materializedNodeCount());
            var result = handle.completion().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertTrue(result.elapsed().compareTo(Duration.ofMillis(500)) >= 0);
            assertEquals(RunState.TIMED_OUT, handle.snapshot().orElseThrow().state());
            assertEquals(RunState.COMPILING, compiling.state());
            assertEquals(0, engine.activeJobCount());
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(1, engine.runningCompilationCount());
            assertEquals(0, handle.identitySnapshot().orElseThrow().acceptedCompletions());

            var queued = engine.submit(plain(effects));
            eventually(() -> engine.queuedCompilationCount() == 1);
            assertEquals(RunState.COMPILING, queued.snapshot().orElseThrow().state());
            var rejected =
                    engine.submit(plain(effects))
                            .completion()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.FAILED, rejected.status());
            assertInstanceOf(RejectedExecutionException.class, rejected.cause());
            assertTrue(queued.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, queued.await().status());
            assertEquals(0, engine.queuedCompilationCount());
            assertEquals(0, effects.get());
            release.countDown();
            eventually(() -> engine.runningCompilationCount() == 0);
            assertEquals(0, engine.metrics().nodesStarted());
            assertEquals(0, engine.materializedNodeCount());
            assertEquals(RunState.TIMED_OUT, handle.snapshot().orElseThrow().state());
            assertTrue(engine.submit(plain(effects)).await().isSucceed());
            assertEquals(1, effects.get());
            job.setDslParserType("default_dsl_parser");
            assertTrue(engine.submit(job).await().isSucceed(), "超时释放原Job标记，迟到编译不能重新占用它");
        } finally {
            release.countDown();
        }
    }

    @Test
    void activeQuotaIncludesCompilationAndCancelFencesLateResult() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        String parser = "quota_compiler_" + UUID.randomUUID();
        registry.registerParser(
                parser,
                (dsl, extensions) -> {
                    entered.countDown();
                    ignoreInterrupts(release, interrupted);
                    return dsl.getDag();
                });
        var effects = new AtomicInteger();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration(1).toBuilder().extensions(registry).build())) {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 1);
            job.setDslParserType(parser);
            var handle = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertThrows(RejectedExecutionException.class, () -> engine.submit(plain(effects)));
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertEquals(0, engine.activeJobCount());
            var next = engine.submit(plain(effects));
            eventually(() -> engine.queuedCompilationCount() == 1);
            release.countDown();
            assertTrue(next.await().isSucceed());
            assertEquals(1, effects.get());
            assertEquals(1, engine.metrics().nodesStarted());
            assertEquals(RunState.CANCELLED, handle.snapshot().orElseThrow().state());
        } finally {
            release.countDown();
        }
    }

    @Test
    void parserErrorIsOneFailedResultAndDoesNotPoisonCompilerThreadOrJobMarker() throws Exception {
        String parser = "error_compiler_" + UUID.randomUUID();
        var failure = new AssertionError("parser failure");
        registry.registerParser(
                parser,
                (dsl, extensions) -> {
                    throw failure;
                });
        try (var engine =
                MerakEngine.createAndStart(
                        configuration(2).toBuilder().extensions(registry).build())) {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 2);
            job.setDslParserType(parser);
            var handle = engine.submit(job);
            var result = handle.await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertSame(failure, result.cause());
            assertEquals(RunState.FAILED, handle.snapshot().orElseThrow().state());
            assertEquals(0, engine.activeJobCount());
            job.setDslParserType("default_dsl_parser");
            assertEquals(4, engine.submit(job).await().result().get("answer", Integer.class).get());
        }
    }

    @Test
    void submissionCopiesParametersBeforeAsynchronousParserRuns() throws Exception {
        String parser = "snapshot_compiler_" + UUID.randomUUID();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        registry.registerParser(
                parser,
                (dsl, extensions) -> {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS))
                            throw new AssertionError("not released");
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                    return dsl.getDag();
                });
        try (var engine =
                MerakEngine.createAndStart(
                        configuration(2).toBuilder().extensions(registry).build())) {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 21);
            job.setDslParserType(parser);
            var handle = engine.submit(job);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                job.setParamInteger("n", 99);
                job.setJobName("changed");
                release.countDown();
                var result = handle.await();
                assertTrue(result.isSucceed());
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals("migration_job", result.name());
                assertEquals(RunState.SUCCEEDED, handle.snapshot().orElseThrow().state());
                assertEquals(3, handle.snapshot().orElseThrow().transitionCount());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void invalidCompilerLimitsAreRejectedBeforeCreatingRuntime() {
        var invalid = configuration(1).toBuilder().compilerThreads(0).build();
        assertThrows(
                IllegalArgumentException.class,
                () -> MerakEngine.createAndStart(invalid.toBuilder().extensions(registry).build()));
        var invalidQueue = configuration(1).toBuilder().compilerQueueCapacity(0).build();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakEngine.createAndStart(
                                invalidQueue.toBuilder().extensions(registry).build()));
    }
}
