package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class SubmissionLifecycleTest {
    private final ExtensionRegistry registry = new ExtensionRegistry();

    @Test
    void closingDuringCompilationCancelsAcceptedRunAndReleasesJobMarker() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        registry.registerParser(
                "blocked_lifecycle_parser",
                (dsl, extensions) -> {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS))
                            throw new IllegalStateException("test parser not released");
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(failure);
                    }
                    return dsl.getDag();
                });
        var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.defaultConf().toBuilder().extensions(registry).build());
        MerakJob job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 1);
        job.setDslParserType("blocked_lifecycle_parser");
        try {
            var submitted = engine.submit(job);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(RunState.COMPILING, submitted.snapshot().orElseThrow().state());
            engine.close();
            release.countDown();
            assertEquals(
                    MerakJobResult.Status.CANCELLED,
                    submitted.completion().toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            assertEquals(RunState.CANCELLED, submitted.snapshot().orElseThrow().state());
            assertEquals(0, engine.activeJobCount());
            assertTrue(job.tryBeginRun(), "关闭拒绝仍释放运行标记");
            job.endRun();
        } finally {
            release.countDown();
            engine.close();
        }
    }

    @Test
    void completionCallbacksCanImmediatelyResubmitSameJob() throws Exception {
        AtomicInteger count = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "count",
                                List.of(),
                                () -> context -> context.setResult("n", count.incrementAndGet()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.defaultConf().toBuilder().extensions(registry).build())) {
            var job = MerakJob.of("reuse", graph);
            var ids = new HashSet<java.util.UUID>();
            var chain = engine.submit(job).completion().toCompletableFuture();
            for (int index = 1; index <= 100; index++) {
                final int expected = index;
                chain =
                        chain.thenApply(
                                result -> {
                                    assertTrue(result.isSucceed());
                                    assertEquals(
                                            expected,
                                            result.result().get("n", Integer.class).get());
                                    assertTrue(ids.add(result.jobId()));
                                    return result;
                                });
                if (index < 100)
                    chain =
                            chain.thenCompose(
                                    result ->
                                            engine.submit(job).completion().toCompletableFuture());
            }
            assertEquals(
                    100, chain.get(10, TimeUnit.SECONDS).result().get("n", Integer.class).get());
            assertEquals(100, ids.size());
        }
    }

    @Test
    void concurrentSubmissionOfOneMutableJobIsRejected() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            release.await();
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.defaultConf().toBuilder().extensions(registry).build())) {
            var job = MerakJob.of("concurrent", graph).withTimeout(Duration.ZERO);
            var handle = engine.submit(job);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertThrows(IllegalStateException.class, () -> engine.submit(job));
            } finally {
                release.countDown();
            }
            assertTrue(handle.await().isSucceed());
            assertTrue(engine.submit(job).await().isSucceed());
        }
    }
}
