package merak;

import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class TimerCleanupTest {
    @Test
    void aPreviousRunsTimerDoesNotAffectAReusedJob() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var runs = new java.util.concurrent.atomic.AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "node",
                                List.of(),
                                () ->
                                        ctx -> {
                                            if (runs.incrementAndGet() == 2) {
                                                entered.countDown();
                                                release.await();
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build())) {
            var job = MerakJob.of("reused", graph).withTimeout(Duration.ofMillis(300));
            assertTrue(engine.submit(job).await().isSucceed());
            var second = engine.submit(job.withTimeout(Duration.ofSeconds(5)));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertThrows(
                    TimeoutException.class,
                    () ->
                            second.completion()
                                    .toCompletableFuture()
                                    .get(400, TimeUnit.MILLISECONDS));
            release.countDown();
            assertTrue(second.await().isSucceed());
        } finally {
            release.countDown();
        }
    }

    @Test
    void closingAnIdleEngineRetainsTheCallersInterruptFlagAndIsIdempotent() {
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(8)
                                .maxActiveJobs(2)
                                .build());
        try {
            Thread.currentThread().interrupt();
            engine.close();
            assertTrue(Thread.currentThread().isInterrupted());
            engine.close();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            engine.close();
        }
        assertEquals(0, engine.activeJobCount());
        assertEquals(0, engine.materializedNodeCount());
    }
}
