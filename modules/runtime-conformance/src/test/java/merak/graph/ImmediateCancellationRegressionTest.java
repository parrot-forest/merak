package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.MerakJobResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.Arrays;
import java.util.stream.Collectors;
import static merak.graph.EngineTestSupport.job;
import static org.junit.jupiter.api.Assertions.*;

class ImmediateCancellationRegressionTest {
    @Test
    @Timeout(30)
    void cancelledJobsCannotLeaveAnInterruptibleWorkerBehind() throws Exception {
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(200)
                                .maxActiveJobs(200)
                                .build())) {
            for (int i = 0; i < 2000; i++) {
                var handle = engine.submit(job(context -> new CountDownLatch(1).await()));
                handle.cancel();
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while ((engine.runningTaskCount() != 0 || engine.queuedTaskCount() != 0)
                    && System.nanoTime() < deadline) Thread.sleep(5);
            assertEquals(0, engine.runningTaskCount(), () -> diagnostics(engine));
            assertEquals(0, engine.queuedTaskCount(), () -> diagnostics(engine));
            assertEquals(0, engine.activeJobCount());
        }
    }

    private String diagnostics(MerakEngine engine) {
        return "active="
                + engine.activeJobCount()
                + ",running="
                + engine.runningTaskCount()
                + ",queued="
                + engine.queuedTaskCount()
                + Thread.getAllStackTraces().entrySet().stream()
                        .filter(
                                entry ->
                                        entry.getKey()
                                                .getName()
                                                .startsWith(
                                                        merak.RuntimeTestConfiguration
                                                                .workerPrefix()))
                        .map(
                                entry ->
                                        "\n"
                                                + entry.getKey().getName()
                                                + Arrays.toString(entry.getValue()))
                        .collect(Collectors.joining());
    }
}
