package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.MerakJob;
import merak.api.Task;
import merak.graph.ActorAgentGraph;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

final class EngineTestSupport {
    private EngineTestSupport() {}

    static MerakJob job(Task task) {
        return job(() -> task);
    }

    static MerakJob job(Supplier<? extends Task> factory) {
        return MerakJob.of(
                        "test", ActorAgentGraph.builder().node("task", List.of(), factory).build())
                .withTimeout(Duration.ofSeconds(5));
    }

    static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(5, TimeUnit.SECONDS), "Timed out waiting for test synchronization");
    }

    static void eventually(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), "Condition did not become true");
    }

    static void idle(MerakEngine engine) throws InterruptedException {
        eventually(
                () ->
                        engine.activeJobCount() == 0
                                && engine.runningTaskCount() == 0
                                && engine.queuedTaskCount() == 0);
    }
}
