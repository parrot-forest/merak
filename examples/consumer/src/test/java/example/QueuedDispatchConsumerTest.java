package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QueuedDispatchConsumerTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void installedJarClosesOrCancelsQueuedStaticWorkWithoutEnteringFactoriesOrClosingTheHostPool(
            boolean close) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var hostEntered = new CountDownLatch(1);
        var hostRelease = new CountDownLatch(1);
        var hostCalls = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8));
        var calls = new AtomicInteger();
        try {
            var host =
                    workers.submit(
                            () -> {
                                hostEntered.countDown();
                                assertTrue(hostRelease.await(8, TimeUnit.SECONDS));
                                hostCalls.incrementAndGet();
                                return true;
                            });
            assertTrue(hostEntered.await(5, TimeUnit.SECONDS));
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "queued",
                                    List.of(),
                                    () -> {
                                        calls.incrementAndGet();
                                        return new Task() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                calls.incrementAndGet();
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                calls.incrementAndGet();
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                calls.incrementAndGet();
                                            }
                                        };
                                    })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(
                            MerakConfigurator.builder()
                                    .workerThreads(1)
                                    .queueCapacity(8)
                                    .workerExecutor(workers)
                                    .closeTimeoutMillis(100)
                                    .build())) {
                var handle = engine.submit(MerakJob.of("consumer.queue", graph));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.queuedTaskCount() != 1) Thread.sleep(1);
                        });
                var queued = handle.nodeSnapshots().get("queued");
                assertEquals(NodeState.QUEUED, queued.state());
                assertEquals(1, queued.attemptsStarted());
                assertEquals(0, calls.get());
                if (close) engine.close();
                else assertTrue(handle.cancel());
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.CANCELLED, result.status());
                assertEquals(0, calls.get());
                assertFalse(workers.isShutdown());
                assertFalse(host.isDone());
                assertEquals(0, hostCalls.get());
                hostRelease.countDown();
                assertTrue(host.get(5, TimeUnit.SECONDS));
                assertTrue(workers.submit(() -> true).get(5, TimeUnit.SECONDS));
                assertEquals(1, hostCalls.get());
                assertEquals(0, calls.get());
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.activeJobCount() != 0
                                    || engine.queuedTaskCount() != 0
                                    || engine.runningTaskCount() != 0
                                    || engine.resourceStatistics().reservedNodeActors() != 0
                                    || engine.resourceStatistics().admittedNodes() != 0)
                                Thread.sleep(1);
                        });
                assertEquals(queued.identity(), handle.nodeSnapshots().get("queued").identity());
                assertEquals(1, handle.nodeSnapshots().get("queued").attemptsStarted());
            }
        } finally {
            hostRelease.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
