package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class EventObservationTest {
    private static MerakJob job(Task task) {
        return MerakJob.of(
                "events", ActorAgentGraph.builder().node("node", List.of(), () -> task).build());
    }

    private static MerakConfigurator configuration(int history, int observers, int buffer) {
        return merak.RuntimeTestConfiguration.builder()
                .workerThreads(2)
                .queueCapacity(64)
                .maxActiveJobs(8)
                .build()
                .toBuilder()
                .observerThreads(1)
                .observerQueueCapacity(observers)
                .eventHistoryCapacity(history)
                .observerBufferCapacity(buffer)
                .build();
    }

    private static void ended(EventSubscription subscription) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (!subscription.isClosed()) Thread.sleep(1);
                });
    }

    @Test
    void realRunReplaysThenDeliversLifecycleAndNodeEventsWithOneProtocolSequence()
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var delivered = new CopyOnWriteArrayList<RunEvent>();
        try (var engine = MerakEngine.createAndStart(configuration(128, 8, 128))) {
            try {
                var handle =
                        engine.submit(
                                job(
                                        context -> {
                                            entered.countDown();
                                            release.await();
                                            context.setResult("value", 42);
                                        }));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var before = handle.events();
                assertFalse(before.terminal());
                var subscription =
                        handle.observe(
                                event -> {
                                    assertTrue(
                                            Thread.currentThread()
                                                    .getName()
                                                    .startsWith("merak-observer-"));
                                    delivered.add(event);
                                });
                release.countDown();
                assertEquals(42, handle.await().result().require("value", Integer.class));
                ended(subscription);
                var snapshot = handle.events();
                assertTrue(snapshot.terminal());
                assertEquals(snapshot.events(), delivered);
                assertEquals(0, snapshot.droppedDeliveries());
                assertEquals(
                        List.of("ACCEPTED", "COMPILING", "RUNNING", "SUCCEEDED"),
                        delivered.stream()
                                .filter(e -> e.kind() == RunEvent.Kind.RUN_STATE)
                                .map(RunEvent::state)
                                .toList());
                assertEquals(
                        List.of("READY", "QUEUED", "RUNNING", "SUCCEEDED"),
                        delivered.stream()
                                .filter(e -> e.kind() == RunEvent.Kind.NODE_STATE)
                                .map(RunEvent::state)
                                .toList());
                for (int i = 0; i < delivered.size(); i++) {
                    assertEquals(i + 1L, delivered.get(i).sequence());
                    assertEquals(handle.id(), delivered.get(i).runId());
                }
                assertEquals(
                        snapshot.lastSequence(),
                        handle.identitySnapshot().orElseThrow().lastSequence());
                assertFalse(before.terminal());
                assertTrue(before.events().size() < snapshot.events().size());
                assertThrows(UnsupportedOperationException.class, () -> snapshot.events().clear());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void blockedObserverDropsOldestWithinBoundsWithoutBlockingResultsOrCallbacks()
            throws Exception {
        var taskEntered = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var observerEntered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var delivered = new CopyOnWriteArrayList<RunEvent>();
        var first = new AtomicBoolean(true);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "root",
                                List.of(),
                                () ->
                                        context -> {
                                            taskEntered.countDown();
                                            taskRelease.await();
                                        });
        for (int i = 1; i < 30; i++) {
            int value = i;
            graph.node(
                    "node" + i,
                    List.of(i == 1 ? "root" : "node" + (i - 1)),
                    () -> context -> context.setResult("value", value));
        }
        try (var engine = MerakEngine.createAndStart(configuration(5, 1, 2))) {
            try {
                var handle = engine.submit(MerakJob.of("bounded_events", graph.build()));
                assertTrue(taskEntered.await(5, TimeUnit.SECONDS));
                var subscription =
                        handle.observe(
                                event -> {
                                    delivered.add(event);
                                    if (first.compareAndSet(true, false)) {
                                        observerEntered.countDown();
                                        await(release);
                                    }
                                });
                assertTrue(observerEntered.await(5, TimeUnit.SECONDS));
                assertThrows(
                        RejectedExecutionException.class,
                        () -> handle.observe(event -> fail("Observer limit")));
                taskRelease.countDown();
                assertEquals(29, handle.await().result().require("value", Integer.class));
                assertTrue(
                        engine.submit(job(context -> {}))
                                .completion()
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)
                                .isSucceed());
                var callback = new CountDownLatch(1);
                engine.submit(
                        job(context -> {}),
                        merak.api.RunOptions.builder()
                                .observer((value, error) -> callback.countDown())
                                .build());
                assertTrue(callback.await(2, TimeUnit.SECONDS));
                var snapshot = handle.events();
                assertEquals(5, snapshot.events().size());
                assertTrue(snapshot.droppedHistory() > 0);
                assertTrue(snapshot.droppedDeliveries() > 0);
                assertEquals(
                        snapshot.lastSequence(),
                        snapshot.droppedHistory() + snapshot.events().size());
                release.countDown();
                ended(subscription);
                assertTrue(delivered.size() <= 3);
                assertTrue(subscription.droppedEvents() > 0);
                var last = delivered.get(delivered.size() - 1);
                assertEquals(RunEvent.Kind.RUN_STATE, last.kind());
                assertEquals("SUCCEEDED", last.state());
                assertEquals(1, engine.observationStatistics().observers().rejected());
            } finally {
                release.countDown();
                taskRelease.countDown();
            }
        }
    }

    @Test
    void throwingObserverIsCountedAndCompletedReplayAutomaticallyReleasesSubscription()
            throws Exception {
        try (var engine = MerakEngine.createAndStart(configuration(128, 2, 128))) {
            var handle = engine.submit(job(context -> context.setResult("value", 42)));
            assertTrue(handle.await().isSucceed());
            var subscription =
                    handle.observe(
                            event -> {
                                throw new AssertionError("observer failed");
                            });
            ended(subscription);
            assertEquals(handle.events().events().size(), handle.events().observerFailures());
            assertTrue(engine.observationStatistics().observers().failures() > 0);
            assertEquals(0, engine.observationStatistics().observers().activeObservers());
            assertEquals(0, engine.metrics().callbackFailures());
            assertEquals(42, handle.await().result().require("value", Integer.class));
        }
    }

    @Test
    void explicitUnsubscribeStopsNewCallbacksAndDoesNotCancelRun() throws Exception {
        var taskEntered = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var observerEntered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try (var engine = MerakEngine.createAndStart(configuration(128, 1, 128))) {
            try {
                var handle =
                        engine.submit(
                                job(
                                        context -> {
                                            taskEntered.countDown();
                                            taskRelease.await();
                                        }));
                assertTrue(taskEntered.await(5, TimeUnit.SECONDS));
                var subscription =
                        handle.observe(
                                event -> {
                                    calls.incrementAndGet();
                                    observerEntered.countDown();
                                    await(release);
                                });
                assertTrue(observerEntered.await(5, TimeUnit.SECONDS));
                subscription.close();
                subscription.close();
                assertTrue(subscription.isClosed());
                taskRelease.countDown();
                assertTrue(handle.await().isSucceed());
                release.countDown();
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (engine.observationStatistics().observers().activeObservers()
                                    != 0) Thread.sleep(1);
                        });
                assertEquals(1, calls.get());
                assertTrue(handle.events().droppedDeliveries() > 0);
            } finally {
                release.countDown();
                taskRelease.countDown();
            }
        }
    }

    @Test
    void observerMayCloseEngineWithoutWaitingForItsOwnThread() throws Exception {
        var entered = new CountDownLatch(1);
        var done = new CountDownLatch(1);
        var engine = MerakEngine.createAndStart(configuration(128, 2, 128));
        try {
            var handle =
                    engine.submit(
                            job(
                                    context -> {
                                        entered.countDown();
                                        new CountDownLatch(1).await();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var subscription =
                    handle.observe(
                            event -> {
                                engine.close();
                                done.countDown();
                            });
            assertTrue(done.await(3, TimeUnit.SECONDS));
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            ended(subscription);
            assertTrue(engine.isClosed());
            assertTrue(handle.events().terminal());
            assertThrows(RejectedExecutionException.class, () -> handle.observe(event -> {}));
        } finally {
            engine.close();
        }
    }

    @Test
    void invalidObservationLimitsHaveExplicitErrors() {
        for (var name : List.of("threads", "queue", "history", "buffer")) {
            var builder = configuration(1, 1, 1).toBuilder();
            var config =
                    switch (name) {
                        case "threads" -> builder.observerThreads(0).build();
                        case "queue" -> builder.observerQueueCapacity(0).build();
                        case "history" -> builder.eventHistoryCapacity(0).build();
                        default -> builder.observerBufferCapacity(0).build();
                    };
            assertThrows(IllegalArgumentException.class, () -> MerakEngine.createAndStart(config));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new AssertionError("Latch timed out");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError(error);
        }
    }
}
