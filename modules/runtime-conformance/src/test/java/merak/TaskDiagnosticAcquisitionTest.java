package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TaskDiagnosticAcquisitionTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @Test
    void sharedPublishedGraphAcquiresOneDiagnosticPerRunAndOnlyItsFirstFinalizer()
            throws Exception {
        var sources = new ConcurrentHashMap<UUID, Set<TaskDiagnostic>>();
        var cleanups = new ConcurrentHashMap<UUID, AtomicInteger>();
        var builder = ActorAgentGraph.builder();
        for (String id : List.of("one", "two")) {
            var descriptor =
                    new TaskDescriptor(
                            new TaskReference(id, "1"),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.PURE,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            merak.graph.TaskDescriptor.StopContract.NONE);
            var registry =
                    new TaskRegistry()
                            .registerVersion(
                                    descriptor,
                                    configuration ->
                                            (AsyncTask)
                                                    context -> {
                                                        var initial =
                                                                new TaskDiagnostic(
                                                                        "shared",
                                                                        Values.of("value", 0));
                                                        return context.events()
                                                                .acquireDiagnostic(
                                                                        "shared",
                                                                        initial,
                                                                        () ->
                                                                                cleanups.computeIfAbsent(
                                                                                                context
                                                                                                        .jobId(),
                                                                                                ignored ->
                                                                                                        new AtomicInteger())
                                                                                        .incrementAndGet())
                                                                .thenApply(
                                                                        source -> {
                                                                            sources.computeIfAbsent(
                                                                                            context
                                                                                                    .jobId(),
                                                                                            ignored ->
                                                                                                    ConcurrentHashMap
                                                                                                            .newKeySet())
                                                                                    .add(source);
                                                                            source.updateIfNewer(
                                                                                    id.equals("one")
                                                                                            ? 1
                                                                                            : 2,
                                                                                    Values.of(
                                                                                            "value",
                                                                                            id
                                                                                                            .equals(
                                                                                                                    "one")
                                                                                                    ? 1
                                                                                                    : 2));
                                                                            return TaskOutcome
                                                                                    .empty();
                                                                        });
                                                    });
            builder.node(id, List.of(), registry.bind(descriptor.reference(), Values.empty()));
        }
        var graph = PublishedGraph.prepare("shared", "1", "handlers.1", builder.build()).graph();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(2).build())) {
            var one = engine.submit(MerakJob.of("shared", graph));
            var two = engine.submit(MerakJob.of("shared", graph));
            assertTrue(one.await().isSucceed());
            assertTrue(two.await().isSucceed());
            eventually(
                    () ->
                            cleanups.size() == 2
                                    && cleanups.values().stream()
                                            .allMatch(count -> count.get() == 1));
            assertEquals(1, sources.get(one.id()).size());
            assertEquals(1, sources.get(two.id()).size());
            assertNotSame(
                    sources.get(one.id()).iterator().next(),
                    sources.get(two.id()).iterator().next());
            assertEquals(2, one.taskDiagnostics().get("shared").require("value", Integer.class));
            assertEquals(2, two.taskDiagnostics().get("shared").require("value", Integer.class));
            eventually(() -> engine.cancellationStatistics().liveRegistrations() == 0);
        }
    }

    @Test
    void acquisitionCallbackCanBlockWithoutBlockingOwnerCancellation() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var thread = new AtomicReference<String>();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            try {
                var graph =
                        ActorAgentGraph.builder()
                                .node(
                                        "node",
                                        List.of(),
                                        () ->
                                                (AsyncTask)
                                                        context ->
                                                                context.events()
                                                                        .acquireDiagnostic(
                                                                                "key",
                                                                                new TaskDiagnostic(
                                                                                        "test",
                                                                                        Values
                                                                                                .empty()),
                                                                                () -> {})
                                                                        .thenApply(
                                                                                source -> {
                                                                                    thread.set(
                                                                                            Thread
                                                                                                    .currentThread()
                                                                                                    .getName());
                                                                                    entered
                                                                                            .countDown();
                                                                                    try {
                                                                                        assertTrue(
                                                                                                release
                                                                                                        .await(
                                                                                                                6,
                                                                                                                TimeUnit
                                                                                                                        .SECONDS));
                                                                                    } catch (
                                                                                            InterruptedException
                                                                                                    error) {
                                                                                        throw new AssertionError(
                                                                                                error);
                                                                                    }
                                                                                    return TaskOutcome
                                                                                            .empty();
                                                                                }))
                                .build();
                var handle = engine.submit(MerakJob.of("slow_observer", graph));
                assertTrue(entered.await(4, TimeUnit.SECONDS));
                assertTrue(thread.get().startsWith("merak-callback-"), thread.get());
                assertTrue(handle.cancel());
                assertEquals(
                        MerakJobResult.Status.CANCELLED,
                        handle.completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .status());
            } finally {
                release.countDown();
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void monotonicSourceRevisionsCannotBeResetByOrdinaryUpdateOrInvalidInput() {
        var diagnostic = new TaskDiagnostic("test", Values.of("value", 0));
        assertTrue(diagnostic.updateIfNewer(9, Values.of("value", 9)));
        assertFalse(diagnostic.updateIfNewer(8, Values.of("value", 8)));
        assertFalse(diagnostic.updateIfNewer(9, Values.of("value", 99)));
        diagnostic.update(Values.of("value", 90));
        assertFalse(diagnostic.updateIfNewer(8, Values.empty()));
        assertEquals(90, diagnostic.snapshot().require("value", Integer.class));
        assertThrows(
                IllegalArgumentException.class, () -> diagnostic.updateIfNewer(-1, Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> diagnostic.updateIfNewer(10, Values.of("body", "x".repeat(9000))));
        assertTrue(diagnostic.updateIfNewer(10, Values.of("value", 10)));
        assertEquals(10, diagnostic.snapshot().require("value", Integer.class));
    }

    @Test
    void concurrentSourceRevisionsConvergeToTheNewestSnapshot() throws Exception {
        var diagnostic = new TaskDiagnostic("test", Values.of("value", 0));
        var writers = Executors.newFixedThreadPool(4);
        try {
            var futures = new ArrayList<Future<?>>();
            for (int i = 0; i < 100; i++) {
                int revision = i;
                futures.add(
                        writers.submit(
                                () ->
                                        diagnostic.updateIfNewer(
                                                revision, Values.of("value", revision))));
            }
            for (var future : futures) future.get(3, TimeUnit.SECONDS);
            assertEquals(99, diagnostic.snapshot().require("value", Integer.class));
        } finally {
            writers.shutdownNow();
            assertTrue(writers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
