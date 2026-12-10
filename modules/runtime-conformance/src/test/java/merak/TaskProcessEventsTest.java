package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TaskProcessEventsTest {
    private static void eventually(java.util.function.BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "failure", "cancel", "timeout", "close"})
    void everyRunExitFinalizesDiagnosticsOnceWithoutBlockingOwnerOrRewritingHistory(String mode)
            throws Exception {
        var diagnostic = new TaskDiagnostic("test", Values.of("sealed", false));
        var calls = new AtomicInteger();
        var thread = new AtomicReference<String>();
        var started = new CountDownLatch(1);
        var cleanupStarted = new CountDownLatch(1);
        var cleanupRelease = new CountDownLatch(1);
        var taskRelease = new CountDownLatch(1);
        var sink = new AtomicReference<TaskEventSink>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "node",
                                List.of(),
                                () ->
                                        context -> {
                                            sink.set(context.events());
                                            assertTrue(
                                                    context.events()
                                                            .registerDiagnostic(
                                                                    "test",
                                                                    diagnostic,
                                                                    () -> {
                                                                        thread.set(
                                                                                Thread
                                                                                        .currentThread()
                                                                                        .getName());
                                                                        calls.incrementAndGet();
                                                                        cleanupStarted.countDown();
                                                                        try {
                                                                            assertTrue(
                                                                                    cleanupRelease
                                                                                            .await(
                                                                                                    5,
                                                                                                    TimeUnit
                                                                                                            .SECONDS));
                                                                        } catch (
                                                                                InterruptedException
                                                                                        e) {
                                                                            throw new AssertionError(
                                                                                    e);
                                                                        }
                                                                        diagnostic.update(
                                                                                Values.of(
                                                                                        "sealed",
                                                                                        true));
                                                                    }));
                                            assertTrue(
                                                    context.events()
                                                            .emit(
                                                                    new TaskEvent(
                                                                            "test",
                                                                            "STARTED",
                                                                            Values.empty())));
                                            started.countDown();
                                            taskRelease.await();
                                            if (mode.equals("failure"))
                                                throw new IllegalStateException("expected failure");
                                        })
                        .build();
        var engine = MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build());
        try {
            var job =
                    MerakJob.of("diagnostic_finalization", graph)
                            .withTimeout(Duration.ofSeconds(mode.equals("timeout") ? 2 : 10));
            var handle = engine.submit(job);
            assertTrue(started.await(4, TimeUnit.SECONDS));
            eventually(() -> handle.taskDiagnostics().containsKey("test"));
            CompletableFuture<Void> closing = null;
            if (mode.equals("cancel")) assertTrue(handle.cancel());
            else if (mode.equals("close")) closing = CompletableFuture.runAsync(engine::close);
            else if (!mode.equals("timeout")) taskRelease.countDown();
            var expected =
                    switch (mode) {
                        case "success" -> MerakJobResult.Status.SUCCEEDED;
                        case "failure" -> MerakJobResult.Status.FAILED;
                        case "timeout" -> MerakJobResult.Status.TIMED_OUT;
                        default -> MerakJobResult.Status.CANCELLED;
                    };
            var result = handle.await();
            assertEquals(expected, result.status());
            assertTrue(cleanupStarted.await(4, TimeUnit.SECONDS));
            assertTrue(thread.get().startsWith("merak-cancel-"), thread.get());
            assertFalse(handle.taskDiagnostics().get("test").require("sealed", Boolean.class));
            var history = handle.events();
            assertTrue(history.terminal());
            assertEquals(
                    1,
                    history.events().stream()
                            .filter(
                                    event ->
                                            event.taskEvent()
                                                    .map(value -> value.type().equals("TERMINATED"))
                                                    .orElse(false))
                            .count());
            if (!mode.equals("close"))
                assertTrue(
                        engine.submit(
                                        MerakJob.of(
                                                "another_run",
                                                ActorAgentGraph.builder()
                                                        .node(
                                                                "other",
                                                                List.of(),
                                                                () -> context -> {})
                                                        .build()))
                                .await()
                                .isSucceed());
            cleanupRelease.countDown();
            eventually(() -> handle.taskDiagnostics().get("test").require("sealed", Boolean.class));
            assertFalse(sink.get().emit(new TaskEvent("test", "LATE", Values.empty())));
            assertSame(result, handle.await());
            assertEquals(history, handle.events());
            assertEquals(1, calls.get());
            eventually(() -> engine.cancellationStatistics().liveRegistrations() == 0);
            if (closing != null) closing.get(4, TimeUnit.SECONDS);
            assertThrows(
                    UnsupportedOperationException.class, () -> handle.taskDiagnostics().clear());
        } finally {
            cleanupRelease.countDown();
            taskRelease.countDown();
            engine.close();
        }
    }

    @Test
    void metadataAndDiagnosticValuesAreFrozenBoundedAndDoNotEchoInvalidBodies() {
        var list = new ArrayList<>(List.of("initial"));
        var event = new TaskEvent("test", "STEP", Values.of("list", list));
        list.add("late");
        assertEquals(List.of("initial"), event.metadata().get("list").orElseThrow());
        var diagnostic = new TaskDiagnostic("test", Values.of("value", 1));
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> diagnostic.update(Values.of("secret", "credential".repeat(2000))));
        assertFalse(failure.toString().contains("credential"));
        assertEquals(1, diagnostic.snapshot().require("value", Integer.class));
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskEvent("test", "STEP", Values.of("body", "x".repeat(17000))));
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskEvent("bad namespace", "STEP", Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskDiagnostic("bad namespace", Values.empty()));
        assertFalse(
                TaskEventSink.unavailable()
                        .registerDiagnostic("key", diagnostic, () -> fail("Unavailable sink")));
    }

    @Test
    void taskEventsShareHistoryTruncationAndProtocolSequence() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().eventHistoryCapacity(5).build())) {
            var graph = ActorAgentGraph.builder();
            for (int i = 0; i < 10; i++) {
                int index = i;
                graph.node(
                        "n" + i,
                        i == 0 ? List.of() : List.of("n" + (i - 1)),
                        () ->
                                context ->
                                        assertTrue(
                                                context.events()
                                                        .emit(
                                                                new TaskEvent(
                                                                        "test",
                                                                        "STEP",
                                                                        Values.of(
                                                                                "index", index)))));
            }
            var handle = engine.submit(MerakJob.of("bounded", graph.build()));
            assertTrue(handle.await().isSucceed());
            var history = handle.events();
            assertEquals(5, history.events().size());
            assertTrue(history.droppedHistory() > 0);
            assertEquals(history.lastSequence(), history.droppedHistory() + 5);
            assertEquals(
                    history.lastSequence(), handle.identitySnapshot().orElseThrow().lastSequence());
            assertTrue(history.events().stream().anyMatch(event -> event.taskEvent().isPresent()));
        }
    }
}
