package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class CleanupDiagnosticsTest {
    private static void eventually(BooleanSupplier condition) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(4),
                () -> {
                    while (!condition.getAsBoolean()) Thread.sleep(1);
                });
    }

    @Test
    void postErrorAfterCancellationIsQueryableWithoutChangingTerminalOrOwnerEventSequence()
            throws Exception {
        var started = new CountDownLatch(1);
        var postStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stage = new CompletableFuture<TaskOutcome>();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().eventHistoryCapacity(2).build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "late_post",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            new AsyncTask() {
                                                                public CompletionStage<TaskOutcome>
                                                                        executeAsync(
                                                                                AsyncTaskContext
                                                                                        context) {
                                                                    started.countDown();
                                                                    return stage;
                                                                }

                                                                public void postExecute(
                                                                        MerakTaskContext context)
                                                                        throws Exception {
                                                                    postStarted.countDown();
                                                                    assertTrue(
                                                                            release.await(
                                                                                    3,
                                                                                    TimeUnit
                                                                                            .SECONDS));
                                                                    throw new IllegalStateException(
                                                                            "late post");
                                                                }
                                                            })
                                            .build()));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            handle.cancel();
            var terminal = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, terminal.status());
            assertTrue(postStarted.await(3, TimeUnit.SECONDS));
            var old = handle.cleanupDiagnostics();
            var identity = handle.identitySnapshot().orElseThrow();
            var events = handle.events();
            assertEquals(0, old.recorded());
            release.countDown();
            eventually(() -> handle.cleanupDiagnostics().recorded() == 1);
            var diagnostic = handle.cleanupDiagnostics().diagnostics().get(0);
            assertEquals(2, handle.cleanupDiagnostics().capacity());
            assertEquals(CleanupDiagnostic.Phase.POST, diagnostic.phase());
            assertEquals(IllegalStateException.class.getName(), diagnostic.failureType());
            assertEquals("late post", diagnostic.message());
            assertTrue(diagnostic.recordedAfterTerminal());
            assertEquals(handle.id(), diagnostic.attempt().node().runId());
            assertEquals(1, diagnostic.attempt().number());
            assertSame(terminal, handle.await());
            assertEquals(identity, handle.identitySnapshot().orElseThrow());
            assertEquals(events, handle.events());
            assertEquals(0, old.recorded());
            assertFalse(stage.isDone());
        } finally {
            release.countDown();
        }
    }

    @Test
    void postFailureOnAnOldAttemptRemainsVisibleAfterNewAttemptSucceeds() throws Exception {
        var oldStarted = new CountDownLatch(1);
        var oldPost = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var oldStage = new CompletableFuture<TaskOutcome>();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("cleanup", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new AsyncTask() {
                                            private long attemptNumber;

                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                attemptNumber = context.attemptIdentity().number();
                                                calls.incrementAndGet();
                                                if (attemptNumber == 1) {
                                                    oldStarted.countDown();
                                                    return oldStage;
                                                }
                                                return CompletableFuture.completedFuture(
                                                        TaskOutcome.result(
                                                                Values.of("answer", 42)));
                                            }

                                            public void postExecute(MerakTaskContext context)
                                                    throws Exception {
                                                if (attemptNumber == 1) {
                                                    oldPost.countDown();
                                                    assertTrue(release.await(3, TimeUnit.SECONDS));
                                                    throw new IllegalArgumentException("old post");
                                                }
                                            }
                                        });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ofMillis(200),
                        Duration.ZERO,
                        new RetryPolicy(
                                2,
                                Duration.ZERO,
                                Duration.ZERO,
                                1,
                                0,
                                Duration.ofSeconds(5),
                                Set.of(RetryPolicy.FailureKind.TIMEOUT)),
                        null);
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                policy,
                                registry.bind(descriptor.reference(), Values.empty()))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(2).build())) {
            var handle = engine.submit(MerakJob.of("retry_cleanup", graph));
            assertTrue(oldStarted.await(3, TimeUnit.SECONDS));
            assertTrue(oldPost.await(3, TimeUnit.SECONDS));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(2, calls.get());
            release.countDown();
            eventually(() -> handle.cleanupDiagnostics().recorded() == 1);
            var diagnostic = handle.cleanupDiagnostics().diagnostics().get(0);
            assertEquals(1, diagnostic.attempt().number());
            assertTrue(diagnostic.recordedAfterTerminal());
            assertEquals("old post", diagnostic.message());
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(2, handle.nodeSnapshots().get("n").attemptsStarted());
        } finally {
            release.countDown();
        }
    }

    @Test
    void ordinaryBodyAndPostFailuresKeepOriginalSuppressionAndAlsoPublishPostSummary()
            throws Exception {
        var body = new IllegalArgumentException("body");
        var post = new IllegalStateException("post");
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "normal_cleanup",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            new Task() {
                                                                public void execute(
                                                                        MerakTaskContext context) {
                                                                    throw body;
                                                                }

                                                                public void postExecute(
                                                                        MerakTaskContext context) {
                                                                    throw post;
                                                                }
                                                            })
                                            .build()));
            assertSame(body, handle.await().cause());
            assertArrayEquals(new Throwable[] {post}, body.getSuppressed());
            var diagnostic = handle.cleanupDiagnostics().diagnostics().get(0);
            assertEquals("post", diagnostic.message());
            assertFalse(diagnostic.recordedAfterTerminal());
            assertEquals(1, handle.cleanupDiagnostics().recorded());
        }
    }

    @Test
    void timedOutCloseRecordsAbandonmentAndLaterPostErrorWithoutChangingTheResult()
            throws Exception {
        var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().closeTimeoutMillis(200).build());
        var started = new CountDownLatch(1);
        var postStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            var handle =
                    engine.submit(
                            MerakJob.of(
                                    "abandoned",
                                    ActorAgentGraph.builder()
                                            .node(
                                                    "n",
                                                    List.of(),
                                                    () ->
                                                            new AsyncTask() {
                                                                public CompletionStage<TaskOutcome>
                                                                        executeAsync(
                                                                                AsyncTaskContext
                                                                                        context) {
                                                                    started.countDown();
                                                                    return new CompletableFuture<>();
                                                                }

                                                                public void postExecute(
                                                                        MerakTaskContext context) {
                                                                    postStarted.countDown();
                                                                    while (release.getCount() > 0)
                                                                        try {
                                                                            release.await();
                                                                        } catch (
                                                                                InterruptedException
                                                                                        ignored) {
                                                                        }
                                                                    throw new IllegalStateException(
                                                                            "post after failed close");
                                                                }
                                                            })
                                            .build()));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            handle.cancel();
            var terminal = handle.await();
            assertTrue(postStarted.await(3, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, engine::close);
            eventually(
                    () ->
                            handle.cleanupDiagnostics().diagnostics().stream()
                                    .anyMatch(
                                            item ->
                                                    item.phase()
                                                            == CleanupDiagnostic.Phase.ABANDONED));
            release.countDown();
            eventually(
                    () ->
                            handle.cleanupDiagnostics().diagnostics().stream()
                                    .anyMatch(
                                            item -> item.phase() == CleanupDiagnostic.Phase.POST));
            assertSame(terminal, handle.await());
            assertEquals(1, engine.asyncStatistics().abandoned());
            assertEquals(2, handle.cleanupDiagnostics().recorded());
        } finally {
            release.countDown();
            engine.close();
        }
    }
}
