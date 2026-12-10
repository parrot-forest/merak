package merak;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.RunObserver;
import merak.api.RunOptions;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RunOptionsTest {
    private static MerakJob job(merak.api.Task task) {
        return MerakJob.of(
                "submission_options",
                ActorAgentGraph.builder().node("work", List.of(), () -> task).build());
    }

    @Test
    void builderCreatesIndependentSnapshotsAndRejectsNullSelections() {
        var builder = RunOptions.builder();
        var original = builder.build();
        RunObserver observer = (result, failure) -> {};
        var configured =
                builder.backend(merak.runtime.BackendSelection.fixed(BackendId.AKKA))
                        .observer(observer)
                        .build();
        assertTrue(original.backend().isEmpty());
        assertTrue(original.observer().isEmpty());
        assertEquals(
                merak.runtime.BackendSelection.fixed(BackendId.AKKA),
                configured.backend().orElseThrow());
        assertSame(observer, configured.observer().orElseThrow());
        assertThrows(NullPointerException.class, () -> builder.backend(null));
        assertThrows(NullPointerException.class, () -> builder.observer(null));
        assertTrue(RunOptions.defaults().backend().isEmpty());
    }

    @Test
    void disallowedBackendIsRejectedAndInstalledExplicitBackendUsesTheSameJobContract()
            throws Exception {
        var effects = new AtomicInteger();
        var definition = job(context -> effects.incrementAndGet());
        var runtime =
                new RuntimeConfiguration(
                        BackendId.AKKA, Set.of(BackendId.AKKA, BackendId.EXECUTOR), 2, 64, 64, 8);
        for (var selected : List.of(RuntimeConfiguration.defaults(), runtime)) {
            try (var engine =
                    MerakEngine.createAndStart(
                            MerakConfigurator.builder().runtime(selected).build())) {
                var options =
                        RunOptions.builder()
                                .backend(merak.runtime.BackendSelection.fixed(BackendId.EXECUTOR))
                                .build();
                if (selected.allowedBackends().contains(BackendId.EXECUTOR)) {
                    assertTrue(engine.submit(definition, options).await().isSucceed());
                    assertEquals(1, engine.metrics().submissions());
                } else {
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> engine.submit(definition, options));
                    assertEquals(0, engine.activeJobCount());
                    assertEquals(0, engine.metrics().submissions());
                }
                assertTrue(
                        engine.submit(
                                        definition,
                                        RunOptions.builder()
                                                .backend(
                                                        merak.runtime.BackendSelection.fixed(
                                                                BackendId.AKKA))
                                                .build())
                                .await()
                                .isSucceed());
            }
        }
        assertEquals(3, effects.get());
    }

    @Test
    void observerAndItsFailureHandlerCannotChangeTheCanonicalResult() throws Exception {
        var handled = new CountDownLatch(1);
        var observerError = new IllegalArgumentException("observer failed");
        var options =
                RunOptions.builder()
                        .observer(
                                new RunObserver() {
                                    @Override
                                    public void onCompletion(
                                            MerakJobResult result, Throwable failure) {
                                        assertNull(failure);
                                        assertTrue(result.isSucceed());
                                        throw observerError;
                                    }

                                    @Override
                                    public void onFailure(Throwable failure) {
                                        assertSame(observerError, failure.getCause());
                                        handled.countDown();
                                        throw new IllegalStateException("failure handler failed");
                                    }
                                })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(job(context -> context.setResult("answer", 42)), options);
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertTrue(handled.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.observationStatistics().callbacks().reserved() != 0) {
                            Thread.sleep(1);
                        }
                    });
            assertEquals(2, engine.metrics().callbackFailures());
            assertTrue(handle.await().isSucceed());
        }
    }

    @Test
    void interruptedHandleWaitRequestsCancellationAndRetainsInterruptStatus() throws Exception {
        var entered = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var interrupted = new AtomicBoolean();
        var waited = new CompletableFuture<Void>();
        try (var engine = MerakEngine.createAndStart()) {
            var handle =
                    engine.submit(
                            job(context -> {
                                        entered.countDown();
                                        try {
                                            new CountDownLatch(1).await();
                                        } finally {
                                            exited.countDown();
                                        }
                                    })
                                    .withTimeout(Duration.ZERO));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var waiter =
                    new Thread(
                            () -> {
                                try {
                                    handle.await();
                                    waited.completeExceptionally(
                                            new AssertionError("Wait must be interrupted"));
                                } catch (InterruptedException expected) {
                                    interrupted.set(Thread.currentThread().isInterrupted());
                                    waited.complete(null);
                                } catch (Throwable failure) {
                                    waited.completeExceptionally(failure);
                                }
                            },
                            "submission-waiter");
            waiter.start();
            waiter.interrupt();
            try {
                waited.get(5, TimeUnit.SECONDS);
                assertTrue(interrupted.get());
                assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
                assertTrue(exited.await(5, TimeUnit.SECONDS));
            } finally {
                waiter.interrupt();
                waiter.join(5000);
            }
            assertFalse(waiter.isAlive());
        }
    }

    @Test
    void onlyTheSubmitAndHandleContractIsExposed() {
        var names =
                java.util.Arrays.stream(MerakEngine.class.getMethods())
                        .map(java.lang.reflect.Method::getName)
                        .collect(java.util.stream.Collectors.toSet());
        assertTrue(names.contains("submit"));
        for (var oldName : List.of("runJob", "runJobAsync", "runJobWithCallBack")) {
            assertFalse(names.contains(oldName));
        }
    }
}
