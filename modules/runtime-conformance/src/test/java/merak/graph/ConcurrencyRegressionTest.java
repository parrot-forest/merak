package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.MerakTaskContext;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static merak.graph.EngineTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ConcurrencyRegressionTest {
    @RepeatedTest(3)
    void acceptsConcurrentCallersAndReleasesAllJobs() throws Exception {
        var callers = Executors.newFixedThreadPool(4);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(8)
                                .queueCapacity(2048)
                                .maxActiveJobs(1024)
                                .build())) {
            List<CompletableFuture<Void>> producers = new ArrayList<>();
            for (int producer = 0; producer < 4; producer++) {
                producers.add(
                        CompletableFuture.runAsync(
                                () -> {
                                    List<CompletableFuture<MerakJobResult>> results =
                                            new ArrayList<>();
                                    for (int i = 0; i < 100; i++)
                                        results.add(
                                                engine.submit(
                                                                job(
                                                                        context ->
                                                                                context.setResult(
                                                                                        "ok",
                                                                                        true)))
                                                        .completion()
                                                        .toCompletableFuture());
                                    results.forEach(
                                            future -> assertTrue(future.join().isSucceed()));
                                },
                                callers));
            }
            CompletableFuture.allOf(producers.toArray(CompletableFuture<?>[]::new)).get();
            idle(engine);
        } finally {
            callers.shutdownNow();
        }
    }

    @RepeatedTest(10)
    void completionCancellationRaceHasOneTerminalResult() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            JobHandle handle =
                    engine.submit(
                            job(
                                    context -> {
                                        started.countDown();
                                        await(release);
                                    }));
            var observed =
                    handle.completion()
                            .thenAccept(result -> completions.incrementAndGet())
                            .toCompletableFuture();
            await(started);
            var cancel = CompletableFuture.runAsync(handle::cancel);
            release.countDown();
            var result = handle.await();
            cancel.get();
            observed.get();
            assertTrue(
                    Set.of(MerakJobResult.Status.SUCCEEDED, MerakJobResult.Status.CANCELLED)
                            .contains(result.status()));
            assertEquals(1, completions.get());
            idle(engine);
        } finally {
            release.countDown();
        }
    }

    @Test
    void siblingFailureInterruptsOtherBranchesAndDoesNotRunJoin() throws Exception {
        CountDownLatch siblingStarted = new CountDownLatch(1);
        CountDownLatch siblingInterrupted = new CountDownLatch(1);
        AtomicBoolean joined = new AtomicBoolean();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "blocker",
                                List.of(),
                                () ->
                                        context -> {
                                            siblingStarted.countDown();
                                            try {
                                                new CountDownLatch(1).await();
                                            } catch (InterruptedException e) {
                                                siblingInterrupted.countDown();
                                                throw e;
                                            }
                                        })
                        .node(
                                "failure",
                                List.of(),
                                () ->
                                        context -> {
                                            await(siblingStarted);
                                            throw new Exception("branch failed");
                                        })
                        .node(
                                "join",
                                List.of("blocker", "failure"),
                                () -> context -> joined.set(true))
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    MerakJobResult.Status.FAILED,
                    engine.submit(MerakJob.of("fail-fast", graph)).await().status());
            await(siblingInterrupted);
            assertFalse(joined.get());
            idle(engine);
        }
    }

    @Test
    void deadlineWorksWhenTaskTemporarilyIgnoresInterrupts() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean release = new AtomicBoolean();
        MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(10)
                                .maxActiveJobs(10)
                                .build());
        try {
            var handle =
                    engine.submit(
                            job(context -> {
                                        started.countDown();
                                        while (!release.get()) {
                                            Thread.interrupted();
                                            java.util.concurrent.locks.LockSupport.parkNanos(
                                                    TimeUnit.MILLISECONDS.toNanos(1));
                                        }
                                    })
                                    .withTimeout(Duration.ofMillis(500)));
            await(started);
            assertEquals(
                    MerakJobResult.Status.TIMED_OUT,
                    handle.completion().toCompletableFuture().get(3, TimeUnit.SECONDS).status());
            assertEquals(0, engine.activeJobCount());
            assertEquals(1, engine.runningTaskCount());
        } finally {
            release.set(true);
            idle(engine);
            engine.close();
        }
    }

    @Test
    void closeWithInterruptedCallerStillCompletesJobsAndPreservesFlag() throws Exception {
        MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build());
        CountDownLatch started = new CountDownLatch(1);
        var handle =
                engine.submit(
                        job(
                                context -> {
                                    started.countDown();
                                    new CountDownLatch(1).await();
                                }));
        await(started);
        Thread.currentThread().interrupt();
        try {
            engine.close();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
        assertEquals(0, engine.activeJobCount());
    }

    @Test
    void stoppingEngineLeavesNoNewOwnedThreadsAlive() throws Exception {
        Set<Long> baseline = ownedThreadIds();
        for (int round = 0; round < 3; round++) {
            try (MerakEngine engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(2)
                                    .queueCapacity(50)
                                    .maxActiveJobs(50)
                                    .build())) {
                for (int i = 0; i < 20; i++)
                    assertTrue(engine.submit(job(context -> {})).await().isSucceed());
            }
        }
        eventually(() -> baseline.containsAll(ownedThreadIds()));
    }

    @Test
    void hookThrowingSameExceptionDoesNotReplacePrimaryFailure() throws Exception {
        Exception failure = new Exception("same");
        Task task =
                new Task() {
                    @Override
                    public void execute(MerakTaskContext context) throws Exception {
                        throw failure;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) throws Exception {
                        throw failure;
                    }
                };
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertSame(failure, engine.submit(job(task)).await().cause());
        }
    }

    private static Set<Long> ownedThreadIds() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.isAlive() && thread.getName().startsWith("merak-"))
                .map(Thread::getId)
                .collect(Collectors.toSet());
    }
}
