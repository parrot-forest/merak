package merak.internal;

import merak.runtime.spi.CellSystem;
import merak.runtime.akka.AkkaBackend;
import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class QueuedGraphPatchIntegrationTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "1,complete",
        "2,complete",
        "1,attempt",
        "1,job",
        "1,hold"
    })
    void aDirectPatchCannotPublishItsNewRevisionBeforeEveryRevokedActorsStopIsAcknowledged(
            int count, String ending) throws Exception {
        var beforeClaim = new CountDownLatch(count);
        var workerRelease = new CountDownLatch(1);
        var stopEntered = new LinkedBlockingQueue<Integer>();
        var stopRelease =
                java.util.stream.IntStream.range(0, count)
                        .mapToObj(ignored -> new CountDownLatch(1))
                        .toArray(CountDownLatch[]::new);
        var submitted = new AtomicInteger();
        var targets = new ConcurrentHashMap<Runnable, Integer>();
        var stopped = ConcurrentHashMap.<Runnable>newKeySet();
        var oldCalls = new AtomicInteger();
        var replacementCalls = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(
                        count, count, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    public void execute(Runnable action) {
                        int index = submitted.getAndIncrement();
                        if (index > 0 && index <= count) targets.put(action, index - 1);
                        super.execute(action);
                    }

                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (!targets.containsKey(action)) return;
                        beforeClaim.countDown();
                        boolean interrupted = false;
                        while (workerRelease.getCount() != 0)
                            try {
                                assertTrue(workerRelease.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        if (interrupted) thread.interrupt();
                    }

                    @Override
                    public boolean remove(Runnable action) {
                        var index = targets.get(action);
                        if (index != null
                                && Thread.currentThread().getName().contains("akka")
                                && stopped.add(action)) {
                            stopEntered.add(index);
                            boolean interrupted = false;
                            while (stopRelease[index].getCount() != 0)
                                try {
                                    assertTrue(stopRelease[index].await(10, TimeUnit.SECONDS));
                                } catch (InterruptedException ignored) {
                                    interrupted = true;
                                }
                            if (interrupted) Thread.currentThread().interrupt();
                        }
                        return super.remove(action);
                    }
                };
        var reference = new TaskReference("replacement", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            replacementCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var capability =
                GraphEvolutionPolicy.builder(tasks, "test.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE));
        if (ending.equals("hold"))
            capability.holdLimits(
                    new GraphEvolutionHoldLimits(2, 4, 4, java.time.Duration.ofMillis(200)));
        var policy = capability.build();
        var patch = GraphPatch.builder();
        for (int index = 0; index < count; index++)
            patch.replaceNode(
                    Values.copyOf(
                            Map.of(
                                    "id",
                                    "target." + index,
                                    "dependsOn",
                                    List.of("source"),
                                    "tasks",
                                    List.of(
                                            Map.of(
                                                    "type",
                                                    reference.type(),
                                                    "version",
                                                    reference.version())))));
        var sourcePolicy =
                ending.equals("attempt")
                        ? new NodeExecutionPolicy(
                                java.time.Duration.ofSeconds(2),
                                java.time.Duration.ZERO,
                                RetryPolicy.none(),
                                null)
                        : NodeExecutionPolicy.defaults();
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                NodeBindings.none(),
                                sourcePolicy,
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "revoke", 0, patch.build())));
        for (int index = 0; index < count; index++)
            builder.node(
                    "target." + index,
                    List.of(),
                    () -> {
                        oldCalls.incrementAndGet();
                        return context -> fail("Revoked task entered business");
                    });
        var configuration =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(count)
                        .queueCapacity(16)
                        .maxActiveJobs(1)
                        .maxMaterializedNodes(count + 1)
                        .workerExecutor(workers)
                        .build();
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        1,
                        4096,
                        4096,
                        1);
        try (var runtime =
                new RuntimeManager(
                        configuration,
                        (backend, executor, guardian, name, controlCapacity) ->
                                new AkkaBackend()
                                        .start(guardian, name, dispatcher, controlCapacity))) {
            var job =
                    ending.equals("job")
                            ? new MerakJob(
                                    "queued.patch.confirmation",
                                    builder.build(),
                                    Values.empty(),
                                    java.time.Duration.ofSeconds(2))
                            : MerakJob.of("queued.patch.confirmation", builder.build());
            var handle = runtime.submit(job);
            try {
                assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
                var seen = new HashSet<Integer>();
                for (int index = 0; index < count; index++) {
                    var next = stopEntered.poll(5, TimeUnit.SECONDS);
                    assertNotNull(next);
                    assertTrue(seen.add(next));
                    assertEquals(
                            0,
                            handle.topologySnapshots().get("/").revision(),
                            "Patch was applied before every original Actor finished PostStop");
                    assertFalse(handle.completion().toCompletableFuture().isDone());
                    assertEquals(0, oldCalls.get());
                    assertEquals(0, replacementCalls.get());
                    assertEquals(2 * count + 1, runtime.resourceStatistics().admittedNodes());
                    if (!ending.equals("complete"))
                        Thread.sleep(ending.equals("hold") ? 300 : 2200);
                    stopRelease[next].countDown();
                }
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                if (ending.equals("complete"))
                    while (handle.topologySnapshots().get("/").revision() != 1) {
                        assertTrue(System.nanoTime() < until);
                        Thread.sleep(1);
                    }
                workerRelease.countDown();
                var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (ending.equals("complete")) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    assertEquals(42, result.result().get("answer", Integer.class).get());
                    assertEquals(count, replacementCalls.get());
                } else {
                    assertEquals(
                            ending.equals("job")
                                    ? MerakJobResult.Status.TIMED_OUT
                                    : MerakJobResult.Status.FAILED,
                            result.status());
                    assertEquals(0, handle.topologySnapshots().get("/").revision());
                    assertEquals(0, replacementCalls.get());
                    if (ending.equals("attempt"))
                        assertInstanceOf(AttemptTimeoutException.class, result.cause());
                    if (ending.equals("hold"))
                        assertEquals(
                                GraphEvolutionException.Reason.HOLD_EXPIRED,
                                assertInstanceOf(GraphEvolutionException.class, result.cause())
                                        .reason());
                    assertTrue(handle.topologySnapshots().get("/").holds().isEmpty());
                }
                assertEquals(0, oldCalls.get());
                until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (runtime.resourceStatistics().admittedNodes() != 0
                        || runtime.resourceStatistics().reservedNodeCells() != 0
                        || runtime.queuedTaskCount() != 0) {
                    assertTrue(System.nanoTime() < until);
                    Thread.sleep(1);
                }
            } finally {
                for (var latch : stopRelease) latch.countDown();
                workerRelease.countDown();
            }
        } finally {
            for (var latch : stopRelease) latch.countDown();
            workerRelease.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void originalOwnerRevokesARealQueuedActorBeforeWorkerClaimAndReleasesAllPermits()
            throws Exception {
        var beforeClaim = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var dispatched = new AtomicInteger();
        var workers =
                new ThreadPoolExecutor(
                        1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16)) {
                    @Override
                    protected void beforeExecute(Thread thread, Runnable action) {
                        if (dispatched.incrementAndGet() != 2) return;
                        beforeClaim.countDown();
                        boolean interrupted = false;
                        while (release.getCount() != 0)
                            try {
                                assertTrue(release.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        if (interrupted) thread.interrupt();
                    }
                };
        var reference = new TaskReference("replacement", "1");
        var oldFactory = new AtomicInteger();
        var replacement = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            replacement.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "test.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.PATCH_SCOPE))
                        .build();
        var patch =
                GraphPatch.builder()
                        .replaceNode(
                                Values.copyOf(
                                        Map.of(
                                                "id",
                                                "target",
                                                "dependsOn",
                                                List.of("source"),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type",
                                                                reference.type(),
                                                                "version",
                                                                reference.version())))))
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "source",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.patch(
                                                                "revoke", 0, patch)))
                        .node(
                                "target",
                                List.of(),
                                () -> {
                                    oldFactory.incrementAndGet();
                                    return context -> fail("Revoked task entered business");
                                })
                        .build();
        var configuration =
                merak.RuntimeTestConfiguration.platformBuilder()
                        .workerThreads(1)
                        .queueCapacity(16)
                        .maxActiveJobs(1)
                        .maxMaterializedNodes(2)
                        .workerExecutor(workers)
                        .build();
        var dispatcher =
                new merak.runtime.RuntimeConfiguration(
                        merak.runtime.BackendId.AKKA,
                        java.util.Set.of(merak.runtime.BackendId.AKKA),
                        1,
                        4096,
                        4096,
                        1);
        try (var runtime =
                new RuntimeManager(
                        configuration,
                        (backend, executor, guardian, name, controlCapacity) ->
                                new AkkaBackend()
                                        .start(guardian, name, dispatcher, controlCapacity))) {
            var handle = runtime.submit(MerakJob.of("queued.patch", graph));
            assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.topologySnapshots().get("/").revision() != 1) {
                assertTrue(
                        System.nanoTime() < until,
                        () -> "Patch not admitted: " + handle.nodeSnapshots());
                Thread.sleep(1);
            }
            var topology = handle.topologySnapshots().get("/");
            var old = topology.retired().values().iterator().next().node();
            assertEquals(1, old.attemptsStarted());
            assertEquals(NodeState.CANCELLED, old.state());
            assertEquals(AttemptState.CANCELLED, old.latestAttempt().orElseThrow().state());
            assertEquals(0, oldFactory.get());
            release.countDown();
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, replacement.get());
            assertEquals(0, oldFactory.get());
            until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (runtime.resourceStatistics().admittedNodes() != 0
                    || runtime.resourceStatistics().reservedNodeCells() != 0
                    || runtime.queuedTaskCount() != 0) {
                assertTrue(System.nanoTime() < until);
                Thread.sleep(1);
            }
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
