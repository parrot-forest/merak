package merak.internal;

import merak.runtime.spi.CellSystem;
import merak.runtime.akka.AkkaBackend;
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

@Timeout(30)
class QueuedEvolutionStopTest {
    @ParameterizedTest
    @ValueSource(strings = {"unknown", "write", "anonymous"})
    void originalOwnerCanStopAnUnclaimedTaskWithoutMakingAnyEffectAssumption(String kind)
            throws Exception {
        var beforeClaim = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var dispatched = new AtomicInteger();
        var start = new CompletableFuture<Void>();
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
        var old = new TaskReference("old", "1");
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
        var effect =
                kind.equals("write") ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.UNKNOWN;
        tasks.registerVersion(
                new TaskDescriptor(
                        old,
                        ConfigurationSchema.anyObject(),
                        effect,
                        TaskDescriptor.Recovery.NONE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                ignored -> {
                    oldFactory.incrementAndGet();
                    return context -> fail("Unclaimed task entered business");
                });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "test.1")
                        .allowTask(reference)
                        .allowStopping(true)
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
                                        (AsyncTask)
                                                context ->
                                                        start.thenCompose(
                                                                        ignored ->
                                                                                context.evolution()
                                                                                        .prepareEvolution(
                                                                                                PrepareEvolutionRequest
                                                                                                        .stopping(
                                                                                                                0,
                                                                                                                Set
                                                                                                                        .of(
                                                                                                                                "target"),
                                                                                                                Duration
                                                                                                                        .ofSeconds(
                                                                                                                                10))))
                                                                .thenApply(
                                                                        prepared ->
                                                                                TaskOutcome
                                                                                        .evolving(
                                                                                                Values
                                                                                                        .empty(),
                                                                                                Values
                                                                                                        .empty(),
                                                                                                GraphEvolutionRequest
                                                                                                        .patch(
                                                                                                                "revoke",
                                                                                                                prepared,
                                                                                                                patch))))
                        .node(
                                "target",
                                List.of(),
                                kind.equals("anonymous")
                                        ? () -> {
                                            oldFactory.incrementAndGet();
                                            return context ->
                                                    fail("Revoked anonymous task entered business");
                                        }
                                        : tasks.bind(old, Values.empty()))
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
            var handle = runtime.submit(MerakJob.of("queued.stop", graph));
            assertTrue(beforeClaim.await(5, TimeUnit.SECONDS));
            start.complete(null);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.topologySnapshots().get("/").holds().values().stream()
                    .noneMatch(hold -> hold.stopPhase() == PreparedEvolution.StopPhase.CONFIRMED)) {
                assertTrue(
                        System.nanoTime() < until,
                        () -> "Queued stop not confirmed: " + handle.nodeSnapshots());
                Thread.sleep(1);
            }
            assertEquals(0, oldFactory.get());
            assertEquals(0, replacement.get());
            release.countDown();
            var result = handle.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, replacement.get());
            assertEquals(0, oldFactory.get());
            var oldNode =
                    handle.topologySnapshots().get("/").retired().values().iterator().next().node();
            assertEquals(NodeState.CANCELLED, oldNode.state());
            assertEquals(1, oldNode.attemptsStarted());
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
