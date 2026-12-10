package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class DynamicCancellationConsumerTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void installedJarClosesNestedLoopAndFanOutWithoutAcceptingLateSdkResults(boolean close)
            throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var entered = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var tails = new AtomicInteger();
        var pending = new CompletableFuture<TaskOutcome>();
        var leaf =
                ActorAgentGraph.builder()
                        .node(
                                "sdk",
                                List.of(),
                                () ->
                                        new AsyncTask() {
                                            @Override
                                            public CompletionStage<TaskOutcome> executeAsync(
                                                    AsyncTaskContext context) {
                                                context.onCancellation(
                                                        () -> {
                                                            context.acknowledgeCancellation();
                                                            cancelled.countDown();
                                                        });
                                                entered.countDown();
                                                return pending;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                assertTrue(context.isCancelled());
                                                posts.incrementAndGet();
                                            }
                                        })
                        .build();
        var body =
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        leaf,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                "items",
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "one",
                                                                                Values.empty())))))
                        .node(
                                "step",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            tails.incrementAndGet();
                                            LoopStep.finish(Values.empty(), Values.empty())
                                                    .toValues()
                                                    .asMap()
                                                    .forEach(context::setResult);
                                        })
                        .build();
        var graph =
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.empty(),
                                                                java.util.Optional.empty())))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .queueCapacity(8)
                                .build())) {
            var handle = engine.submit(MerakJob.of("nested", graph));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            if (close) engine.close();
            else assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            assertTrue(cancelled.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (posts.get() != 1
                                || engine.activeJobCount() != 0
                                || engine.runningTaskCount() != 0
                                || engine.queuedTaskCount() != 0
                                || engine.asyncStatistics().liveOperations() != 0
                                || engine.asyncOperationStatistics().inFlight() != 0)
                            Thread.sleep(1);
                    });
            var resources = engine.resourceStatistics();
            assertEquals(0, resources.admittedNodes());
            assertEquals(0, resources.retainedAttemptRecords());
            assertEquals(0, resources.reservedNodeCells());
            assertEquals(0, resources.materializedNodeCells());
            assertEquals(0, resources.waitingRuns());
            assertEquals(resources.materializationGrants(), resources.materializationReleases());
            assertEquals(0, tails.get());
            assertTrue(
                    handle.nodeSnapshots().values().stream()
                            .allMatch(node -> node.state().terminal()));
            assertEquals(
                    LoopSnapshot.Phase.CANCELLED,
                    handle.loopSnapshots().values().iterator().next().phase());
            assertEquals(
                    FanOutSnapshot.Phase.CANCELLED,
                    handle.fanOutSnapshots().values().iterator().next().phase());
            var nodes = handle.nodeSnapshots();
            var loops = handle.loopSnapshots();
            var batches = handle.fanOutSnapshots();
            var events = handle.events();
            assertTrue(pending.complete(TaskOutcome.result(Values.of("late", 999))));
            assertEquals(nodes, handle.nodeSnapshots());
            assertEquals(loops, handle.loopSnapshots());
            assertEquals(batches, handle.fanOutSnapshots());
            assertEquals(events, handle.events());
            assertTrue(result.result().get("late").isEmpty());
            assertFalse(handle.cancel());
            assertEquals(1, posts.get());
            engine.close();
        } finally {
            pending.complete(TaskOutcome.empty());
        }
    }
}
