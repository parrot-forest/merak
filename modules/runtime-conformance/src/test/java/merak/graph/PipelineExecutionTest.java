package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static merak.graph.EngineTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class PipelineExecutionTest {
    @Test
    void executesSingleNodeAndReturnsImmutableResults() throws Exception {
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            MerakJobResult result =
                    engine.submit(
                                    job(context -> {
                                                context.setOutput(
                                                        "x",
                                                        context.parameters()
                                                                        .require(
                                                                                "input",
                                                                                Integer.class)
                                                                + 1);
                                                context.setResult("ok", true);
                                            })
                                            .withParameters(Values.of("input", 41)))
                            .await();
            assertEquals(MerakJobResult.Status.SUCCEEDED, result.status());
            assertTrue(result.isSucceed());
            assertFalse(result.isFailed());
            assertEquals(42, result.outputs().get("task").require("x", Integer.class));
            assertTrue(result.result().require("ok", Boolean.class));
            assertNull(result.cause());
            assertEquals("test", result.name());
            assertFalse(result.elapsed().isNegative());
            assertThrows(UnsupportedOperationException.class, () -> result.outputs().clear());
            idle(engine);
        }
    }

    @Test
    void executesPipelineHooksInOrderAndSharesLocalOutput() throws Exception {
        List<String> events = new ArrayList<>();
        Task first =
                new Task() {
                    @Override
                    public boolean preExecute(MerakTaskContext context) {
                        events.add("pre");
                        return true;
                    }

                    @Override
                    public void execute(MerakTaskContext context) {
                        events.add("execute");
                        context.setOutput("a", 7);
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        events.add("post");
                    }
                };
        Task skipped =
                new Task() {
                    @Override
                    public boolean preExecute(MerakTaskContext context) {
                        events.add("skip-pre");
                        return false;
                    }

                    @Override
                    public void execute(MerakTaskContext context) {
                        fail("Skipped task executed");
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {
                        events.add("skip-post");
                    }
                };
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "pipeline",
                                List.of(),
                                () -> first,
                                () -> skipped,
                                () ->
                                        context -> {
                                            events.add("last");
                                            context.setResult(
                                                    "a",
                                                    context.output().require("a", Integer.class));
                                        })
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("pipeline", graph)).await();
            assertTrue(result.isSucceed());
            assertEquals(
                    List.of("pre", "execute", "post", "skip-pre", "skip-post", "last"), events);
            assertEquals(7, result.result().require("a", Integer.class));
        }
    }

    @Test
    void runsBranchesConcurrentlyAndWaitsForEveryPredecessorExactlyOnce() throws Exception {
        CountDownLatch bothStarted = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger joins = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "left",
                                List.of(),
                                () ->
                                        context -> {
                                            bothStarted.countDown();
                                            await(release);
                                            context.setOutput("x", 11);
                                        })
                        .node(
                                "right",
                                List.of(),
                                () ->
                                        context -> {
                                            bothStarted.countDown();
                                            await(release);
                                            context.setOutput("x", 31);
                                        })
                        .node(
                                "join",
                                List.of("left", "right"),
                                () ->
                                        context -> {
                                            joins.incrementAndGet();
                                            context.setResult(
                                                    "sum",
                                                    context.input("left")
                                                                    .require("x", Integer.class)
                                                            + context.input("right")
                                                                    .require("x", Integer.class));
                                        })
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(20)
                                .maxActiveJobs(10)
                                .build())) {
            var future =
                    engine.submit(MerakJob.of("diamond", graph)).completion().toCompletableFuture();
            await(bothStarted);
            assertEquals(0, joins.get());
            release.countDown();
            assertEquals(42, future.get().result().require("sum", Integer.class));
            assertEquals(1, joins.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void supportsMultipleSinksAndDeterministicMergeOrder() throws Exception {
        CountDownLatch secondDone = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "first",
                                List.of(),
                                () ->
                                        context -> {
                                            await(secondDone);
                                            context.setResult("winner", "first");
                                        })
                        .node(
                                "second",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("winner", "second");
                                            secondDone.countDown();
                                        })
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("merge", graph)).await();
            assertEquals("second", result.result().require("winner", String.class));
            assertEquals(List.of("first", "second"), new ArrayList<>(result.outputs().keySet()));
        }
    }

    @Test
    void asynchronousCallbacksCanCloseEngineWithoutDeadlockingActors() throws Exception {
        MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build());
        try {
            CompletableFuture<Boolean> callback =
                    engine.submit(job(context -> {}))
                            .completion()
                            .toCompletableFuture()
                            .thenApply(
                                    result -> {
                                        engine.close();
                                        return result.isSucceed();
                                    });
            assertTrue(callback.get());
            assertTrue(engine.isClosed());
        } finally {
            engine.close();
        }
    }

    @Test
    void repeatedAndConcurrentRunsCreateFreshTasksAndIsolateParameters() throws Exception {
        AtomicInteger instances = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "stateful",
                                List.of(),
                                () -> {
                                    instances.incrementAndGet();
                                    return new Task() {
                                        private int calls;

                                        @Override
                                        public void execute(MerakTaskContext context) {
                                            assertEquals(1, ++calls);
                                            context.setResult(
                                                    "input",
                                                    context.parameters()
                                                            .require("input", Integer.class));
                                        }
                                    };
                                })
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(4)
                                .queueCapacity(1024)
                                .maxActiveJobs(512)
                                .build())) {
            List<CompletableFuture<MerakJobResult>> futures = new ArrayList<>();
            for (int i = 0; i < 250; i++) {
                futures.add(
                        engine.submit(
                                        MerakJob.of("reuse", graph)
                                                .withParameters(Values.of("input", i)))
                                .completion()
                                .toCompletableFuture());
            }
            for (int i = 0; i < futures.size(); i++) {
                var result = futures.get(i).get();
                assertTrue(result.isSucceed());
                assertEquals(i, result.result().require("input", Integer.class));
            }
            assertEquals(250, instances.get());
            assertEquals(
                    250,
                    futures.stream()
                            .map(CompletableFuture::join)
                            .map(MerakJobResult::jobId)
                            .distinct()
                            .count());
            idle(engine);
        }
    }

    @Test
    void dependenciesExecuteInOrderAcrossManyLevels() throws Exception {
        List<Integer> order = Collections.synchronizedList(new ArrayList<>());
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 300; i++) {
            int index = i;
            builder.node(
                    "node-" + i,
                    i == 0 ? List.of() : List.of("node-" + (i - 1)),
                    () -> context -> order.add(index));
        }
        try (MerakEngine engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertTrue(engine.submit(MerakJob.of("deep", builder.build())).await().isSucceed());
            assertEquals(java.util.stream.IntStream.range(0, 300).boxed().toList(), order);
            idle(engine);
        }
    }

    @SuppressWarnings("try")
    @Test
    void twoEnginesHaveIndependentConfigurationAndLifecycle() throws Exception {
        try (MerakEngine first =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(1)
                                        .queueCapacity(5)
                                        .maxActiveJobs(1)
                                        .build());
                MerakEngine second =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder()
                                        .workerThreads(2)
                                        .queueCapacity(10)
                                        .maxActiveJobs(2)
                                        .build())) {
            first.close();
            assertEquals(1, first.configuration().workerThreads());
            assertEquals(2, second.configuration().workerThreads());
            assertFalse(second.isClosed());
            assertTrue(second.submit(job(context -> {})).await().isSucceed());
        }
    }
}
