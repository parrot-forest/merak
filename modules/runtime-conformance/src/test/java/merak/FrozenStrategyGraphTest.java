package merak;

import merak.api.*;
import merak.core.dag.Dag;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class FrozenStrategyGraphTest {
    @Test
    void mutationOfSourceEdgesAndPipelineCannotChangeQueuedRun() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        var blocker =
                ActorAgentGraph.builder()
                        .node(
                                "block",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            release.await();
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(100)
                                .maxActiveJobs(20)
                                .build())) {
            var blocked = engine.submit(MerakJob.of("block", blocker).withTimeout(Duration.ZERO));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                Dag dag = MerakEngineTest.dag("freeze", MerakEngineTest.DoubleValue.TASK_TYPE);
                var job = engine.newJob();
                job.setJobName("freeze");
                job.setParamInteger("n", 21);
                job.setJobDSL(new MerakJobDSL(dag));
                var submitted = engine.submit(job);
                dag.getTaskNodes().get(0).getOutEdgeIndexes()[0] = 999;
                var source = dag.getTaskNodes().get(1);
                source.getTaskPipeline().clear();
                source.setTaskNodeIndex(99);
                source.setInEdgeIndexes(new int[] {999});
                source.getOutEdgeIndexes(new int[] {999});
                release.countDown();
                assertTrue(blocked.await().isSucceed());
                var result = submitted.await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
                assertEquals(
                        List.of("node.0", "node.7", "node.-1"),
                        List.copyOf(result.outputs().keySet()));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void definitionNodesNeverReceiveRuntimeInputCounters() throws Exception {
        Dag dag = MerakEngineTest.dag("definition", MerakEngineTest.DoubleValue.TASK_TYPE);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job = engine.newJob();
            job.setJobName("definition");
            job.setParamInteger("n", 21);
            job.setJobDSL(new MerakJobDSL(dag));
            assertTrue(engine.submit(job).await().isSucceed());
            for (var node : dag.getTaskNodes()) assertNull(node.getInputs(), "原构图节点不得被当作运行实例使用");
        }
    }

    static class CustomNode extends SerialPipelineTaskNode<Values> {
        CustomNode() {
            super("custom");
        }
    }

    private static CustomNode custom(String name) {
        var node = new CustomNode();
        var task = new MerakEngineTest.DoubleValue();
        task.setJobName(name);
        node.setTaskNodeIndex(7)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1})
                .setTaskNode(List.of(task));
        return node;
    }

    @Test
    void customFactoryCreatesIndependentNodesForEachRun() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        Dag base = MerakEngineTest.dag("fresh", MerakEngineTest.DoubleValue.TASK_TYPE);
        CustomNode definition = custom("fresh");
        Dag dag =
                new Dag()
                        .addTaskNode(base.getTaskNodes().get(0))
                        .addTaskNode(
                                definition,
                                () -> {
                                    calls.incrementAndGet();
                                    return custom("fresh");
                                })
                        .addTaskNode(base.getTaskNodes().get(2));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job = engine.newJob();
            job.setJobName("fresh");
            job.setParamInteger("n", 21);
            job.setJobDSL(new MerakJobDSL(dag));
            assertEquals(0, calls.get());
            for (int run = 0; run < 3; run++) {
                var result = engine.submit(job).await();
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(42, result.result().get("answer", Integer.class).get());
            }
            assertEquals(3, calls.get());
            assertNull(definition.getInputs());
        }
    }

    @Test
    void invalidRuntimeFactoryCannotChangeCompiledTopologyOrReuseItsDefinition() throws Exception {
        for (String defect : List.of("topology", "definition", "null")) {
            Dag base =
                    MerakEngineTest.dag("invalid_factory", MerakEngineTest.DoubleValue.TASK_TYPE);
            CustomNode definition = custom("invalid_factory");
            Dag dag =
                    new Dag()
                            .addTaskNode(base.getTaskNodes().get(0))
                            .addTaskNode(
                                    definition,
                                    () -> {
                                        if (defect.equals("definition")) return definition;
                                        if (defect.equals("null")) return null;
                                        var changed = custom("invalid_factory");
                                        changed.setTaskNodeIndex(99);
                                        return changed;
                                    })
                            .addTaskNode(base.getTaskNodes().get(2));
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                var job = engine.newJob();
                job.setJobName("invalid_factory");
                job.setParamInteger("n", 21);
                job.setJobDSL(new MerakJobDSL(dag));
                var result = engine.submit(job).await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals(List.of("node.0"), List.copyOf(result.outputs().keySet()));
            }
        }
    }

    @Test
    void cachedMutableNodeReturnedByFactoryIsRejectedOnReuse() throws Exception {
        Dag base = MerakEngineTest.dag("reuse_node", MerakEngineTest.DoubleValue.TASK_TYPE);
        var definition = custom("reuse_node");
        var cached = custom("reuse_node");
        Dag dag =
                new Dag()
                        .addTaskNode(base.getTaskNodes().get(0))
                        .addTaskNode(definition, () -> cached)
                        .addTaskNode(base.getTaskNodes().get(2));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job = engine.newJob();
            job.setJobName("reuse_node");
            job.setParamInteger("n", 21);
            job.setJobDSL(new MerakJobDSL(dag));
            assertTrue(engine.submit(job).await().isSucceed());
            var reused = engine.submit(job).await();
            assertEquals(MerakJobResult.Status.FAILED, reused.status());
            assertInstanceOf(IllegalArgumentException.class, reused.cause());
        }
    }

    @Test
    void concurrentReuseOfOneMutableStrategyTaskFailsAndSequentialReuseStillWorks()
            throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        var visits = new java.util.concurrent.atomic.AtomicInteger();
        var shared =
                new MerakStrategyTask() {
                    @Override
                    public boolean preExecute(MerakTaskContext context) {
                        return true;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {}

                    @Override
                    public void execute(MerakTaskContext context) {
                        visits.incrementAndGet();
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS))
                                throw new IllegalStateException("test not released");
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(failure);
                        }
                    }
                };
        var graph = ActorAgentGraph.builder().node("shared", List.of(), () -> shared).build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(100)
                                .maxActiveJobs(20)
                                .build())) {
            var first = engine.submit(MerakJob.of("first", graph));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var second =
                        engine.submit(MerakJob.of("second", graph))
                                .completion()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals(MerakJobResult.Status.FAILED, second.status());
                assertInstanceOf(IllegalStateException.class, second.cause());
                assertEquals(1, visits.get());
            } finally {
                release.countDown();
            }
            assertTrue(first.await().isSucceed());
            assertTrue(engine.submit(MerakJob.of("third", graph)).await().isSucceed());
            assertEquals(2, visits.get());
        }
    }

    @Test
    void customNodeWithoutPerRunFactoryIsRejectedBeforeExecution() throws Exception {
        Dag dag = MerakEngineTest.dag("custom", MerakEngineTest.DoubleValue.TASK_TYPE);
        var original = dag.getTaskNodes().get(1);
        var custom = new CustomNode();
        custom.setTaskNodeIndex(7)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1})
                .setTaskNode(original.getTaskPipeline());
        var replacement =
                new Dag()
                        .addTaskNode(dag.getTaskNodes().get(0))
                        .addTaskNode(custom)
                        .addTaskNode(dag.getTaskNodes().get(2));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var job = engine.newJob();
            job.setJobName("custom");
            job.setParamInteger("n", 21);
            job.setJobDSL(new MerakJobDSL(replacement));
            var result = engine.submit(job).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertInstanceOf(UnsupportedOperationException.class, result.cause());
            assertTrue(result.outputs().isEmpty());
        }
    }
}
