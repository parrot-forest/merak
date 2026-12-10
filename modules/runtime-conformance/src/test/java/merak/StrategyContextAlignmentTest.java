package merak;

import merak.api.*;
import merak.core.base.ValueMap;
import merak.core.dag.Dag;
import merak.api.MerakTaskContext;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class StrategyContextAlignmentTest {
    @Test
    void codeStrategyHasTheSameMetadataAndStartEndHooksAsDag() throws Exception {
        for (boolean useDag : List.of(false, true)) {
            var calls = new ArrayList<String>();
            ExtData ext = new ExtData();
            var begin =
                    new MerakStrategyStartTask() {
                        @Override
                        public void onStart(MerakTaskContext context) {
                            calls.add("start");
                        }

                        @Override
                        public void execute(MerakTaskContext context) {
                            metadata(context, ext);
                            calls.add("begin");
                            context.setOutputInteger("n", 21);
                        }
                    };
            var end =
                    new MerakStrategyEndTask() {
                        @Override
                        public void execute(MerakTaskContext context) {
                            metadata(context, ext);
                            calls.add("finish");
                            context.setResult("answer", 42);
                        }

                        @Override
                        public void onEnd(MerakTaskContext context) {
                            calls.add("end");
                        }
                    };
            begin.setJobName("metadata");
            end.setJobName("metadata");
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.builder()
                                    .workerThreads(2)
                                    .queueCapacity(100)
                                    .maxActiveJobs(20)
                                    .build())) {
                MerakJob job;
                if (useDag) {
                    var root = SerialPipelineTaskNode.create("root");
                    root.setTaskNode(List.of(begin));
                    root.setStart().getOutEdgeIndexes(new int[] {-1});
                    var sink = SerialPipelineTaskNode.create("sink");
                    sink.setTaskNode(List.of(end));
                    sink.setEnd().setInEdgeIndexes(new int[] {0});
                    job = engine.newJob();
                    job.setJobName("metadata");
                    job.setJobDSL(new MerakJobDSL(new Dag().addTaskNode(root).addTaskNode(sink)));
                } else {
                    job =
                            MerakJob.of(
                                    "metadata",
                                    ActorAgentGraph.builder()
                                            .node("begin", List.of(), () -> begin)
                                            .node("finish", List.of("begin"), () -> end)
                                            .build());
                }
                job.setExtData(ext);
                job.setParamString("request", "r1");
                var result = engine.submit(job).await();
                assertTrue(result.isSucceed(), () -> "Dag=" + useDag + ": " + result.cause());
                assertEquals(List.of("start", "begin", "finish", "end"), calls);
                assertEquals(42, result.result().get("answer", Integer.class).get());
            }
        }
    }

    private static void metadata(MerakTaskContext context, ExtData ext) {
        assertEquals("r1", context.parameters().require("request", String.class));
        assertEquals("r1", context.getJobParameter().getString("request").get());
        assertSame(ext, context.getExtData());
        assertNotNull(context.getJobManager());
        assertEquals("metadata", context.getJobManager().getJobManagerId());
        assertEquals(2, context.getJobManager().getConf().workerThreads());
        assertEquals("metadata", context.getJobContext().getJobInfo().getJobName());
        assertSame(context.getJobContext(), context.getJobContext().getJobInfo().getJobContext());
        assertThrows(
                UnsupportedOperationException.class,
                () -> context.getJobParameter().setString("request", "changed"));
    }

    @Test
    void oneContextOwnsAllTaskValuesAndHasNoCopyViewOrHistoricalType() {
        ValueMap input = new ValueMap();
        input.setInteger("n", 21);
        var root =
                new MerakTaskContext(
                        java.util.UUID.randomUUID(),
                        "node.2",
                        Values.empty(),
                        java.util.Map.of("node.1", Values.from(input)),
                        () -> false);
        assertThrows(
                ClassNotFoundException.class, () -> Class.forName("merak.core.task.TaskContext"));
        assertThrows(
                NoSuchMethodException.class,
                () -> MerakTaskContext.class.getConstructor(MerakTaskContext.class));
        root.setOutputInteger("n", 42);
        assertEquals(42, root.output().require("n", Integer.class));
        assertEquals(root.output(), root.snapshotOutput());
        assertEquals(21, root.inputIsType(1, "n", ValueMap::getIntegerOrElseThrow).get());
        assertEquals(21, root.inputIsTypeOrDefault(1, "n", ValueMap::getInteger, -1));
        root.importExecutionValues(Values.of("output", "new"), Values.of("result", "new"));
        assertEquals("new", root.output().require("output", String.class));
        assertEquals(root.result(), root.snapshotResult());
        root.initializeInheritedResult(Values.of("ancestor", "root"));
        assertEquals("root", root.getResultString("ancestor").get());
        assertEquals(Values.of("ancestor", "root"), root.inheritedResult());
        root.initializeInheritedResult(Values.of("changed", "yes"));
        assertEquals(root.inheritedResult(), root.inheritedResult());
        assertEquals("yes", root.getResultString("changed").get());
    }

    @Test
    void strategyManagerConfigurationCannotChangeEngineLimits() throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(100)
                                .maxActiveJobs(20)
                                .build())) {
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "metadata",
                                    List.of(),
                                    () ->
                                            new MerakStrategyTask() {
                                                @Override
                                                public boolean preExecute(
                                                        MerakTaskContext context) {
                                                    return true;
                                                }

                                                @Override
                                                public void postExecute(MerakTaskContext context) {}

                                                @Override
                                                public void execute(MerakTaskContext context) {
                                                    context.getJobManager().getConf().toBuilder()
                                                            .maxActiveJobs(1)
                                                            .build();
                                                    context.getJobContext().getConf().toBuilder()
                                                            .maxActiveJobs(1)
                                                            .build();
                                                    assertEquals(
                                                            20,
                                                            context.getJobManager()
                                                                    .getConf()
                                                                    .maxActiveJobs());
                                                }
                                            })
                            .build();
            assertTrue(engine.submit(MerakJob.of("config", graph)).await().isSucceed());
            assertEquals(20, engine.configuration().maxActiveJobs());
        }
    }
}
