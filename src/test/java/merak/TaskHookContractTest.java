package merak;

import merak.api.*;
import merak.core.dag.Dag;
import merak.core.task.TaskContext;
import merak.core.task.TaskInputs;
import merak.core.task.TaskOutput;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class TaskHookContractTest {
    static class HookNode extends SerialPipelineTaskNode<Values> {
        final List<String> calls;

        HookNode(List<String> calls) {
            super("custom");
            this.calls = calls;
        }

        @Override
        public void onInput(int index, Values input) {
            calls.add("input:" + index);
        }

        @Override
        public void onReceiveTaskInputs(TaskContext context, TaskInputs<Values> inputs) {
            calls.add("all:" + inputs.size());
        }

        @Override
        public void onSendTaskOutput(TaskContext context, TaskOutput<Values> output) {
            calls.add("output:" + output.getOutputData().require("n", Integer.class));
            context.setOutputInteger("n", 44);
        }
    }

    @Test
    void nodeHooksReceiveEachInputAndPublishTheirContextWrites() throws Exception {
        MerakEngineTest.registerTasks();
        var calls = new ArrayList<String>();
        Dag dag = MerakEngineTest.dag("node_hooks", MerakEngineTest.DoubleValue.TASK_TYPE);
        var previous = dag.getTaskNodes().get(1);
        var middle = new HookNode(calls);
        middle.setTaskNodeIndex(previous.getTaskNodeIndex())
                .setInEdgeIndexes(previous.getInEdgeIndexes())
                .getOutEdgeIndexes(previous.getOutEdgeIndexes())
                .setTaskNode(previous.getTaskPipeline());
        var replacement =
                new Dag()
                        .addTaskNode(dag.getTaskNodes().get(0))
                        .addTaskNode(
                                middle,
                                () -> {
                                    var instance = new HookNode(calls);
                                    var task = new MerakEngineTest.DoubleValue();
                                    task.setJobName("node_hooks");
                                    instance.setTaskNodeIndex(7)
                                            .setInEdgeIndexes(new int[] {0})
                                            .getOutEdgeIndexes(new int[] {-1})
                                            .setTaskNode(List.of(task));
                                    return instance;
                                })
                        .addTaskNode(dag.getTaskNodes().get(2));
        try (var engine = MerakEngine.createAndStart()) {
            var job = engine.newJob();
            job.setJobName("node_hooks");
            job.setParamInteger("n", 21);
            job.setJobDSL(new MerakJobDSL(replacement));
            var result = engine.runJob(job);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(List.of("input:0", "all:1", "output:42"), calls);
            assertEquals(44, result.getInteger("answer").get());
        }
    }

    @Test
    void taskInputAndOutputHooksRunInBothEntryModes() throws Exception {
        for (boolean dag : List.of(false, true)) verify(dag, false, false);
    }

    @Test
    void inputHookFailurePreventsPreExecuteAndPost() throws Exception {
        for (boolean dag : List.of(false, true)) verify(dag, true, false);
    }

    @Test
    void outputHookFailureTerminatesTheRun() throws Exception {
        for (boolean dag : List.of(false, true)) verify(dag, false, true);
    }

    private void verify(boolean useDag, boolean failInput, boolean failOutput) throws Exception {
        var calls = new ArrayList<String>();
        var failure = new IllegalStateException("hook failure");
        var begin =
                new MerakStrategyStartTask() {
                    @Override
                    public void merakStrategyStartExecute(MerakTaskContext context) {
                        context.setOutputInteger("n", 21);
                    }
                };
        var task =
                new MerakStrategyTask() {
                    @Override
                    public <T> void onReceiveTaskInputs(TaskContext context, TaskInputs<T> inputs) {
                        calls.add("input");
                        if (failInput) throw failure;
                        assertEquals(
                                21,
                                ((Values) inputs.getInputDataMap().get(0))
                                        .require("n", Integer.class));
                    }

                    @Override
                    public boolean preMerakStrategyExecute(MerakTaskContext context) {
                        calls.add("pre");
                        return true;
                    }

                    @Override
                    public void merakStrategyExecute(MerakTaskContext context) {
                        calls.add("execute");
                        context.setOutputInteger("n", 42);
                    }

                    @Override
                    public void postMerakStrategyExecute(MerakTaskContext context) {
                        calls.add("post");
                    }

                    @Override
                    public <T> void onSendExecuteTaskOutput(
                            TaskContext context, TaskOutput<T> output) {
                        calls.add("output");
                        if (failOutput) throw failure;
                        assertEquals(
                                42, ((Values) output.getOutputData()).require("n", Integer.class));
                        context.setOutputInteger("n", 43);
                    }
                };
        var end =
                new MerakStrategyEndTask() {
                    @Override
                    public void merakStrategyEndExecute(MerakTaskContext context) {
                        context.setResultInteger("answer", context.inputIsInteger(1, "n").get());
                    }
                };
        begin.setJobName("hooks");
        task.setJobName("hooks");
        end.setJobName("hooks");
        try (var engine = MerakEngine.createAndStart()) {
            MerakJob job;
            if (useDag) {
                var root = SerialPipelineTaskNode.create("root");
                root.setTaskNode(List.of(begin));
                root.setStart().getOutEdgeIndexes(new int[] {1});
                var middle = SerialPipelineTaskNode.create("middle");
                middle.setTaskNode(List.of(task));
                middle.setTaskNodeIndex(1)
                        .setInEdgeIndexes(new int[] {0})
                        .getOutEdgeIndexes(new int[] {-1});
                var sink = SerialPipelineTaskNode.create("sink");
                sink.setTaskNode(List.of(end));
                sink.setEnd().setInEdgeIndexes(new int[] {1});
                job = engine.newJob();
                job.setJobName("hooks");
                job.setJobDSL(
                        new MerakJobDSL(
                                new Dag().addTaskNode(root).addTaskNode(middle).addTaskNode(sink)));
            } else {
                job =
                        MerakJob.of(
                                "hooks",
                                ActorAgentGraph.builder()
                                        .node("node.0", List.of(), () -> begin)
                                        .node("node.1", List.of("node.0"), () -> task)
                                        .node("node.-1", List.of("node.1"), () -> end)
                                        .build());
            }
            var result = engine.runJob(job);
            if (failInput || failOutput) {
                assertSame(failure, result.cause());
                assertEquals(MerakJobResult.Status.FAILED, result.status());
            } else {
                assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                assertEquals(43, result.getInteger("answer").get());
            }
            assertEquals(
                    failInput
                            ? List.of("input")
                            : List.of("input", "pre", "execute", "post", "output"),
                    calls);
        }
    }

    @Test
    void unsupportedMonitorIsRejectedBeforeBusinessRuns() throws Exception {
        MerakEngineTest.registerTasks();
        try (var engine = MerakEngine.createAndStart()) {
            Dag dag = MerakEngineTest.dag("monitor", MerakEngineTest.DoubleValue.TASK_TYPE);
            dag.getTaskNodes().get(1).setMonitor(true);
            var job = engine.newJob();
            job.setJobName("monitor");
            job.setParamInteger("n", 1);
            job.setJobDSL(new MerakJobDSL(dag));
            var result = engine.runJob(job);
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertInstanceOf(UnsupportedOperationException.class, result.cause());
            assertTrue(result.outputs().isEmpty());
        }
    }
}
