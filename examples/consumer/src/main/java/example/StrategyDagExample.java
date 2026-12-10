package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJobDSL;
import merak.api.MerakStrategyStartTask;
import merak.api.MerakStrategyEndTask;
import merak.api.MerakTaskContext;
import merak.core.dag.Dag;
import merak.ExtensionRegistry;
import merak.core.task.tasknode.SerialPipelineTaskNode;

/** 将策略节点 Dag 提交到唯一 MerakEngine 的示例。 */
public final class StrategyDagExample {
    private StrategyDagExample() {}

    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "consumer_begin";

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutputInteger("number", 21);
        }
    }

    public static class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "consumer_end";

        @Override
        public void execute(MerakTaskContext context) {
            context.setResultInteger("answer", context.inputIsInteger(0, "number").get() * 2);
        }
    }

    public static int run() throws InterruptedException {
        var registry = new ExtensionRegistry().registerTask(Begin.class).registerTask(End.class);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.defaultConf().toBuilder().extensions(registry).build())) {
            var job = engine.newJob();
            job.setJobName("consumer_job");
            var start = SerialPipelineTaskNode.create("begin");
            start.addTask(engine.extensions().newTask(Begin.TASK_TYPE, job.getJobName()).get())
                    .get();
            start.setStart().getOutEdgeIndexes(new int[] {-1});
            var end = SerialPipelineTaskNode.create("end");
            end.addTask(engine.extensions().newTask(End.TASK_TYPE, job.getJobName()).get()).get();
            end.setEnd().setInEdgeIndexes(new int[] {0});
            job.setJobDSL(new MerakJobDSL(new Dag().addTaskNode(start).addTaskNode(end)));
            var result = engine.submit(job).await();
            if (result.isFailed()) throw new IllegalStateException("执行失败: " + result);
            return result.result().get("answer", Integer.class).get();
        }
    }
}
