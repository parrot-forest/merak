package example;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.MerakStrategyStartTask;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.core.dag.Dag;
import merak.core.dag.StrategyNodeDeclaration;
import merak.core.dag.StrategyTaskDeclaration;
import merak.core.task.Task;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.GraphRegistry;
import merak.graph.PublishedGraph;
import merak.graph.StrategyGraphs;
import merak.graph.TaskDescriptor;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** 用冻结配置创建原策略节点，纯编译后发布到同一执行入口。 */
public final class StrategyPublicationExample {
    private StrategyPublicationExample() {}

    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "published_begin";
        private final int value;

        public Begin(int value) {
            this.value = value;
        }

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutputInteger("number", value);
        }
    }

    private static TaskNode<?> node(boolean start, int value) {
        Task task = start ? new Begin(value) : new StrategyDagExample.End();
        task.setJobName("consumer_definition").initBaseTask();
        var node = SerialPipelineTaskNode.create(start ? "start" : "end");
        node.setTaskNode(List.of(task));
        if (start) node.setStart().getOutEdgeIndexes(new int[] {-1});
        else node.setEnd().setInEdgeIndexes(new int[] {0});
        return node;
    }

    public static int run() throws Exception {
        var factories = new AtomicInteger();
        var begin = node(true, 0);
        var end = node(false, 0);
        var startDeclaration =
                new StrategyNodeDeclaration(
                        "nodes-1",
                        List.of(
                                new StrategyTaskDeclaration(
                                        Begin.class,
                                        TaskDescriptor.inMemory("begin", "1"),
                                        Values.of("value", 21))),
                        merak.graph.NodeControls.defaults());
        var endDeclaration =
                new StrategyNodeDeclaration(
                        "nodes-1",
                        List.of(
                                new StrategyTaskDeclaration(
                                        StrategyDagExample.End.class,
                                        TaskDescriptor.inMemory("end", "1"),
                                        Values.empty())),
                        merak.graph.NodeControls.defaults());
        var dag =
                new Dag()
                        .addDeclaredTaskNode(
                                begin,
                                startDeclaration,
                                declaration -> {
                                    factories.incrementAndGet();
                                    return node(
                                            true,
                                            declaration
                                                    .tasks()
                                                    .get(0)
                                                    .configuration()
                                                    .require("value", Integer.class));
                                })
                        .addDeclaredTaskNode(
                                end,
                                endDeclaration,
                                declaration -> {
                                    factories.incrementAndGet();
                                    return node(false, 0);
                                });
        var graph = StrategyGraphs.compile("strategy_definition", dag);
        var publication = PublishedGraph.prepare("strategy", "1", "release-1", graph);
        var registry = new GraphRegistry().publish(publication, "stable");
        if (factories.get() != 0
                || graph.plan().taskCount() != 2
                || graph.plan().executionFactoryCount() != 2)
            throw new IllegalStateException("Wrong pure strategy compilation");
        try (var engine = MerakEngine.createAndStart()) {
            var job =
                    MerakJob.referenced(
                            "strategy_publication", registry.selectAlias("strategy", "stable"));
            for (int i = 0; i < 2; i++) {
                var handle = engine.submit(job);
                if (handle.await().result().get("answer", Integer.class).get() != 42
                        || !handle.graphReference().orElseThrow().equals(publication.reference()))
                    throw new IllegalStateException("Wrong strategy publication result");
            }
            if (factories.get() != 4)
                throw new IllegalStateException("Runtime nodes must be created per run");
            var projected =
                    publication
                            .graph()
                            .withOutputMapping(
                                    java.util.Map.of(
                                            "selected",
                                            merak.graph.ValueBinding.required(
                                                    merak.graph.ValueReference.result(
                                                            "node.-1", "answer"))));
            if (projected.graphReference().isPresent())
                throw new IllegalStateException(
                        "Projection must prepare a new publication identity");
            var result = engine.submit(MerakJob.of("projected_strategy", projected)).await();
            if (!result.isSucceed()
                    || !result.result().asMap().equals(java.util.Map.of("selected", 42))
                    || factories.get() != 6)
                throw new IllegalStateException("Compiled strategy projection failed");
            return 42;
        }
    }
}
