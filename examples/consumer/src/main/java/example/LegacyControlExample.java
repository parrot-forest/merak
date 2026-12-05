package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.core.task.TaskContext;
import merak.core.task.TaskInputs;
import merak.core.task.TaskNode;
import merak.core.task.TaskNodeEdge;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import java.util.List;
import java.util.Map;

/** 旧路由过滤器与显式Join迁移；仅使用发布JAR中的公共API。 */
public final class LegacyControlExample {
    private LegacyControlExample() {}

    public static final class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "legacy_control_begin";

        @Override
        public void merakStrategyStartExecute(MerakTaskContext context) {
            context.setOutput("value", 21);
        }
    }

    public static final class Work extends AsyncStrategyTask {
        public static final String TASK_TYPE = "legacy_control_work";

        @Override
        public java.util.concurrent.CompletionStage<TaskOutcome> executeAsync(
                AsyncTaskContext context) {
            return java.util.concurrent.CompletableFuture.completedFuture(
                    new TaskOutcome(Values.of("value", 42), Values.empty()));
        }
    }

    public static final class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "legacy_control_end";

        @Override
        public void merakStrategyEndExecute(MerakTaskContext context) {
            context.setResult(
                    "answer",
                    context.inputs().values().stream()
                            .mapToInt(value -> value.require("value", Integer.class))
                            .sum());
        }
    }

    public static final class Router extends SerialPipelineTaskNode<Values> {
        private String side;

        public Router() {
            super("router");
        }

        @Override
        public void onReceiveTaskInputs(TaskContext context, TaskInputs<Values> inputs) {
            side = context.asMerakContext().parameters().require("side", String.class);
        }

        @Override
        public <E> List<TaskNodeEdge<E>> onToOutNode(List<TaskNodeEdge<E>> offered) {
            return offered.stream()
                    .filter(
                            edge ->
                                    side.equals("all")
                                            || side.equals("left") && edge.getEdge().equals(8)
                                            || side.equals("right") && edge.getEdge().equals(9))
                    .toList();
        }
    }

    public static final class Join extends SerialPipelineTaskNode<Values> {
        public Join() {
            super("join");
        }

        @Override
        public boolean onReady() {
            throw new IllegalStateException("The declared join replaces this callback");
        }
    }

    private static TaskNode<?> node(int index) {
        TaskNode<?> node =
                index == 7
                        ? new Router()
                        : index == -1 ? new Join() : SerialPipelineTaskNode.create("node" + index);
        Task task = index == 0 ? new Begin() : index == -1 ? new End() : new Work();
        task.setJobName("legacy_controls").initBaseTask();
        node.setTaskNodeIndex(index).setTaskNode(List.of(task));
        if (index == 0) node.setStart().getOutEdgeIndexes(new int[] {7});
        else if (index == -1) node.setEnd().setInEdgeIndexes(new int[] {8, 9});
        else
            node.setInEdgeIndexes(new int[] {index == 7 ? 0 : 7})
                    .getOutEdgeIndexes(index == 7 ? new int[] {8, 9} : new int[] {-1});
        return node;
    }

    public static int run() throws Exception {
        var dag = new Dag();
        for (int index : new int[] {0, 7, 8, 9, -1}) {
            var prototype = node(index);
            var task = prototype.getTaskPipeline().get(0);
            var control =
                    index == 7
                            ? new StrategyControlDeclaration(
                                    NodeControls.branch(
                                            Map.of("left", "node.8", "right", "node.9")),
                                    StrategyControlDeclaration.Routing.FILTER_DECLARED_OUTPUTS,
                                    StrategyControlDeclaration.Readiness.LEGACY_CALLBACK)
                            : index == -1
                                    ? new StrategyControlDeclaration(
                                            NodeControls.join(JoinPolicy.ALL_TERMINAL),
                                            StrategyControlDeclaration.Routing.STATIC,
                                            StrategyControlDeclaration.Readiness.DECLARED_JOIN)
                                    : StrategyControlDeclaration.defaults();
            var declaration =
                    new StrategyNodeDeclaration(
                            "node-hooks-1",
                            List.of(
                                    new StrategyTaskDeclaration(
                                            task.getClass(),
                                            TaskDescriptor.inMemory(
                                                    "legacy-control."
                                                            + task.getClass().getSimpleName(),
                                                    "1"),
                                            Values.empty())),
                            control);
            dag.addDeclaredTaskNode(prototype, declaration, ignored -> node(index));
        }
        var publication =
                PublishedGraph.prepare(
                        "legacy-controls",
                        "1",
                        "handlers-1",
                        StrategyGraphs.compile("legacy", dag));
        var registry = new GraphRegistry().publish(publication, "stable");
        int total = 0;
        var plan = publication.graph().plan();
        if (!plan.toJson().contains("FILTER_DECLARED_OUTPUTS")
                || !plan.toJson().contains("DECLARED_JOIN"))
            throw new IllegalStateException("Plan does not expose the legacy control adaptation");
        try (var engine =
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(1).build())) {
            for (String side : List.of("left", "right", "none", "all")) {
                var handle =
                        engine.submit(
                                MerakJob.referenced(
                                                "legacy",
                                                registry.selectAlias("legacy-controls", "stable"))
                                        .withParameters(Values.of("side", side)));
                var result = handle.await();
                if (!result.isSucceed())
                    throw new IllegalStateException("Legacy control run failed", result.cause());
                if (!publication.reference().equals(handle.graphReference().orElseThrow()))
                    throw new IllegalStateException("Publication identity changed");
                if (side.equals("none")
                        && (handle.nodeSnapshots().get("node.8").attemptsStarted() != 0
                                || handle.nodeSnapshots().get("node.9").attemptsStarted() != 0))
                    throw new IllegalStateException("Unselected legacy paths created attempts");
                total += result.getInteger("answer").get();
            }
            if (engine.resourceStatistics().retainedAttemptRecords() != 0
                    || engine.resourceStatistics().reservedNodeActors() != 0)
                throw new IllegalStateException("Legacy control run retained resources");
        }
        return total;
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
