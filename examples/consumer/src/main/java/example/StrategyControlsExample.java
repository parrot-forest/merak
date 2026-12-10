package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.api.MerakTaskContext;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import java.util.List;
import java.util.Map;

/** 策略任务使用正式分支选择与Join；仅使用发布JAR中的公共API。 */
public final class StrategyControlsExample {
    private StrategyControlsExample() {}

    public static final class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "strategy_control_begin";

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutput("value", 21);
        }
    }

    public static final class Work extends AsyncStrategyTask {
        public static final String TASK_TYPE = "strategy_control_work";

        @Override
        public java.util.concurrent.CompletionStage<TaskOutcome> executeAsync(
                AsyncTaskContext context) {
            return java.util.concurrent.CompletableFuture.completedFuture(
                    new TaskOutcome(
                            Values.of("value", 42),
                            Values.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
        }
    }

    public static final class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "strategy_control_end";

        @Override
        public void execute(MerakTaskContext context) {
            context.setResult(
                    "answer",
                    context.inputs().values().stream()
                            .mapToInt(value -> value.require("value", Integer.class))
                            .sum());
        }
    }

    public static final class Router extends SerialPipelineTaskNode<Values> {
        public Router() {
            super("router");
        }

        @Override
        public void onSendTaskOutput(
                MerakTaskContext context, merak.core.task.TaskOutput<Values> output) {
            String side = context.parameters().require("side", String.class);
            java.util.Set<String> selected =
                    switch (side) {
                        case "left" -> java.util.Set.of("left");
                        case "right" -> java.util.Set.of("right");
                        case "none" -> java.util.Set.of();
                        case "all" -> context.allowedBranches();
                        default -> throw new IllegalArgumentException("Unknown branch selection");
                    };
            context.selectBranches(selected);
        }
    }

    private static TaskNode<?> node(int index) {
        TaskNode<?> node =
                index == 7 ? new Router() : SerialPipelineTaskNode.create("node" + index);
        Task task = index == 0 ? new Begin() : index == -1 ? new End() : new Work();
        task.setJobName("strategy_controls").initBaseTask();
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
            var controls =
                    index == 7
                            ? NodeControls.branch(Map.of("left", "node.8", "right", "node.9"))
                            : index == -1
                                    ? NodeControls.join(JoinPolicy.ALL_TERMINAL)
                                    : NodeControls.defaults();
            var declaration =
                    new StrategyNodeDeclaration(
                            "node-hooks-1",
                            List.of(
                                    new StrategyTaskDeclaration(
                                            task.getClass(),
                                            TaskDescriptor.inMemory(
                                                    "strategy-control."
                                                            + task.getClass().getSimpleName(),
                                                    "1"),
                                            Values.empty())),
                            controls);
            dag.addDeclaredTaskNode(prototype, declaration, ignored -> node(index));
        }
        var publication =
                PublishedGraph.prepare(
                        "strategy-controls",
                        "1",
                        "handlers-1",
                        StrategyGraphs.compile("strategy", dag));
        var registry = new GraphRegistry().publish(publication, "stable");
        int total = 0;
        var plan = publication.graph().plan();
        if (!plan.nodes()
                        .get("node.7")
                        .controls()
                        .ports()
                        .equals(Map.of("left", "node.8", "right", "node.9"))
                || plan.nodes().get("node.-1").controls().join() != JoinPolicy.ALL_TERMINAL)
            throw new IllegalStateException("Plan does not expose the declared controls");
        try (var engine =
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(1).build())) {
            for (String side : List.of("left", "right", "none", "all")) {
                var handle =
                        engine.submit(
                                MerakJob.referenced(
                                                "strategy",
                                                registry.selectAlias("strategy-controls", "stable"))
                                        .withParameters(Values.of("side", side)));
                var result = handle.await();
                if (!result.isSucceed())
                    throw new IllegalStateException("Strategy control run failed", result.cause());
                if (!publication.reference().equals(handle.graphReference().orElseThrow()))
                    throw new IllegalStateException("Publication identity changed");
                if (side.equals("none")
                        && (handle.nodeSnapshots().get("node.8").attemptsStarted() != 0
                                || handle.nodeSnapshots().get("node.9").attemptsStarted() != 0))
                    throw new IllegalStateException("Unselected paths created attempts");
                total += result.result().get("answer", Integer.class).get();
            }
            if (engine.resourceStatistics().retainedAttemptRecords() != 0
                    || engine.resourceStatistics().reservedNodeCells() != 0)
                throw new IllegalStateException("Strategy control run retained resources");
        }
        return total;
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
