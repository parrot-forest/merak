package merak.internal;

import merak.core.task.Task;
import merak.core.task.TaskNode;
import merak.core.task.SimpleReadyDetector;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** 编译时复制结构，执行时创建节点；不从原可变节点读取运行状态。 */
final class StrategyNodeTemplate {
    private final String name;
    private final int index;
    private final int[] inputs;
    private final int[] outputs;
    private final List<Task> pipeline;
    private final Class<?> nodeType;
    private final Supplier<? extends TaskNode<?>> factory;
    private final WeakReference<TaskNode<?>> definition;
    private final List<merak.graph.GraphPlan.TaskPlan> taskPlans;
    private final merak.graph.GraphPlan.StrategyPlan strategyPlan;
    private final List<Object> taskContext;
    private final boolean declared;
    private final merak.core.dag.StrategyControlDeclaration control;
    private final Class<?> detectorType;

    StrategyNodeTemplate(
            TaskNode<?> node,
            Supplier<? extends TaskNode<?>> factory,
            merak.core.dag.StrategyNodeDeclaration declaration,
            boolean declarationBound) {
        name = node.getTaskNodeName();
        index = node.getTaskNodeIndex();
        inputs = node.getInEdgeIndexes().clone();
        outputs = node.getOutEdgeIndexes().clone();
        pipeline = List.copyOf(node.getTaskPipeline());
        nodeType = node.getClass();
        this.factory = factory;
        definition = new WeakReference<>(node);
        declared = declaration != null;
        control =
                declaration == null
                        ? merak.core.dag.StrategyControlDeclaration.defaults()
                        : declaration.control();
        detectorType = node.getReadyDetector() == null ? null : node.getReadyDetector().getClass();
        if (pipeline.isEmpty())
            throw new IllegalArgumentException("Strategy node pipeline must contain a task");
        if (factory == null && nodeType != SerialPipelineTaskNode.class) {
            throw new UnsupportedOperationException(
                    "Custom TaskNode requires Dag.addTaskNode(definition, runFactory): "
                            + nodeType.getName());
        }
        if (declaration != null
                && (declaration.tasks().size() != pipeline.size()
                        || !declaration.tasks().stream()
                                .map(merak.core.dag.StrategyTaskDeclaration::implementation)
                                .toList()
                                .equals(pipeline.stream().map(Object::getClass).toList())))
            throw new IllegalArgumentException(
                    "Strategy declaration does not match the actual task pipeline");
        List<merak.graph.GraphPlan.TaskPlan> described = new ArrayList<>();
        taskContext = contextOf(pipeline);
        for (int i = 0; i < pipeline.size(); i++) {
            Task task = pipeline.get(i);
            if (declaration == null)
                described.add(
                        new merak.graph.GraphPlan.TaskPlan(
                                merak.graph.GraphPlan.BindingKind.LEGACY,
                                task.getClass().getName(),
                                "",
                                "",
                                merak.graph.TaskDescriptor.Effect.UNKNOWN,
                                merak.graph.TaskDescriptor.Recovery.NONE));
            else {
                var taskDeclaration = declaration.tasks().get(i);
                var descriptor = taskDeclaration.descriptor();
                described.add(
                        new merak.graph.GraphPlan.TaskPlan(
                                merak.graph.GraphPlan.BindingKind.VERSIONED,
                                descriptor.reference().type(),
                                descriptor.reference().version(),
                                descriptor.configurationSchema().sha256(),
                                descriptor.effect(),
                                descriptor.recovery(),
                                JsonConfiguration.fingerprint(taskDeclaration.configuration())));
            }
        }
        taskPlans = List.copyOf(described);
        var metadata = new java.util.LinkedHashMap<String, Object>();
        metadata.put("name", optionalName(name));
        metadata.put("inputs", Arrays.stream(inputs).boxed().toList());
        metadata.put("outputs", Arrays.stream(outputs).boxed().toList());
        metadata.put("tasks", taskContext);
        if (!control.equals(merak.core.dag.StrategyControlDeclaration.defaults())) {
            metadata.put("routing", control.routing().name());
            metadata.put("readiness", control.readiness().name());
        }
        strategyPlan =
                new merak.graph.GraphPlan.StrategyPlan(
                        nodeType.getName(),
                        declaration == null ? "" : declaration.handlerVersion(),
                        factory == null
                                ? merak.graph.GraphPlan.StrategyFactoryKind.COMPAT_INSTANCES
                                : declarationBound
                                        ? merak.graph.GraphPlan.StrategyFactoryKind
                                                .DECLARED_PER_RUN_NODE
                                        : merak.graph.GraphPlan.StrategyFactoryKind.PER_RUN_NODE,
                        JsonConfiguration.fingerprint(merak.api.Values.copyOf(metadata)),
                        control);
    }

    private static List<String> optionalName(String name) {
        return name == null ? List.of() : List.of(name);
    }

    private static List<Object> contextOf(List<Task> pipeline) {
        List<Object> context = new ArrayList<>();
        for (Task task : pipeline)
            context.add(
                    List.of(
                            task.getClass().getName(),
                            optionalName(task.getJobName()),
                            task instanceof merak.core.task.strategy.StrategyTask strategy
                                    ? optionalName(strategy.getStrategyName())
                                    : List.of()));
        return List.copyOf(context);
    }

    int index() {
        return index;
    }

    int[] inputs() {
        return inputs.clone();
    }

    List<merak.graph.GraphPlan.TaskPlan> taskPlans() {
        return taskPlans;
    }

    merak.graph.GraphPlan.StrategyPlan strategyPlan() {
        return strategyPlan;
    }

    merak.core.dag.StrategyControlDeclaration control() {
        return control;
    }

    TaskNode<?> metadata() {
        return standardNode();
    }

    TaskNode<?> newRunNode() {
        if (factory == null) return standardNode();
        TaskNode<?> node = Objects.requireNonNull(factory.get(), "Node run factory returned null");
        if (node == definition.get())
            throw new IllegalArgumentException(
                    "Node run factory must create a new node, not return its definition");
        if (node.getClass() != nodeType
                || node.getTaskNodeIndex() != index
                || !Objects.equals(node.getTaskNodeName(), name)
                || !Arrays.equals(node.getInEdgeIndexes(), inputs)
                || !Arrays.equals(node.getOutEdgeIndexes(), outputs)
                || node.isMonitor()
                || (node.getReadyDetector() == null ? null : node.getReadyDetector().getClass())
                        != detectorType
                || !node.getTaskPipeline().stream()
                        .map(Object::getClass)
                        .toList()
                        .equals(pipeline.stream().map(Object::getClass).toList())) {
            throw new IllegalArgumentException(
                    "Node run factory changed the compiled definition: " + index);
        }
        if (declared && !taskContext.equals(contextOf(node.getTaskPipeline())))
            throw new IllegalArgumentException(
                    "Node run factory changed declared task management metadata");
        if (declared)
            for (Task task : node.getTaskPipeline()) {
                if (pipeline.stream().anyMatch(prototype -> prototype == task))
                    throw new IllegalArgumentException(
                            "Declared factory returned a prototype Task");
                task.claimFactoryInstance();
            }
        if (node instanceof SerialPipelineTaskNode<?> serial) serial.claimRuntimeInstance();
        else if (!FactoryInstances.claim(node))
            throw new IllegalArgumentException(
                    "Node run factory reused a mutable runtime instance");
        node.checkAddTaskToJobInfo();
        if (control.readiness()
                == merak.core.dag.StrategyControlDeclaration.Readiness.DECLARED_JOIN)
            node.setReadyDetector(new SimpleReadyDetector().setTaskNode(node));
        node.setInEdgeIndexes(inputs.clone()).getOutEdgeIndexes(outputs.clone());
        node.setTaskNode(new ArrayList<>(node.getTaskPipeline()));
        return node;
    }

    private TaskNode<?> standardNode() {
        TaskNode<?> node = SerialPipelineTaskNode.create(name);
        node.setTaskNodeIndex(index)
                .setInEdgeIndexes(inputs.clone())
                .getOutEdgeIndexes(outputs.clone());
        node.setTaskNode(new ArrayList<>(pipeline));
        return node;
    }
}
