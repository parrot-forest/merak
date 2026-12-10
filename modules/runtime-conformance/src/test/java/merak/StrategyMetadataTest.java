package merak;

import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.api.MerakTaskContext;
import merak.core.task.TaskInputs;
import merak.core.task.TaskNode;
import merak.core.task.TaskOutput;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class StrategyMetadataTest {
    static final AtomicInteger EXECUTIONS = new AtomicInteger(),
            POSTS = new AtomicInteger(),
            HOOKS = new AtomicInteger();

    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "metadata_begin";

        @Override
        public void execute(MerakTaskContext context) {
            EXECUTIONS.incrementAndGet();
            context.setOutput("n", context.parameters().require("n", Integer.class));
        }
    }

    public static class Multiply extends MerakStrategyTask {
        public static final String TASK_TYPE = "metadata_multiply";
        private final int factor;

        public Multiply(int factor) {
            this.factor = factor;
        }

        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {
            POSTS.incrementAndGet();
        }

        @Override
        public void execute(MerakTaskContext context) {
            EXECUTIONS.incrementAndGet();
            int value =
                    context.output()
                            .get("n")
                            .map(Integer.class::cast)
                            .orElseGet(() -> context.input("node.0").require("n", Integer.class));
            context.setOutput("n", value * factor);
        }
    }

    public static class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "metadata_end";

        @Override
        public void execute(MerakTaskContext context) {
            EXECUTIONS.incrementAndGet();
            context.setResult("answer", context.input("node.7").require("n", Integer.class));
        }
    }

    public static class HookNode extends SerialPipelineTaskNode<Values> {
        public HookNode() {
            super("PRIVATE_NODE_NAME");
        }

        @Override
        public void onReceiveTaskInputs(MerakTaskContext context, TaskInputs<Values> inputs) {
            HOOKS.incrementAndGet();
            context.setOutputBoolean("hook", true);
        }

        @Override
        public void onSendTaskOutput(MerakTaskContext context, TaskOutput<Values> output) {
            HOOKS.incrementAndGet();
        }
    }

    static Task initialized(Task task, String strategyName) {
        task.setJobName("PRIVATE_JOB_NAME").initBaseTask();
        if (task instanceof merak.api.MerakStrategyTask strategy)
            strategy.setStrategyName(strategyName);
        return task;
    }

    static TaskNode<?> node(int index, List<Task> tasks) {
        TaskNode<?> node =
                index == 7 ? new HookNode() : SerialPipelineTaskNode.create("terminal" + index);
        node.setTaskNodeIndex(index);
        node.setTaskNode(new ArrayList<>(tasks));
        if (index == 0) node.setStart().getOutEdgeIndexes(new int[] {7});
        else if (index == -1) node.setEnd().setInEdgeIndexes(new int[] {7});
        else node.setInEdgeIndexes(new int[] {0}).getOutEdgeIndexes(new int[] {-1});
        return node;
    }

    static TaskNode<?> runtimeNode(int index, StrategyNodeDeclaration declaration) {
        if (index == 0) return node(0, List.of(initialized(new Begin(), "")));
        if (index == -1) return node(-1, List.of(initialized(new End(), "")));
        var tasks = new ArrayList<Task>();
        for (int i = 0; i < declaration.tasks().size(); i++) {
            int factor =
                    (Integer)
                            declaration
                                    .tasks()
                                    .get(i)
                                    .configuration()
                                    .require("nested", Map.class)
                                    .get("factor");
            tasks.add(initialized(new Multiply(factor), "stage" + i));
        }
        return node(7, tasks);
    }

    static StrategyTaskDeclaration declaration(
            Class<? extends Task> type, String taskType, Values configuration) {
        return new StrategyTaskDeclaration(
                type,
                new TaskDescriptor(
                        new TaskReference(taskType, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE),
                configuration);
    }

    record Fixture(
            Dag dag,
            List<TaskNode<?>> prototypes,
            AtomicInteger factories,
            Map<String, Object> mutableConfig,
            AtomicReference<Function<StrategyNodeDeclaration, TaskNode<?>>> middleFactory) {}

    static Fixture fixture(boolean declared) {
        var mutable = new LinkedHashMap<String, Object>();
        mutable.put("factor", 2);
        mutable.put("private", "PRIVATE_CONFIG_VALUE");
        var begin = node(0, List.of(initialized(new Begin(), "")));
        var middle =
                node(
                        7,
                        List.of(
                                initialized(new Multiply(0), "stage0"),
                                initialized(new Multiply(0), "stage1")));
        var end = node(-1, List.of(initialized(new End(), "")));
        var prototypes = List.of(begin, middle, end);
        var declarations =
                List.of(
                        new StrategyNodeDeclaration(
                                "node-hooks-1",
                                List.of(declaration(Begin.class, Begin.TASK_TYPE, Values.empty())),
                                merak.graph.NodeControls.defaults()),
                        new StrategyNodeDeclaration(
                                "node-hooks-1",
                                List.of(
                                        declaration(
                                                Multiply.class,
                                                Multiply.TASK_TYPE,
                                                Values.of("nested", mutable)),
                                        declaration(
                                                Multiply.class,
                                                Multiply.TASK_TYPE,
                                                Values.of("nested", Map.of("factor", 3)))),
                                merak.graph.NodeControls.defaults()),
                        new StrategyNodeDeclaration(
                                "node-hooks-1",
                                List.of(declaration(End.class, End.TASK_TYPE, Values.empty())),
                                merak.graph.NodeControls.defaults()));
        var factories = new AtomicInteger();
        var control =
                new AtomicReference<Function<StrategyNodeDeclaration, TaskNode<?>>>(
                        value -> runtimeNode(7, value));
        var dag = new Dag();
        for (int i = 0; i < prototypes.size(); i++) {
            int index = prototypes.get(i).getTaskNodeIndex();
            var contract = declarations.get(i);
            Function<StrategyNodeDeclaration, TaskNode<?>> factory =
                    value -> {
                        factories.incrementAndGet();
                        return index == 7 ? control.get().apply(value) : runtimeNode(index, value);
                    };
            if (declared) dag.addDeclaredTaskNode(prototypes.get(i), contract, factory);
            else dag.addTaskNode(prototypes.get(i), () -> factory.apply(contract));
        }
        return new Fixture(dag, prototypes, factories, mutable, control);
    }

    static void reset() {
        EXECUTIONS.set(0);
        POSTS.set(0);
        HOOKS.set(0);
    }

    static MerakJob job(ActorAgentGraph graph) {
        return MerakJob.of("run", graph).withParameters(Values.of("n", 21));
    }

    private static ActorAgentGraph graphWithDeclaredWriteStop(TaskDescriptor.StopContract stop) {
        var fixture = fixture(false);
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("metadata.write", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.WRITE,
                        TaskDescriptor.Recovery.IDEMPOTENT,
                        stop);
        var dag = new Dag();
        for (var prototype : fixture.prototypes()) {
            int index = prototype.getTaskNodeIndex();
            var tasks =
                    switch (index) {
                        case 0 ->
                                List.of(declaration(Begin.class, Begin.TASK_TYPE, Values.empty()));
                        case -1 -> List.of(declaration(End.class, End.TASK_TYPE, Values.empty()));
                        default ->
                                List.of(
                                        new StrategyTaskDeclaration(
                                                Multiply.class,
                                                descriptor,
                                                Values.of("nested", Map.of("factor", 2))),
                                        new StrategyTaskDeclaration(
                                                Multiply.class,
                                                descriptor,
                                                Values.of("nested", Map.of("factor", 3))));
                    };
            var contract =
                    new StrategyNodeDeclaration(
                            "node-hooks-1", tasks, merak.graph.NodeControls.defaults());
            dag.addDeclaredTaskNode(
                    prototype,
                    contract,
                    declaration -> {
                        fixture.factories().incrementAndGet();
                        return runtimeNode(index, declaration);
                    });
        }
        var graph = StrategyGraphs.compile("declared-write", dag);
        assertEquals(0, fixture.factories().get());
        return graph;
    }

    @Test
    void declaredStrategyStopContractParticipatesInTheSameTaskPlanAndGraphIdentity() {
        var explicit =
                graphWithDeclaredWriteStop(TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT).plan();
        var absent = graphWithDeclaredWriteStop(TaskDescriptor.StopContract.NONE).plan();
        for (var task : explicit.nodes().get("node.7").taskBindings()) {
            assertEquals(TaskDescriptor.StopContract.CANCEL_ACK_NO_EFFECT, task.stopContract());
            assertEquals(TaskDescriptor.Effect.WRITE, task.effect());
            assertEquals(TaskDescriptor.Recovery.IDEMPOTENT, task.recovery());
        }
        assertNotEquals(absent.definitionHash("host.1"), explicit.definitionHash("host.1"));
    }

    @Test
    void legacyPipelineIsFullyDescribedAndCountedWithoutInvokingFactoriesOrBusinessExecution()
            throws Exception {
        var fixture = fixture(false);
        reset();
        var graph = StrategyGraphs.compile("definition", fixture.dag());
        var plan = graph.plan();
        assertEquals(4, plan.taskCount());
        assertEquals(3, plan.executionFactoryCount());
        var middle = plan.nodes().get("node.7");
        assertEquals(2, middle.pipelineSize());
        assertEquals(1, middle.executionFactoryCount());
        assertEquals(2, middle.taskBindings().size());
        assertTrue(
                middle.taskBindings().stream()
                        .allMatch(task -> task.binding() == GraphPlan.BindingKind.UNVERSIONED));
        assertEquals(Multiply.class.getName(), middle.taskBindings().get(0).type());
        assertEquals(HookNode.class.getName(), middle.strategies().get(0).implementation());
        assertEquals(
                GraphPlan.StrategyFactoryKind.PER_RUN_NODE,
                middle.strategies().get(0).factoryKind());
        assertThrows(UnsupportedOperationException.class, () -> middle.strategies().clear());
        assertEquals(0, fixture.factories().get());
        assertEquals(0, EXECUTIONS.get());
        assertThrows(
                IllegalArgumentException.class,
                () -> PublishedGraph.prepare("legacy", "1", "h", graph));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    126,
                    engine.submit(job(graph)).await().result().get("answer", Integer.class).get());
        }
        assertEquals(3, fixture.factories().get());
        assertEquals(4, EXECUTIONS.get());
        assertEquals(2, POSTS.get());
        assertEquals(2, HOOKS.get());
    }

    @Test
    void declaredFactoriesReceiveFrozenConfigurationsAndPublishReusableGraphWithNodeHooks()
            throws Exception {
        var fixture = fixture(true);
        reset();
        fixture.mutableConfig().put("factor", 999);
        var graph = StrategyGraphs.compile("definition", fixture.dag());
        var published = PublishedGraph.prepare("strategy", "1", "release-1", graph);
        assertEquals(0, fixture.factories().get());
        assertEquals(0, EXECUTIONS.get());
        var plan = graph.plan();
        assertTrue(
                plan.nodes().values().stream()
                        .flatMap(node -> node.taskBindings().stream())
                        .allMatch(task -> task.binding() == GraphPlan.BindingKind.VERSIONED));
        String json = plan.toJson();
        assertFalse(json.contains("PRIVATE_CONFIG_VALUE"));
        assertFalse(json.contains("PRIVATE_NODE_NAME"));
        assertFalse(json.contains("PRIVATE_JOB_NAME"));
        fixture.prototypes().get(1).getTaskPipeline().clear();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(32)
                                .maxActiveJobs(8)
                                .build())) {
            var first = engine.submit(job(published.graph()));
            var second = engine.submit(job(published.graph()));
            assertEquals(126, first.await().result().get("answer", Integer.class).get());
            assertEquals(126, second.await().result().get("answer", Integer.class).get());
            assertEquals(published.reference(), first.graphReference().orElseThrow());
            assertEquals(published.reference(), second.graphReference().orElseThrow());
        }
        assertEquals(6, fixture.factories().get());
        assertEquals(8, EXECUTIONS.get());
        assertEquals(4, POSTS.get());
        assertEquals(4, HOOKS.get());
    }

    @Test
    void declarationsFollowDagSubmissionSnapshotsAndCompilerPlanKeepsTheFullPipeline()
            throws Exception {
        var fixture = fixture(true);
        reset();
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var source = engine.newJob();
            source.setJobName("dsl");
            source.setParamInteger("n", 7);
            source.setJobDSL(new MerakJobDSL(fixture.dag()));
            var handle = engine.submit(source);
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(4, handle.plan().orElseThrow().taskCount());
            assertEquals(
                    "1",
                    handle.plan()
                            .orElseThrow()
                            .nodes()
                            .get("node.7")
                            .taskBindings()
                            .get(1)
                            .version());
            assertEquals(
                    "node-hooks-1",
                    handle.plan()
                            .orElseThrow()
                            .nodes()
                            .get("node.7")
                            .strategies()
                            .get(0)
                            .handlerVersion());
        }
    }

    @Test
    void logicalTaskLimitsIncludeWrappedLegacyTasksAndEmptyPipelinesAreRejected() {
        var fixture = fixture(false);
        reset();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        StrategyGraphs.compile(
                                "limit",
                                fixture.dag(),
                                GraphLimits.defaults().toBuilder().maxTasks(3).build()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        StrategyGraphs.compile(
                                "limit",
                                fixture.dag(),
                                GraphLimits.defaults().toBuilder().maxTasksPerNode(1).build()));
        assertEquals(0, fixture.factories().get());
        assertEquals(0, EXECUTIONS.get());
        assertEquals(
                4,
                StrategyGraphs.compile(
                                "allowed",
                                fixture.dag(),
                                GraphLimits.defaults().toBuilder()
                                        .maxTasks(4)
                                        .maxTasksPerNode(2)
                                        .build())
                        .plan()
                        .taskCount());
        fixture.prototypes().get(1).setTaskNode(List.of());
        assertThrows(
                IllegalArgumentException.class,
                () -> StrategyGraphs.compile("empty", fixture.dag()));
    }

    @Test
    void declarationLengthAndImplementationMismatchFailBeforeCallingRuntimeFactory() {
        var fixture = fixture(false);
        var middle = fixture.prototypes().get(1);
        fixture.dag()
                .declareNode(
                        middle,
                        new StrategyNodeDeclaration(
                                "h",
                                List.of(declaration(End.class, "wrong", Values.empty())),
                                merak.graph.NodeControls.defaults()));
        assertThrows(
                IllegalArgumentException.class, () -> StrategyGraphs.compile("bad", fixture.dag()));
        assertEquals(0, fixture.factories().get());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new StrategyNodeDeclaration(
                                " ",
                                List.of(declaration(Begin.class, "a", Values.empty())),
                                merak.graph.NodeControls.defaults()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new StrategyNodeDeclaration(
                                "h", List.of(), merak.graph.NodeControls.defaults()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        fixture.dag()
                                .declareNode(
                                        middle, fixture.dag().declaration(middle).orElseThrow()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        fixture.dag()
                                .declareNode(
                                        node(7, List.of()),
                                        fixture.dag().declaration(middle).orElseThrow()));
        var wrongClass = fixture(false);
        wrongClass
                .dag()
                .declareNode(
                        wrongClass.prototypes().get(1),
                        new StrategyNodeDeclaration(
                                "h",
                                List.of(
                                        declaration(End.class, "wrong", Values.empty()),
                                        declaration(Multiply.class, "m", Values.empty())),
                                merak.graph.NodeControls.defaults()));
        assertThrows(
                IllegalArgumentException.class,
                () -> StrategyGraphs.compile("wrong_class", wrongClass.dag()));
        assertEquals(0, wrongClass.factories().get());
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("schema", "1"),
                        ConfigurationSchema.of(
                                "{\"required\":[\"factor\"],\"properties\":{\"factor\":{\"type\":\"integer\"}}}"),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new StrategyTaskDeclaration(
                                Multiply.class, descriptor, Values.of("factor", "invalid")));
    }

    @Test
    void changedManagementNamesPrototypeTasksAndCachedTaskInstancesAreRejectedBeforeTheyExecute()
            throws Exception {
        for (int mode = 0; mode < 3; mode++) {
            var fixture = fixture(true);
            reset();
            var graph = StrategyGraphs.compile("definition", fixture.dag());
            int selected = mode;
            var cached = new AtomicReference<List<Task>>();
            fixture.middleFactory()
                    .set(
                            declaration -> {
                                var runtime = runtimeNode(7, declaration);
                                if (selected == 0)
                                    runtime.getTaskPipeline()
                                            .forEach(task -> task.setJobName("changed"));
                                if (selected == 1)
                                    runtime.setTaskNode(
                                            fixture.prototypes().get(1).getTaskPipeline());
                                if (selected == 2) {
                                    if (cached.get() == null) cached.set(runtime.getTaskPipeline());
                                    else runtime.setTaskNode(cached.get());
                                }
                                return runtime;
                            });
            try (var engine =
                    MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
                if (mode == 2) assertTrue(engine.submit(job(graph)).await().isSucceed());
                var result = engine.submit(job(graph)).await();
                assertTrue(result.isFailed());
                assertInstanceOf(IllegalArgumentException.class, result.cause());
                assertFalse(result.outputs().containsKey("node.7"));
                assertTrue(result.result().asMap().isEmpty());
            }
        }
    }

    @Test
    void declarationAndKnownManagementMetadataAffectThePublishedDefinitionIdentity() {
        var first = fixture(true);
        var second = fixture(true);
        var graph = StrategyGraphs.compile("a", first.dag());
        assertEquals(
                graph.plan().definitionHash("h"),
                StrategyGraphs.compile("b", second.dag()).plan().definitionHash("h"));
        second.prototypes().get(0).getTaskPipeline().get(0).setJobName("different");
        assertNotEquals(
                graph.plan().definitionHash("h"),
                StrategyGraphs.compile("b", second.dag()).plan().definitionHash("h"));
        var shared = fixture(false);
        for (var node : shared.prototypes()) {
            var declarations =
                    node.getTaskPipeline().stream()
                            .map(
                                    task ->
                                            declaration(
                                                    task.getClass(),
                                                    task.getClass().getName(),
                                                    Values.empty()))
                            .toList();
            shared.dag()
                    .declareNode(
                            node,
                            new StrategyNodeDeclaration(
                                    "explicit", declarations, merak.graph.NodeControls.defaults()));
        }
        var described = StrategyGraphs.compile("shared", shared.dag());
        assertThrows(IllegalArgumentException.class, () -> described.plan().definitionHash("h"));
    }

    @Test
    void declaredStrategyPublicationResolvesFromJsonAndAppliesLogicalPipelineLimits()
            throws Exception {
        var fixture = fixture(true);
        reset();
        var graph = StrategyGraphs.compile("definition", fixture.dag());
        var pub = PublishedGraph.prepare("g", "1", "h", graph);
        var registry = new GraphRegistry().publish(pub);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var json = mapper.createObjectNode();
        json.put("schemaVersion", 1);
        json.set("graphRef", mapper.valueToTree(pub.reference()));
        var parser =
                new JsonGraphParser(
                        new TaskRegistry(), JsonGraphParser.Limits.defaults(), registry);
        var parsed = parser.parse(json.toString());
        assertSame(pub.graph(), parsed);
        assertEquals(0, fixture.factories().get());
        var limited =
                new JsonGraphParser(
                        new TaskRegistry(),
                        JsonGraphParser.Limits.defaults().toBuilder().maxTasksPerNode(1).build(),
                        registry);
        assertThrows(IllegalArgumentException.class, () -> limited.parse(json.toString()));
        assertEquals(0, fixture.factories().get());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    126,
                    engine.submit(job(parsed)).await().result().get("answer", Integer.class).get());
        }
    }

    @Test
    void sameTaskVersionCannotDeclareConflictingImplementationsOrSchemasWithinOneGraph() {
        for (boolean schema : new boolean[] {false, true}) {
            var fixture = fixture(false);
            var node = fixture.prototypes().get(1);
            var first = declaration(Multiply.class, "same", Values.empty());
            var second =
                    schema
                            ? new StrategyTaskDeclaration(
                                    Multiply.class,
                                    new TaskDescriptor(
                                            first.descriptor().reference(),
                                            ConfigurationSchema.of(
                                                    "{\"additionalProperties\":false}"),
                                            TaskDescriptor.Effect.PURE,
                                            TaskDescriptor.Recovery.REPLAY_SAFE,
                                            merak.graph.TaskDescriptor.StopContract.NONE),
                                    Values.empty())
                            : declaration(End.class, "same", Values.empty());
            fixture.dag()
                    .declareNode(
                            node,
                            new StrategyNodeDeclaration(
                                    "h",
                                    List.of(first, second),
                                    merak.graph.NodeControls.defaults()));
            var error =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> StrategyGraphs.compile("conflicting", fixture.dag()));
            assertEquals("Conflicting strategy task version declarations", error.getMessage());
            assertEquals(0, fixture.factories().get());
        }
    }
}
