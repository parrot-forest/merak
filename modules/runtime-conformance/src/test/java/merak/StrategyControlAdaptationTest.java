package merak;

import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class StrategyControlAdaptationTest {
    enum Route {
        ALL,
        LEFT,
        RIGHT,
        NONE,
        NULL,
        DUPLICATE,
        FORGED,
        THROW,
        MUTATE_OFFER,
        MUTATE_NODE
    }

    record Scenario(
            Route route,
            boolean async,
            boolean whole,
            AtomicInteger routes,
            AtomicInteger readiness,
            AtomicInteger executed,
            AtomicInteger factories,
            RuntimeException failure,
            AtomicReference<CompletableFuture<TaskOutcome>> pending,
            CountDownLatch entered) {
        Scenario(Route route, boolean async) {
            this(route, async, false);
        }

        Scenario(Route route, boolean async, boolean whole) {
            this(
                    route,
                    async,
                    whole,
                    new AtomicInteger(),
                    new AtomicInteger(),
                    new AtomicInteger(),
                    new AtomicInteger(),
                    new IllegalArgumentException("condition"),
                    new AtomicReference<>(),
                    new CountDownLatch(1));
        }
    }

    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "control_begin";

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutput("seed", 21);
        }
    }

    public static class Body extends MerakStrategyTask {
        public static final String TASK_TYPE = "control_body";
        final Scenario scenario;
        final int index;

        Body(Scenario scenario, int index) {
            this.scenario = scenario;
            this.index = index;
        }

        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {}

        @Override
        public void execute(MerakTaskContext context) {
            scenario.executed().incrementAndGet();
            context.setOutput("value", index == 7 ? 21 : 42);
        }
    }

    public static class AsyncBody extends AsyncStrategyTask {
        public static final String TASK_TYPE = "control_async_body";
        final Scenario scenario;

        AsyncBody(Scenario scenario) {
            this.scenario = scenario;
        }

        @Override
        public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
            scenario.executed().incrementAndGet();
            assertEquals(Set.of("left", "right"), context.allowedBranches());
            scenario.entered().countDown();
            if (scenario.pending().get() != null) return scenario.pending().get();
            return CompletableFuture.completedFuture(
                    new TaskOutcome(
                            Values.of("value", 21),
                            Values.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
        }
    }

    public static class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "control_end";

        @Override
        public void execute(MerakTaskContext context) {
            context.setResult(
                    "answer",
                    context.inputs().values().stream()
                            .mapToInt(value -> value.require("value", Integer.class))
                            .sum());
            assertEquals(2, context.inputOutcomes().size());
        }
    }

    static class RoutedNode extends SerialPipelineTaskNode<Values> {
        final Scenario scenario;

        RoutedNode(Scenario scenario) {
            super("router");
            this.scenario = scenario;
        }

        @Override
        public void onSendTaskOutput(
                MerakTaskContext context, merak.core.task.TaskOutput<Values> output) {
            scenario.routes().incrementAndGet();
            var offered = context.allowedBranches();
            assertEquals(Set.of("left", "right"), offered);
            Set<String> selected =
                    switch (scenario.route()) {
                        case ALL -> offered;
                        case LEFT -> Set.of("left");
                        case RIGHT -> Set.of("right");
                        case NONE -> Set.of();
                        case NULL -> null;
                        case DUPLICATE -> {
                            context.selectBranches(Set.of("left"));
                            yield Set.of("left");
                        }
                        case FORGED -> Set.of("unknown");
                        case THROW -> throw scenario.failure();
                        case MUTATE_OFFER -> {
                            offered.clear();
                            yield offered;
                        }
                        case MUTATE_NODE -> {
                            getOutEdgeIndexes(new int[] {999});
                            yield offered;
                        }
                    };
            context.selectBranches(selected);
        }
    }

    static final class WholePipelineNode extends RoutedNode {
        WholePipelineNode(Scenario scenario) {
            super(scenario);
        }

        @Override
        public io.vavr.control.Try<Void> executeTaskPipeline(merak.api.MerakTaskContext context) {
            return super.executeTaskPipeline(context);
        }
    }

    static final class JoinNode extends SerialPipelineTaskNode<Values> {
        final Scenario scenario;

        JoinNode(Scenario scenario) {
            super("join");
            this.scenario = scenario;
        }

        @Override
        public void onReceiveTaskInputs(
                MerakTaskContext context, merak.core.task.TaskInputs<Values> inputs) {
            if (context.inputOutcomes().size() != 2) scenario.readiness().incrementAndGet();
            assertEquals(
                    2,
                    context.inputOutcomes().size(),
                    "Join receives owner-frozen predecessor outcomes");
        }
    }

    static Task initialized(Task task) {
        task.setJobName("controls").initBaseTask();
        return task;
    }

    static TaskNode<?> node(int index, Scenario scenario) {
        TaskNode<?> node =
                index == 7
                        ? scenario.whole()
                                ? new WholePipelineNode(scenario)
                                : new RoutedNode(scenario)
                        : index == -1
                                ? new JoinNode(scenario)
                                : SerialPipelineTaskNode.create("node" + index);
        Task task =
                index == 0
                        ? new Begin()
                        : index == -1
                                ? new End()
                                : index == 7 && scenario.async()
                                        ? new AsyncBody(scenario)
                                        : new Body(scenario, index);
        node.setTaskNodeIndex(index).setTaskNode(List.of(initialized(task)));
        if (index == 0) node.setStart().getOutEdgeIndexes(new int[] {7});
        else if (index == -1) {
            node.setEnd().setInEdgeIndexes(new int[] {8, 9});
        } else
            node.setInEdgeIndexes(new int[] {index == 7 ? 0 : 7})
                    .getOutEdgeIndexes(index == 7 ? new int[] {8, 9} : new int[] {-1});
        return node;
    }

    static StrategyNodeDeclaration declaration(TaskNode<?> node, NodeControls controls) {
        var task = node.getTaskPipeline().get(0);
        return new StrategyNodeDeclaration(
                "control-hooks-1",
                List.of(
                        new StrategyTaskDeclaration(
                                task.getClass(),
                                TaskDescriptor.inMemory(
                                        "control." + task.getClass().getSimpleName(), "1"),
                                Values.empty())),
                controls);
    }

    static Dag fixture(Scenario scenario, JoinPolicy join) {
        var dag = new Dag();
        for (int index : new int[] {0, 7, 8, 9, -1}) {
            var prototype = node(index, scenario);
            var controls =
                    index == 7
                            ? NodeControls.branch(Map.of("left", "node.8", "right", "node.9"))
                            : index == -1 ? NodeControls.join(join) : NodeControls.defaults();
            dag.addDeclaredTaskNode(
                    prototype,
                    declaration(prototype, controls),
                    ignored -> {
                        scenario.factories().incrementAndGet();
                        return node(index, scenario);
                    });
        }
        return dag;
    }

    @ParameterizedTest
    @EnumSource(
            value = Route.class,
            names = {"ALL", "LEFT", "RIGHT", "NONE", "MUTATE_NODE"})
    void routesAndDeclaredJoinsExecuteForBothEntrypointsAndSyncOrAsyncTasks(Route route)
            throws Exception {
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().workerThreads(1).build())) {
            for (boolean async : List.of(false, true))
                for (boolean dsl : List.of(false, true)) {
                    var scenario = new Scenario(route, async);
                    var dag = fixture(scenario, JoinPolicy.ALL_TERMINAL);
                    var graph = StrategyGraphs.compile("control", dag);
                    assertEquals(0, scenario.factories().get());
                    assertEquals(0, scenario.executed().get());
                    assertEquals(0, scenario.routes().get());
                    assertEquals(0, scenario.readiness().get());
                    var published = PublishedGraph.prepare("controlled-strategy", "1", "h1", graph);
                    MerakJob job =
                            dsl ? new MerakJob() : MerakJob.of("controls", published.graph());
                    if (dsl) {
                        job.setJobName("controls");
                        job.setJobDSL(new MerakJobDSL(dag));
                    }
                    var handle = engine.submit(job);
                    var result = handle.await();
                    assertEquals(
                            MerakJobResult.Status.SUCCEEDED,
                            result.status(),
                            () -> String.valueOf(result.cause()));
                    int chosen =
                            route == Route.NONE
                                    ? 0
                                    : route == Route.LEFT || route == Route.RIGHT ? 1 : 2;
                    assertEquals(chosen * 42, result.result().get("answer", Integer.class).get());
                    assertEquals(chosen + 1, scenario.executed().get());
                    assertEquals(chosen + 3, scenario.factories().get());
                    assertEquals(1, scenario.routes().get());
                    assertEquals(0, scenario.readiness().get());
                    for (int target : List.of(8, 9)) {
                        boolean skipped =
                                route == Route.NONE
                                        || route == Route.LEFT && target == 9
                                        || route == Route.RIGHT && target == 8;
                        assertEquals(
                                skipped ? NodeState.SKIPPED : NodeState.SUCCEEDED,
                                handle.nodeSnapshots().get("node." + target).state());
                        assertEquals(
                                skipped ? 0 : 1,
                                handle.nodeSnapshots().get("node." + target).attemptsStarted());
                    }
                    assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
                    assertEquals(0, engine.resourceStatistics().reservedNodeCells());
                }
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Route.class,
            names = {"NULL", "DUPLICATE", "FORGED", "THROW", "MUTATE_OFFER"})
    void invalidSelectionsAndConditionExceptionsFailWithoutPublishingOrStartingSuccessors(
            Route route) throws Exception {
        var scenario = new Scenario(route, true);
        var graph = StrategyGraphs.compile("control", fixture(scenario, JoinPolicy.ALL_TERMINAL));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("invalid", graph));
            var result = handle.await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            if (route == Route.THROW) assertSame(scenario.failure(), result.cause());
            else if (route == Route.MUTATE_OFFER)
                assertInstanceOf(UnsupportedOperationException.class, result.cause());
            else assertInstanceOf(InvalidBranchSelectionException.class, result.cause());
            assertFalse(result.outputs().containsKey("node.7"));
            assertEquals(1, scenario.routes().get());
            assertEquals(1, scenario.executed().get());
            assertEquals(2, scenario.factories().get());
            assertEquals(0, handle.nodeSnapshots().get("node.8").attemptsStarted());
            assertEquals(0, scenario.readiness().get());
        }
    }

    @ParameterizedTest
    @EnumSource(JoinPolicy.class)
    void declaredJoinsUseTheOwnerTruthTableAndFrozenInputOutcomes(JoinPolicy join)
            throws Exception {
        var scenario = new Scenario(Route.LEFT, false);
        var graph = StrategyGraphs.compile("join", fixture(scenario, join));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("join", graph));
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(0, scenario.readiness().get());
            if (join == JoinPolicy.ALL_SUCCESS) {
                assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("node.-1").state());
                assertTrue(result.result().get("answer", Integer.class).isEmpty());
                assertEquals(0, handle.nodeSnapshots().get("node.-1").attemptsStarted());
            } else assertEquals(42, result.result().get("answer", Integer.class).get());
        }
    }

    @Test
    void controlsChangePublishedIdentityAndObsoleteCallbacksAreAbsent() throws Exception {
        var scenario = new Scenario(Route.LEFT, false);
        var graph =
                StrategyGraphs.compile("controlled", fixture(scenario, JoinPolicy.ALL_TERMINAL));
        var different =
                StrategyGraphs.compile(
                        "controlled",
                        fixture(new Scenario(Route.LEFT, false), JoinPolicy.ANY_SUCCESS));
        assertNotEquals(graph.plan().definitionHash("h1"), different.plan().definitionHash("h1"));
        assertEquals(
                JoinPolicy.ALL_TERMINAL, graph.plan().nodes().get("node.-1").controls().join());
        assertEquals(
                Map.of("left", "node.8", "right", "node.9"),
                graph.plan().nodes().get("node.7").controls().ports());
        for (String obsolete :
                List.of(
                        "onToOutNode",
                        "onExecuteTaskMonitor",
                        "onReady",
                        "getReadyDetector",
                        "setReadyDetector",
                        "setMonitor",
                        "isMonitor"))
            assertTrue(
                    Arrays.stream(TaskNode.class.getMethods())
                            .noneMatch(method -> method.getName().equals(obsolete)));
        assertThrows(
                ClassNotFoundException.class,
                () -> Class.forName("merak.core.dag.StrategyControlDeclaration"));
        assertThrows(
                IllegalArgumentException.class,
                () -> NodeControls.branch(Map.of("left", "node.8", "right", "node.8")));
        assertThrows(NullPointerException.class, () -> NodeControls.join(null));
        assertEquals(0, scenario.factories().get());
        assertEquals(0, scenario.routes().get());
    }

    @Test
    void undeclaredTargetsAndMissingFailureInputsFailAtCompileTime() {
        var scenario = new Scenario(Route.LEFT, false);
        for (var controls :
                List.of(
                        NodeControls.branch(Map.of("left", "node.999")),
                        new NodeControls(
                                Map.of("left", "node.8", "right", "node.9"),
                                JoinPolicy.ALL_TERMINAL,
                                Set.of("node.999")))) {
            var source = fixture(scenario, JoinPolicy.ALL_TERMINAL);
            var invalid = new Dag();
            for (var prototype : source.getTaskNodes()) {
                var declaration = source.declaration(prototype).orElseThrow();
                if (prototype.getTaskNodeIndex() == 7)
                    declaration =
                            new StrategyNodeDeclaration(
                                    declaration.handlerVersion(), declaration.tasks(), controls);
                invalid.addDeclaredTaskNode(
                        prototype,
                        declaration,
                        ignored -> {
                            scenario.factories().incrementAndGet();
                            return node(prototype.getTaskNodeIndex(), scenario);
                        });
            }
            assertThrows(
                    IllegalArgumentException.class, () -> StrategyGraphs.compile("bad", invalid));
        }
        assertEquals(0, scenario.factories().get());
        assertEquals(0, scenario.executed().get());
    }

    @Test
    void wholePipelineOverridesKeepSynchronousRoutingAndRejectUnsupportedAsyncExecution()
            throws Exception {
        var scenario = new Scenario(Route.RIGHT, false, true);
        var graph = StrategyGraphs.compile("whole", fixture(scenario, JoinPolicy.ALL_TERMINAL));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    42,
                    engine.submit(MerakJob.of("whole", graph))
                            .await()
                            .result()
                            .get("answer", Integer.class)
                            .get());
            assertEquals(1, scenario.routes().get());
            assertEquals(0, scenario.readiness().get());
        }
        var invalid = new Scenario(Route.RIGHT, true, true);
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        StrategyGraphs.compile(
                                "whole_async", fixture(invalid, JoinPolicy.ALL_TERMINAL)));
        assertEquals(0, invalid.factories().get());
    }

    @Test
    void cancellationBeforeAsyncCompletionCannotRouteOrStartUnselectedNodes() throws Exception {
        var scenario = new Scenario(Route.ALL, true);
        var future = new CompletableFuture<TaskOutcome>();
        scenario.pending().set(future);
        var graph = StrategyGraphs.compile("cancel", fixture(scenario, JoinPolicy.ALL_TERMINAL));
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("cancel", graph));
            assertTrue(scenario.entered().await(3, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            future.complete(
                    new TaskOutcome(
                            Values.of("value", 21),
                            Values.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty(),
                            java.util.Optional.empty()));
            assertSame(result, handle.await());
            assertEquals(0, scenario.routes().get());
            assertEquals(2, scenario.factories().get());
            assertEquals(0, handle.nodeSnapshots().get("node.8").attemptsStarted());
            assertEquals(0, scenario.readiness().get());
        }
    }

    @Test
    void customNodesRequirePerRunFactoriesAndFactoriesCannotChangeCompiledEdges() throws Exception {
        var scenario = new Scenario(Route.ALL, false);
        var source = fixture(scenario, JoinPolicy.ALL_TERMINAL);
        for (boolean missing : List.of(false, true)) {
            var invalid = new Dag();
            for (var prototype : source.getTaskNodes()) {
                var contract = source.declaration(prototype).orElseThrow();
                if (missing && prototype.getTaskNodeIndex() == -1)
                    invalid.addTaskNode(prototype).declareNode(prototype, contract);
                else
                    invalid.addDeclaredTaskNode(
                            prototype,
                            contract,
                            ignored -> {
                                var runtime = node(prototype.getTaskNodeIndex(), scenario);
                                if (runtime.getTaskNodeIndex() == -1)
                                    runtime.setInEdgeIndexes(new int[] {8});
                                return runtime;
                            });
            }
            if (missing)
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> StrategyGraphs.compile("missing", invalid));
            else
                try (var engine =
                        MerakEngine.createAndStart(
                                merak.RuntimeTestConfiguration.builder().build())) {
                    var handle =
                            engine.submit(
                                    MerakJob.of("drift", StrategyGraphs.compile("drift", invalid)));
                    assertEquals(MerakJobResult.Status.FAILED, handle.await().status());
                    assertInstanceOf(IllegalArgumentException.class, handle.await().cause());
                    assertEquals(0, scenario.readiness().get());
                }
        }
    }
}
