package merak;

import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.core.task.TaskNode;
import merak.core.task.TaskNodeEdge;
import merak.core.task.SimpleReadyDetector;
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
import static merak.core.dag.StrategyControlDeclaration.Readiness.*;
import static merak.core.dag.StrategyControlDeclaration.Routing.*;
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
        public void merakStrategyStartExecute(MerakTaskContext context) {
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
        public boolean preMerakStrategyExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postMerakStrategyExecute(MerakTaskContext context) {}

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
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
                    new TaskOutcome(Values.of("value", 21), Values.empty()));
        }
    }

    public static class End extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "control_end";

        @Override
        public void merakStrategyEndExecute(MerakTaskContext context) {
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
        public <E> List<TaskNodeEdge<E>> onToOutNode(List<TaskNodeEdge<E>> edges) {
            scenario.routes().incrementAndGet();
            assertTrue(edges.stream().allMatch(edge -> edge.getEdge() instanceof Integer));
            assertEquals(
                    Set.of(8, 9),
                    edges.stream()
                            .map(TaskNodeEdge::getEdge)
                            .collect(java.util.stream.Collectors.toSet()));
            return switch (scenario.route()) {
                case ALL -> edges;
                case LEFT -> edges.stream().filter(edge -> edge.getEdge().equals(8)).toList();
                case RIGHT -> edges.stream().filter(edge -> edge.getEdge().equals(9)).toList();
                case NONE -> List.of();
                case NULL -> null;
                case DUPLICATE -> List.of(edges.get(0), edges.get(0));
                case FORGED -> List.of(new TaskNodeEdge<>(edges.get(0).getEdge()));
                case THROW -> throw scenario.failure();
                case MUTATE_OFFER -> {
                    edges.clear();
                    yield edges;
                }
                case MUTATE_NODE -> {
                    getOutEdgeIndexes(new int[] {999});
                    yield edges;
                }
            };
        }
    }

    static final class WholePipelineNode extends RoutedNode {
        WholePipelineNode(Scenario scenario) {
            super(scenario);
        }

        @Override
        public io.vavr.control.Try<Void> executeTaskPipeline(merak.core.task.TaskContext context) {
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
        public boolean onReady() {
            scenario.readiness().incrementAndGet();
            throw new AssertionError("Replaced onReady must not run");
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
            node.setReadyDetector(
                    new SimpleReadyDetector() {
                        @Override
                        public void initOrReset() {
                            scenario.readiness().incrementAndGet();
                            throw new AssertionError("Replaced detector must not run");
                        }

                        @Override
                        public <T> void receiveInput(int id, T input) {
                            scenario.readiness().incrementAndGet();
                            throw new AssertionError("Replaced receive must not run");
                        }

                        @Override
                        public void detectorComplete() {
                            scenario.readiness().incrementAndGet();
                            throw new AssertionError("Replaced cleanup must not run");
                        }
                    });
        } else
            node.setInEdgeIndexes(new int[] {index == 7 ? 0 : 7})
                    .getOutEdgeIndexes(index == 7 ? new int[] {8, 9} : new int[] {-1});
        return node;
    }

    static StrategyNodeDeclaration declaration(
            TaskNode<?> node, StrategyControlDeclaration control) {
        var task = node.getTaskPipeline().get(0);
        return new StrategyNodeDeclaration(
                "control-hooks-1",
                List.of(
                        new StrategyTaskDeclaration(
                                task.getClass(),
                                TaskDescriptor.inMemory(
                                        "control." + task.getClass().getSimpleName(), "1"),
                                Values.empty())),
                control);
    }

    static Dag fixture(Scenario scenario, JoinPolicy join) {
        var dag = new Dag();
        for (int index : new int[] {0, 7, 8, 9, -1}) {
            var prototype = node(index, scenario);
            var control =
                    index == 7
                            ? new StrategyControlDeclaration(
                                    NodeControls.branch(
                                            Map.of("left", "node.8", "right", "node.9")),
                                    FILTER_DECLARED_OUTPUTS,
                                    LEGACY_CALLBACK)
                            : index == -1
                                    ? new StrategyControlDeclaration(
                                            NodeControls.join(join), STATIC, DECLARED_JOIN)
                                    : StrategyControlDeclaration.defaults();
            dag.addDeclaredTaskNode(
                    prototype,
                    declaration(prototype, control),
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
                MerakEngine.createAndStart(MerakConfigurator.builder().workerThreads(1).build())) {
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
                    assertEquals(chosen * 42, result.getInteger("answer").get());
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
                    assertEquals(0, engine.resourceStatistics().reservedNodeActors());
                }
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Route.class,
            names = {"NULL", "DUPLICATE", "FORGED", "THROW", "MUTATE_OFFER"})
    void invalidFiltersAndConditionExceptionsFailWithoutPublishingOrStartingSuccessors(Route route)
            throws Exception {
        var scenario = new Scenario(route, true);
        var graph = StrategyGraphs.compile("control", fixture(scenario, JoinPolicy.ALL_TERMINAL));
        try (var engine = MerakEngine.createAndStart()) {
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
    void declaredReadinessUsesOwnerJoinTruthTableAndNeverInvokesReplacedCallbacks(JoinPolicy join)
            throws Exception {
        var scenario = new Scenario(Route.LEFT, false);
        var graph = StrategyGraphs.compile("join", fixture(scenario, join));
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("join", graph));
            var result = handle.await();
            assertTrue(result.isSucceed());
            assertEquals(0, scenario.readiness().get());
            if (join == JoinPolicy.ALL_SUCCESS) {
                assertEquals(NodeState.SKIPPED, handle.nodeSnapshots().get("node.-1").state());
                assertTrue(result.getInteger("answer").isEmpty());
                assertEquals(0, handle.nodeSnapshots().get("node.-1").attemptsStarted());
            } else assertEquals(42, result.getInteger("answer").get());
        }
    }

    @Test
    void undeclaredCallbacksAreRejectedBeforeRuntimeFactoriesAndControlsChangePublishedIdentity() {
        var scenario = new Scenario(Route.LEFT, false);
        var dag = fixture(scenario, JoinPolicy.ALL_TERMINAL);
        var graph = StrategyGraphs.compile("controlled", dag);
        var different =
                StrategyGraphs.compile(
                        "controlled",
                        fixture(new Scenario(Route.LEFT, false), JoinPolicy.ANY_SUCCESS));
        assertNotEquals(graph.plan().definitionHash("h1"), different.plan().definitionHash("h1"));
        assertTrue(graph.plan().toJson().contains("ALL_TERMINAL"));
        assertEquals(
                FILTER_DECLARED_OUTPUTS,
                graph.plan().nodes().get("node.7").strategies().get(0).control().routing());
        assertEquals(
                DECLARED_JOIN,
                graph.plan().nodes().get("node.-1").strategies().get(0).control().readiness());
        for (int rejected : List.of(7, -1)) {
            var invalid = new Dag();
            for (var prototype : dag.getTaskNodes()) {
                var contract = dag.declaration(prototype).orElseThrow();
                if (prototype.getTaskNodeIndex() == rejected)
                    contract =
                            new StrategyNodeDeclaration(
                                    contract.handlerVersion(), contract.tasks());
                invalid.addDeclaredTaskNode(
                        prototype,
                        contract,
                        ignored -> {
                            scenario.factories().incrementAndGet();
                            return node(prototype.getTaskNodeIndex(), scenario);
                        });
            }
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> StrategyGraphs.compile("undeclared", invalid));
        }
        assertEquals(0, scenario.factories().get());
        assertEquals(0, scenario.routes().get());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new StrategyControlDeclaration(
                                NodeControls.defaults(), FILTER_DECLARED_OUTPUTS, LEGACY_CALLBACK));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new StrategyControlDeclaration(
                                NodeControls.join(JoinPolicy.ANY_SUCCESS),
                                STATIC,
                                LEGACY_CALLBACK));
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
                                    declaration.handlerVersion(),
                                    declaration.tasks(),
                                    new StrategyControlDeclaration(
                                            controls,
                                            controls.ports().isEmpty()
                                                    ? STATIC
                                                    : FILTER_DECLARED_OUTPUTS,
                                            DECLARED_JOIN));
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
        try (var engine = MerakEngine.createAndStart()) {
            assertEquals(42, engine.runJob(MerakJob.of("whole", graph)).getInteger("answer").get());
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
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("cancel", graph));
            assertTrue(scenario.entered().await(3, TimeUnit.SECONDS));
            assertTrue(handle.cancel());
            var result = handle.await();
            assertEquals(MerakJobResult.Status.CANCELLED, result.status());
            future.complete(new TaskOutcome(Values.of("value", 21), Values.empty()));
            assertSame(result, handle.await());
            assertEquals(0, scenario.routes().get());
            assertEquals(2, scenario.factories().get());
            assertEquals(0, handle.nodeSnapshots().get("node.8").attemptsStarted());
            assertEquals(0, scenario.readiness().get());
        }
    }

    @Test
    void readinessReplacementRequiresPerRunFactoryAndFactoryCannotChangeDetectorKind()
            throws Exception {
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
                                    runtime.setReadyDetector(null);
                                return runtime;
                            });
            }
            if (missing)
                assertThrows(
                        IllegalArgumentException.class,
                        () -> StrategyGraphs.compile("missing", invalid));
            else
                try (var engine = MerakEngine.createAndStart()) {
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
