package merak;

import merak.api.AsyncStrategyTask;
import merak.api.MerakStrategyStartTask;
import merak.api.MerakStrategyEndTask;
import merak.api.MerakJob;
import merak.api.MerakJobDSL;
import merak.api.MerakJobResult;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.base.TestStrategyTask;
import merak.base.TestTaskPipelines;
import merak.core.dag.DAGScheduler;
import merak.core.dag.Dag;
import merak.core.job.JobInfo;
import merak.core.job.JobParameter;
import merak.graph.ActorAgentGraph;
import merak.graph.JsonGraphParser;
import merak.graph.TaskRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class UnifiedExecutionTest {
    private final ExtensionRegistry registry = MerakEngineTest.taskRegistry();

    static class Multiply extends MerakStrategyTask {
        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {}

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutput("value", context.input("source").require("value", Integer.class) * 2);
            context.setResult("strategy", "executed");
            assertNotNull(context.jobId());
            assertEquals("strategy", context.nodeId());
            assertFalse(context.isCancelled());
        }
    }

    @Test
    void strategyAndLambdaTasksMixInOneGraphAndOneResult() throws Exception {
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node("source", List.of(), () -> context -> context.setOutput("value", 21))
                        .node("strategy", List.of("source"), Multiply::new)
                        .node(
                                "sink",
                                List.of("strategy"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.input("strategy")
                                                                .require("value", Integer.class)))
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            MerakJobResult result = engine.submit(MerakJob.of("mixed", graph)).await();
            assertTrue(result.isSucceed());
            assertEquals(42, result.result().require("answer", Integer.class));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals("executed", result.result().get("strategy", String.class).get());
            assertEquals(3, result.outputs().size());
        }
    }

    @Test
    void jsonRegistryAcceptsStrategySubclassWithoutSeparateRuntime() throws Exception {
        TaskRegistry tasks =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("source", "1"),
                                config -> context -> context.setOutput("value", 21))
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("multiply", "1"),
                                config -> new Multiply());
        ActorAgentGraph graph =
                new JsonGraphParser(tasks)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[
                  {"id":"source","tasks":[{"type":"source","version":"1"}]},
                  {"id":"strategy","dependsOn":["source"],"tasks":[{"type":"multiply","version":"1"}]}
                ]}
                """);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            var result = engine.submit(MerakJob.of("json_strategy", graph)).await();
            assertTrue(result.isSucceed());
            assertEquals(42, result.outputs().get("strategy").require("value", Integer.class));
        }
    }

    @Test
    void originalElevenNodeFlowRunsThroughUnifiedWorkerPool() throws Exception {
        registry.registerTask(TestStrategyTask.TestStrategyStartTask.class);
        registry.registerTask(TestStrategyTask.TestStrategyTestTask.class);
        registry.registerTask(TestStrategyTask.TestStrategyEndTask.class);
        registry.registerParser("eleven_parser", (ignored, extensions) -> new Dag());
        registry.registerScheduler(
                "eleven_scheduler",
                new DAGScheduler() {
                    @Override
                    public void setDag(Dag dag) {}

                    @Override
                    public void optimize() {}

                    @Override
                    public void scheduler(JobInfo info, JobParameter parameters) {
                        TestTaskPipelines.createTaskPipelines_1(
                                registry,
                                info.getJobName(),
                                info,
                                TestStrategyTask.TestStrategyStartTask.TASK_TYPE,
                                TestStrategyTask.TestStrategyTestTask.TASK_TYPE,
                                TestStrategyTask.TestStrategyEndTask.TASK_TYPE);
                    }
                });
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            MerakJob job = engine.newJob();
            job.setJobName("eleven_job");
            job.setDslParserType("eleven_parser");
            job.setDagSchedulerType("eleven_scheduler");
            job.setParamInteger("param_1", 1983);
            MerakJobResult result = engine.submit(job).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(11, result.outputs().size());
            assertEquals(1983, result.result().get("result", Integer.class).get());
            assertEquals(5062, result.result().get("from_start_last", Integer.class).get());
            assertEquals("hello merak", result.result().require("i_am_last_node", String.class));
        }
    }

    public static class BlockingStrategy extends MerakEngineTest.DoubleValue {
        static volatile CountDownLatch started;
        static volatile CountDownLatch interrupted;
        public static final String TASK_TYPE = "unified_blocking_strategy";

        @Override
        public void execute(MerakTaskContext context) {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException expected) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void strategyNodesHaveSameCancellationAndQueueLimitsAsAllTasks() throws Exception {
        BlockingStrategy.started = new CountDownLatch(1);
        BlockingStrategy.interrupted = new CountDownLatch(1);
        registry.registerTask(BlockingStrategy.class);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(1)
                                .queueCapacity(10)
                                .maxActiveJobs(2)
                                .build()
                                .toBuilder()
                                .extensions(registry)
                                .build())) {
            MerakJob job =
                    MerakEngineTest.job(engine, BlockingStrategy.TASK_TYPE, 1)
                            .withTimeout(Duration.ZERO);
            var handle = engine.submit(job);
            assertTrue(BlockingStrategy.started.await(3, TimeUnit.SECONDS));
            assertEquals(1, engine.runningTaskCount());
            assertTrue(handle.cancel());
            assertEquals(MerakJobResult.Status.CANCELLED, handle.await().status());
            assertTrue(BlockingStrategy.interrupted.await(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void onePipelineCanAlternateLambdaAndStrategyTasks() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node(
                                "pipeline",
                                List.of(),
                                () -> context -> context.setOutput("first", 1),
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                hooks.incrementAndGet();
                                                return true;
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                hooks.incrementAndGet();
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                context.setOutputInteger("second", 2);
                                            }
                                        },
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        context.output()
                                                                        .require(
                                                                                "first",
                                                                                Integer.class)
                                                                + context.output()
                                                                        .require(
                                                                                "second",
                                                                                Integer.class)))
                        .build();
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            var result = engine.submit(MerakJob.of("pipeline_mix", graph)).await();
            assertTrue(result.isSucceed());
            assertEquals(3, result.result().get("answer", Integer.class).get());
            assertEquals(2, hooks.get());
        }
    }

    @Test
    void jobInputsAreSnapshotsAndConfigurationCannotMutateRunningEngine() throws Exception {
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            MerakConfigurator copy = engine.configuration();
            var changed = copy.toBuilder().workerThreads(1).build();
            assertEquals(1, changed.workerThreads());
            assertNotSame(copy, changed);
            assertTrue(engine.configuration().workerThreads() > 0);
            CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1);
            ActorAgentGraph graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "read",
                                    List.of(),
                                    () ->
                                            context -> {
                                                started.countDown();
                                                assertTrue(release.await(3, TimeUnit.SECONDS));
                                                context.setResult(
                                                        "n",
                                                        context.parameters()
                                                                .require("n", Integer.class));
                                            })
                            .build();
            MerakJob job = MerakJob.of("snapshot", graph);
            job.setParamInteger("n", 21);
            CompletableFuture<MerakJobResult> future =
                    engine.submit(job).completion().toCompletableFuture();
            assertTrue(started.await(3, TimeUnit.SECONDS));
            job.setParamInteger("n", 99);
            release.countDown();
            assertEquals(21, future.get().result().get("n", Integer.class).get());
        }
    }

    @Test
    void obsoleteRuntimeAndDuplicateApiTypesAreNotShipped() {
        for (String name :
                List.of(
                        "merak.graph.GraphEngine",
                        "merak.graph.GraphConfigurator",
                        "merak.graph.api.MerakJob",
                        "merak.graph.api.MerakJobResult",
                        "merak.graph.api.MerakTaskContext",
                        "merak.core.task.TaskContext",
                        "merak.core.task.strategy.StrategyTask",
                        "merak.core.task.strategy.StrategyStartTask",
                        "merak.core.task.strategy.StrategyEndTask",
                        "merak.internal.RuntimeTaskLifecycle",
                        "merak.core.job.Job",
                        "merak.core.job.JobId",
                        "merak.core.job.JobStatus",
                        "merak.core.engine.MerakActorSystem",
                        "merak.core.executor.actor.ActorJobExecutor")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(name));
        }
    }

    @Test
    void strategyTasksExposeOnlyTheSharedLifecycleNames() {
        for (Class<?> type :
                List.of(
                        MerakStrategyTask.class,
                        MerakStrategyStartTask.class,
                        MerakStrategyEndTask.class,
                        AsyncStrategyTask.class)) {
            var methods =
                    java.util.Arrays.stream(type.getMethods())
                            .map(java.lang.reflect.Method::getName)
                            .toList();
            assertTrue(methods.containsAll(List.of("preExecute", "execute", "postExecute")));
            assertFalse(
                    methods.stream()
                            .anyMatch(
                                    name ->
                                            name.contains("StrategyExecute")
                                                    || name.equals("strategyExecute")
                                                    || name.equals("executeWithLifecycle")));
        }
    }

    @Test
    void observingCompletionAlwaysReleasesTheJobForSequentialReuse() throws Exception {
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node("value", List.of(), () -> context -> context.setResult("answer", 42))
                        .build();
        MerakJob job = MerakJob.of("reusable", graph);
        try (MerakEngine engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder().extensions(registry).build())) {
            for (int i = 0; i < 100; i++) {
                assertEquals(
                        42, engine.submit(job).await().result().get("answer", Integer.class).get());
                assertEquals(
                        42,
                        engine.submit(job)
                                .completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .result()
                                .get("answer", Integer.class)
                                .get());
                assertEquals(
                        42,
                        engine.submit(job)
                                .completion()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS)
                                .result()
                                .get("answer", Integer.class)
                                .get());
            }
        }
    }
}
