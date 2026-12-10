package merak;

import merak.api.*;
import merak.core.dag.*;
import merak.core.job.*;
import merak.core.task.*;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

/** 完整迁出入口的实测，替换原来没有断言的三个空测试。 */
public class MerakEngineTest {
    public static class Begin extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "migration_begin";

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutputInteger("n", context.getJobParameter().getInteger("n").get());
        }
    }

    public static class DoubleValue extends MerakStrategyTask {
        public static final String TASK_TYPE = "migration_double";

        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {}

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutputInteger("n", context.inputIsInteger(0, "n").get() * 2);
        }
    }

    public static class Finish extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "migration_finish";

        @Override
        public void execute(MerakTaskContext context) {
            context.setResultInteger("answer", context.inputIsInteger(7, "n").get());
        }
    }

    public static class Failure extends DoubleValue {
        public static final String TASK_TYPE = "migration_failure";

        @Override
        public void execute(MerakTaskContext context) {
            throw new IllegalStateException("task failed");
        }
    }

    public static class Slow extends DoubleValue {
        public static final String TASK_TYPE = "migration_slow";

        @Override
        public void execute(MerakTaskContext context) {
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.execute(context);
        }
    }

    public static ExtensionRegistry taskRegistry() {
        var registry = new ExtensionRegistry();
        for (Class<? extends merak.core.task.Task> type :
                List.of(Begin.class, DoubleValue.class, Finish.class, Failure.class, Slow.class)) {
            registry.registerTask(type);
        }
        return registry;
    }

    public static Dag dag(String jobName, String middleType) {
        return dag(taskRegistry(), jobName, middleType);
    }

    public static Dag dag(ExtensionRegistry registry, String jobName, String middleType) {
        TaskNode<?> start = SerialPipelineTaskNode.create("start");
        start.addTask(registry.newTask(Begin.TASK_TYPE, jobName).get()).get();
        start.setStart().getOutEdgeIndexes(new int[] {7});
        TaskNode<?> middle = SerialPipelineTaskNode.create("double");
        middle.addTask(
                        ((merak.api.MerakStrategyTask) registry.newTask(middleType, jobName).get())
                                .setStrategyName("double"))
                .get();
        middle.setTaskNodeIndex(7)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1});
        TaskNode<?> end = SerialPipelineTaskNode.create("end");
        end.addTask(registry.newTask(Finish.TASK_TYPE, jobName).get()).get();
        end.setEnd().setInEdgeIndexes(new int[] {7});
        return new Dag().addTaskNode(start).addTaskNode(middle).addTaskNode(end);
    }

    public static MerakJob job(MerakEngine engine, String middleType, int value) {
        MerakJob job = engine.newJob();
        job.setJobName("migration_job");
        job.setParamInteger("n", value);
        job.setJobDSL(
                new MerakJobDSL(
                        dag(
                                engine.extensions().hasTask(middleType)
                                        ? engine.extensions()
                                        : taskRegistry(),
                                job.getJobName(),
                                middleType)));
        return job;
    }

    @Test
    public void factoryCreatesReadyEngineAndCloseIsIdempotent() {
        var configuration = MerakConfigurator.defaultConf();
        try (MerakEngine engine = MerakEngine.createAndStart(configuration)) {
            assertSame(configuration, engine.configuration());
            assertFalse(engine.isClosed());
            assertEquals(0, engine.activeJobCount());
            engine.close();
            engine.close();
            assertTrue(engine.isClosed());
            assertThrows(IllegalStateException.class, engine::newJob);
            assertSame(configuration, engine.configuration());
        }
    }

    @Test
    public void submitMerakJob() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJobResult result = engine.submit(job(engine, DoubleValue.TASK_TYPE, 21)).await();
            assertTrue(result.isSucceed(), () -> "执行失败: " + result);
            assertEquals(42, result.result().get("answer", Integer.class).get());
        }
    }

    @Test
    public void concurrentOriginalApiRunsKeepParametersSeparate() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            List<CompletableFuture<MerakJobResult>> futures = new ArrayList<>();
            for (int i = 0; i < 30; i++)
                futures.add(
                        engine.submit(job(engine, DoubleValue.TASK_TYPE, i))
                                .completion()
                                .toCompletableFuture());
            for (int i = 0; i < futures.size(); i++) {
                MerakJobResult result = futures.get(i).get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed());
                assertEquals(i * 2, result.result().get("answer", Integer.class).get());
            }
        }
    }

    @Test
    public void constructionFailureCompletesFutureInsteadOfHanging() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob job = engine.newJob();
            job.setJobName("missing_dsl");
            job.setTimeout(0);
            MerakJobResult result =
                    engine.submit(job).completion().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertInstanceOf(IllegalArgumentException.class, result.cause());
            assertTrue(java.util.Optional.ofNullable(result.result().defaultValue()).isEmpty());
        }
    }

    @Test
    public void unknownParserFailsPromptly() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob unknown = job(engine, DoubleValue.TASK_TYPE, 1);
            unknown.setDslParserType("unregistered_parser");
            assertTrue(
                    engine.submit(unknown)
                            .completion()
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)
                            .isFailed());
        }
    }

    @Test
    public void taskFailurePublishesItsCause() throws Exception {
        MerakConfigurator config = MerakConfigurator.defaultConf();
        try (MerakEngine engine = MerakEngine.createAndStart(config)) {
            MerakJobResult result = engine.submit(job(engine, Failure.TASK_TYPE, 1)).await();
            assertTrue(result.isFailed());
            assertNotEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertNotNull(result.cause());
        }
    }

    @Test
    public void asynchronousDeadlineReturnsTimeout() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob job = job(engine, Slow.TASK_TYPE, 1);
            job.setTimeout(40);
            MerakJobResult result =
                    engine.submit(job).completion().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertInstanceOf(java.util.concurrent.TimeoutException.class, result.cause());
        }
    }

    @Test
    public void callbacksCanCloseEngine() throws Exception {
        MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf());
        try {
            CompletableFuture<Boolean> done = new CompletableFuture<>();
            engine.submit(
                    job(engine, DoubleValue.TASK_TYPE, 4),
                    merak.api.RunOptions.builder()
                            .observer(
                                    (result, failure) -> {
                                        engine.close();
                                        done.complete(result.isSucceed());
                                    })
                            .build());
            assertTrue(done.get(5, TimeUnit.SECONDS));
        } finally {
            engine.close();
        }
    }

    @Test
    public void activeJobCountReflectsEngineClosure() throws Exception {
        MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf());
        MerakJob job = job(engine, Slow.TASK_TYPE, 5);
        CompletableFuture<MerakJobResult> future =
                engine.submit(job).completion().toCompletableFuture();
        assertEquals(1, engine.activeJobCount());
        engine.close();
        assertTrue(future.get(2, TimeUnit.SECONDS).isFailed());
        assertEquals(0, engine.activeJobCount());
        assertThrows(IllegalStateException.class, engine::newJob);
    }
}
