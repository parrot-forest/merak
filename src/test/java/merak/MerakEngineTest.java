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
        public void merakStrategyStartExecute(MerakTaskContext context) {
            context.setOutputInteger("n", context.getJobParameter().getInteger("n").get());
        }
    }

    public static class DoubleValue extends MerakStrategyTask {
        public static final String TASK_TYPE = "migration_double";

        @Override
        public boolean preMerakStrategyExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postMerakStrategyExecute(MerakTaskContext context) {}

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            context.setOutputInteger("n", context.inputIsInteger(0, "n").get() * 2);
        }
    }

    public static class Finish extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "migration_finish";

        @Override
        public void merakStrategyEndExecute(MerakTaskContext context) {
            context.setResultInteger("answer", context.inputIsInteger(7, "n").get());
        }
    }

    public static class Failure extends DoubleValue {
        public static final String TASK_TYPE = "migration_failure";

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            throw new IllegalStateException("task failed");
        }
    }

    public static class Slow extends DoubleValue {
        public static final String TASK_TYPE = "migration_slow";

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.merakStrategyExecute(context);
        }
    }

    public static void registerTasks() {
        for (Class<? extends merak.core.task.Task> type :
                List.of(Begin.class, DoubleValue.class, Finish.class, Failure.class, Slow.class)) {
            MerakEngine.registerMerakTask(type, false);
        }
    }

    public static Dag dag(String jobName, String middleType) {
        TaskNode<?> start = SerialPipelineTaskNode.create("start");
        start.addTask(TaskFactory.newTask(Begin.TASK_TYPE, jobName).get()).get();
        start.setStart().getOutEdgeIndexes(new int[] {7});
        TaskNode<?> middle = SerialPipelineTaskNode.create("double");
        middle.addTask(
                        ((merak.core.task.strategy.StrategyTask)
                                        TaskFactory.newTask(middleType, jobName).get())
                                .setStrategyName("double"))
                .get();
        middle.setTaskNodeIndex(7)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1});
        TaskNode<?> end = SerialPipelineTaskNode.create("end");
        end.addTask(TaskFactory.newTask(Finish.TASK_TYPE, jobName).get()).get();
        end.setEnd().setInEdgeIndexes(new int[] {7});
        return new Dag().addTaskNode(start).addTaskNode(middle).addTaskNode(end);
    }

    public static MerakJob job(MerakEngine engine, String middleType, int value) {
        registerTasks();
        MerakJob job = engine.newJob();
        job.setJobName("migration_job");
        job.setParamInteger("n", value);
        job.setJobDSL(new MerakJobDSL(dag(job.getJobName(), middleType)));
        return job;
    }

    @Test
    public void startMerakEngine() {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            assertEquals(0, engine.getStatusInfo().getRunJobNumber());
            assertThrows(
                    IllegalStateException.class,
                    () -> engine.startMerakEngine(MerakConfigurator.defaultConf()));
        }
    }

    @Test
    public void submitMerakJob() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJobResult result = engine.runJob(job(engine, DoubleValue.TASK_TYPE, 21));
            assertTrue(result.isSucceed(), () -> "执行失败: " + result);
            assertEquals(42, result.getInteger("answer").get());
        }
    }

    @Test
    public void concurrentOriginalApiRunsKeepParametersSeparate() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            List<CompletableFuture<MerakJobResult>> futures = new ArrayList<>();
            for (int i = 0; i < 30; i++)
                futures.add(engine.runJobAsync(job(engine, DoubleValue.TASK_TYPE, i)));
            for (int i = 0; i < futures.size(); i++) {
                MerakJobResult result = futures.get(i).get(5, TimeUnit.SECONDS);
                assertTrue(result.isSucceed());
                assertEquals(i * 2, result.getInteger("answer").get());
            }
        }
    }

    @Test
    public void constructionFailureCompletesFutureInsteadOfHanging() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob job = engine.newJob();
            job.setJobName("missing_dsl");
            job.setTimeout(0);
            MerakJobResult result = engine.runJobAsync(job).get(2, TimeUnit.SECONDS);
            assertTrue(result.isFailed());
            assertInstanceOf(IllegalArgumentException.class, result.cause());
            assertTrue(result.getResultData().isEmpty());
        }
    }

    @Test
    public void unknownParserAndResourceTypeFailPromptly() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob unknown = job(engine, DoubleValue.TASK_TYPE, 1);
            unknown.setDslParserType("unregistered_parser");
            assertTrue(engine.runJobAsync(unknown).get(2, TimeUnit.SECONDS).isFailed());
            MerakJob unsupported = job(engine, DoubleValue.TASK_TYPE, 1);
            unsupported.setJobResourceType(null);
            assertTrue(engine.runJobAsync(unsupported).get(2, TimeUnit.SECONDS).isFailed());
        }
    }

    @Test
    public void taskFailurePublishesItsCause() throws Exception {
        MerakConfigurator config = MerakConfigurator.defaultConf();
        try (MerakEngine engine = MerakEngine.createAndStart(config)) {
            MerakJobResult result = engine.runJob(job(engine, Failure.TASK_TYPE, 1));
            assertTrue(result.isFailed());
            assertFalse(result instanceof MerakJobResult.JobTimeout);
            assertNotNull(result.cause());
        }
    }

    @Test
    public void asynchronousDeadlineReturnsTimeout() throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf())) {
            MerakJob job = job(engine, Slow.TASK_TYPE, 1);
            job.setTimeout(40);
            MerakJobResult result = engine.runJobAsync(job).get(2, TimeUnit.SECONDS);
            assertInstanceOf(MerakJobResult.JobTimeout.class, result);
        }
    }

    @Test
    public void callbacksCanCloseEngine() throws Exception {
        MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf());
        try {
            CompletableFuture<Boolean> done = new CompletableFuture<>();
            engine.runJobWithCallBack(
                    job(engine, DoubleValue.TASK_TYPE, 4),
                    (result, failure) -> {
                        engine.close();
                        done.complete(result.isSucceed());
                    });
            assertTrue(done.get(5, TimeUnit.SECONDS));
        } finally {
            engine.close();
        }
    }

    @Test
    public void getMerakStatusInfo() throws Exception {
        MerakEngine engine = MerakEngine.createAndStart(MerakConfigurator.defaultConf());
        MerakJob job = job(engine, Slow.TASK_TYPE, 5);
        CompletableFuture<MerakJobResult> future = engine.runJobAsync(job);
        assertEquals(1, engine.getStatusInfo().getRunJobNumber());
        engine.close();
        assertTrue(future.get(2, TimeUnit.SECONDS).isFailed());
        assertEquals(0, engine.getStatusInfo().getRunJobNumber());
        assertThrows(IllegalStateException.class, engine::newJob);
    }
}
