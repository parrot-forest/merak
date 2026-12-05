package merak.base;

import merak.api.MerakStrategyEndTask;
import merak.api.MerakStrategyStartTask;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.core.job.JobParameter;
import merak.core.task.TaskNode;
import io.vavr.control.Option;
import lombok.extern.slf4j.Slf4j;
import static org.junit.jupiter.api.Assertions.*;

public interface TestStrategyTask {
    String START_KEY = "start_key";

    @Slf4j
    class TestStrategyStartTask extends MerakStrategyStartTask {
        public static final String TASK_TYPE = "TestStrategyStartTask";

        public void merakStrategyStartExecute(MerakTaskContext ctx) {
            log.info("TestStrategyStartTask strategyStartExecute");

            JobParameter param = ctx.getJobParameter();
            ctx.setOutputInteger(START_KEY, 101);
            ctx.setOutputInteger(321 + param.getInteger("param_1").get());
        }
    }

    @Slf4j
    class TestStrategyEndTask extends MerakStrategyEndTask {
        public static final String TASK_TYPE = "TestStrategyEndTask";

        public void merakStrategyEndExecute(MerakTaskContext ctx) {
            log.info("TestStrategyEndTask strategyEndExecute");
            JobParameter param = ctx.getJobParameter();

            assertEquals(ctx.inputIsDouble(9, "i_am_float").get(), 2015.3);
            assertEquals(ctx.inputIsString(9, "i_am_last_node").get(), "hello merak");
            // have warn exception, which is normal
            assertEquals(ctx.getResultDouble("i_am_float"), Option.none());
            assertEquals(ctx.getResultString("i_am_last_node"), Option.none());
            ctx.CopyInputToOutput();
            ctx.CopyOutputToResult();
            assertEquals(ctx.getResultDouble("i_am_float").get(), 2015.3);
            assertEquals(ctx.getResultString("i_am_last_node").get(), "hello merak");
            assertEquals(ctx.getResultInteger("from_start_last").get(), 5062);
            ctx.setResultInteger("result", param.getInteger("param_1").get());
        }
    }

    @Slf4j
    class TestStrategyTestTask extends MerakStrategyTask {
        public static final String TASK_TYPE = "TestStrategyTestTask";

        @Override
        public boolean preMerakStrategyExecute(MerakTaskContext ctx) {
            log.info(
                    getStrategyName()
                            + " "
                            + getTaskId()
                            + " TestStrategyTestTask preStrategyExecute...");
            return true;
        }

        @Override
        public void postMerakStrategyExecute(MerakTaskContext ctx) {
            log.info(
                    getStrategyName()
                            + " "
                            + getTaskId()
                            + " TestStrategyTestTask postStrategyExecute...");
        }

        @Override
        public void merakStrategyExecute(MerakTaskContext ctx) {
            log.info(
                    getStrategyName()
                            + " "
                            + getTaskId()
                            + " TestStrategyTestTask strategyExecute ......");

            int value = 0;
            if (ctx.getTaskIndex() >= 1 && ctx.getTaskIndex() <= 4) {
                value = ctx.inputIsIntegerOrDefault(TaskNode.START_TASK_ID, -100);
                value += ctx.inputIsIntegerOrDefault(TaskNode.START_TASK_ID, START_KEY, -1);
                assertEquals(value, 2405);
                ctx.setResultInteger("from_start", value + 5);
                assertEquals(ctx.getResultInteger("from_start").get(), 2410);
            } else if (ctx.getTaskIndex() == 7) {
                assertEquals(ctx.getResultInteger("from_start").get(), 2410);
                value = ctx.inputIsIntegerOrDefault(6, "test_value", -1);
                assertEquals(value, -1);
                ctx.setResultInteger("from_7", value);
                ctx.setOutputString("i_am_7", "abcd");
            } else if (ctx.getTaskIndex() == 8) {
                assertEquals(ctx.getResultInteger("from_start").get(), 2410);
                assertEquals(ctx.getResultInteger("from_7").get(), -1);
                assertEquals(ctx.inputIsStringOrDefault(7, "i_am_7", ""), "abcd");
                assertEquals(ctx.inputIsStringOrDefault(7, "i_am_77", "333"), "333");
                assertEquals(
                        ctx.outputIsInput(3).getCause().getMessage(),
                        "verifyInEdgeIndex failed, taskIndex: 3 is not in the in edge:[7] range");
                assertEquals(
                        ctx.outputIsInput(15).getCause().getMessage(),
                        "verifyInEdgeIndex failed, taskIndex: 15 is not in the in edge:[7] range");
                assertNull(ctx.outputIsInput(7).get());
            } else if (ctx.getTaskIndex() == 9) {
                value = ctx.inputIsIntegerOrDefault(6, "test_value", -1);
                int a = ctx.getResultInteger("from_start").getOrElse(0);
                int b = ctx.getResultInteger("from_7").getOrElse(0);
                // The first visit will have warn exception, which is normal
                int c = ctx.getResultInteger("from_start_last").getOrElse(0);
                ctx.setResultInteger("from_start_last", a + b + c + value + 123);
                ctx.setOutputString("i_am_last_node", "hello merak");
                ctx.setOutputDouble(
                        "i_am_float", 32.3 + ctx.getJobParameter().getInteger("param_1").get());
                assertTrue(
                        ctx.getResultInteger("from_start_last").get() == 2531
                                || ctx.getResultInteger("from_start_last").get() == 5062);
            }
        }
    }
}
