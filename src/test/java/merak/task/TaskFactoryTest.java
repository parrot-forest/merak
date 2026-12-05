package merak.task;

import merak.annotation.AnnotationProcesser;
import merak.api.MerakJob;
import merak.core.task.*;
import merak.core.task.strategy.StrategyTask;
import io.vavr.control.Try;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TaskFactoryTest {

    @Test
    public void newTask() {
        AnnotationProcesser.process(false);
        Try<Task> tryTask = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob", null);
        assertTrue(tryTask.isSuccess());
        Task task = tryTask.get();
        assertInstanceOf(StrategyTask.class, task);

        tryTask = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob");
        assertTrue(tryTask.isSuccess());
        task = tryTask.get();
        assertInstanceOf(StrategyTask.class, task);
        assertNull(task.getJob());

        Try<Task> tryTask2 = TaskFactory.newTask("abc", null);
        assertTrue(tryTask2.isFailure());
        tryTask2.orElseRun(
                e -> {
                    assertTrue(
                            e.getMessage()
                                    .startsWith("unknown taskType: abc. Supported taskType: ["));
                    assertTrue(e.getMessage().contains("strategy_task"));
                });

        assertTrue(TaskFactory.taskIsRegister(StrategyTask.class));

        class Test extends Task {
            public static String TASK_TYPE = "Test_Static_Type_test";

            public Test(MerakJob job) {
                super(job);
            }

            @Override
            public Try<Void> verifyBeforeAddPipeline() {
                return Try.success(null);
            }

            @Override
            public Try<Void> verifyBeforeAddJobInfo() {
                return Try.success(null);
            }

            @Override
            public Try<Void> verifyBeforeExecute() {
                return Try.success(null);
            }

            public Test() {
                super(null);
            }

            @Override
            public String taskType() {
                return "test_type";
            }

            @Override
            public String taskId() {
                return null;
            }

            @Override
            public Task initTask() {
                return this;
            }

            @Override
            public <T> void onSendExecuteTaskOutput(TaskContext ctx, TaskOutput<T> output) {}

            @Override
            public <T> void onReceiveTaskInputs(TaskContext ctx, TaskInputs<T> inputs) {}

            @Override
            public boolean preExecute(TaskContext ctx) {
                return true;
            }

            @Override
            public void postExecute(TaskContext ctx) {}

            @Override
            public void execute(TaskContext ctx) {}
        }

        Test test = new Test();
        var inaccessible =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> TaskFactory.registerTask(test, Test.class, false));
        assertInstanceOf(NoSuchMethodException.class, inaccessible.getCause());
        assertFalse(TaskFactory.taskIsRegister(test));
        assertFalse(TaskFactory.taskIsRegister(Test.class));
        Try<Task> tryTask3 = TaskFactory.newTask("test_type", null);
        assertTrue(tryTask3.isFailure());
        assertEquals(Task.taskType(Test.class), "Test_Static_Type_test");
        TaskFactory.unregisterTask(Test.class);
        assertFalse(TaskFactory.taskIsRegister(Test.class));
        assertThrows(
                IllegalArgumentException.class, () -> TaskFactory.registerTask(Test.class, false));
    }
}
