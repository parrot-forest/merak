package merak.task;

import merak.api.MerakTaskContext;

import merak.annotation.AnnotationProcesser;
import merak.api.MerakJob;
import merak.core.task.*;
import merak.api.MerakStrategyTask;
import io.vavr.control.Try;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TaskFactoryTest {

    @Test
    public void newTask() {
        var registry = new merak.ExtensionRegistry().discoverTasks("merak");
        Try<Task> tryTask = registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob", null);
        assertTrue(tryTask.isSuccess());
        Task task = tryTask.get();
        assertInstanceOf(MerakStrategyTask.class, task);

        tryTask = registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob");
        assertTrue(tryTask.isSuccess());
        task = tryTask.get();
        assertInstanceOf(MerakStrategyTask.class, task);
        assertNull(task.getJob());

        Try<Task> tryTask2 = registry.newTask("abc", null);
        assertTrue(tryTask2.isFailure());
        tryTask2.orElseRun(
                e -> {
                    assertTrue(
                            e.getMessage()
                                    .startsWith("unknown taskType: abc. Supported taskType: ["));
                    assertTrue(e.getMessage().contains("strategy_task"));
                });

        assertTrue(registry.hasTask(MerakStrategyTask.TASK_TYPE));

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
            public <T> void onSendExecuteTaskOutput(MerakTaskContext ctx, TaskOutput<T> output) {}

            @Override
            public <T> void onReceiveTaskInputs(MerakTaskContext ctx, TaskInputs<T> inputs) {}

            @Override
            public boolean preExecute(MerakTaskContext ctx) {
                return true;
            }

            @Override
            public void postExecute(MerakTaskContext ctx) {}

            @Override
            public void execute(MerakTaskContext ctx) {}
        }

        Test test = new Test();
        var inaccessible =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> registry.registerTask(test.taskType(), Test.class));
        assertInstanceOf(NoSuchMethodException.class, inaccessible.getCause());
        assertFalse(registry.hasTask(test.taskType()));
        assertFalse(registry.hasTask(Task.taskType(Test.class)));
        Try<Task> tryTask3 = registry.newTask("test_type", null);
        assertTrue(tryTask3.isFailure());
        assertEquals(Task.taskType(Test.class), "Test_Static_Type_test");
        assertFalse(registry.hasTask(Task.taskType(Test.class)));
        assertThrows(IllegalArgumentException.class, () -> registry.registerTask(Test.class));
    }
}
