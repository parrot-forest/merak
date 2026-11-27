package merak.annotation;

import merak.core.task.strategy.StrategyTask;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import io.vavr.control.Try;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class AnnotationProcesserTest {

    @Test
    public void processRegisterTask() {
        AnnotationProcesser.process(false);
        Try<Task> tryTask = TaskFactory.newTask(StrategyTask.TASK_TYPE, null);
        assertTrue(tryTask.isSuccess());
        Task task = tryTask.get();
        assertInstanceOf(StrategyTask.class, task);
        assertNull(task.getJob());
    }
}
