package merak.annotation;

import merak.api.MerakStrategyTask;
import merak.core.task.Task;
import merak.ExtensionRegistry;
import io.vavr.control.Try;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class AnnotationProcesserTest {

    @Test
    public void processRegisterTask() {
        var registry = new ExtensionRegistry().discoverTasks("merak");
        Try<Task> tryTask = registry.newTask(MerakStrategyTask.TASK_TYPE, null);
        assertTrue(tryTask.isSuccess());
        Task task = tryTask.get();
        assertInstanceOf(MerakStrategyTask.class, task);
        assertNull(task.getJob());
    }
}
